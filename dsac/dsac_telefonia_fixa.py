"""
Dados de Assinatura, Habilitação e Troncos da Telefonia Fixa - DSAC
Tabelas: dsac_net_fone, dsac_claro_fone e dsac_sumexec

Versão PySpark da query SQL. Gera a saída no layout do arquivo da Anatel:
DSC_SERVICO_ANATEL;DSC_PRODUTO_ANATEL;QTD_SERVICO;DSC_UNIDADE_DE_MEDIDA;DAT_MOVIMENTO;ANO_MOVIMENTO

Grava o resultado no Athena, camada cureted: arquivos Parquet no S3 + tabela
no Glue Data Catalog (o catálogo que o Athena consulta), particionada por
ano_movimento. Reprocessar um ano substitui só aquele ano.

Requisito: o Spark precisa usar o Glue Data Catalog como metastore
(Glue Job com --enable-glue-datacatalog, ou EMR com a opção
"Use for Spark table metadata" / AWSGlueDataCatalogHiveClientFactory).

Uso:
    spark-submit dsac_telefonia_fixa.py [ANO] [DAT_MOVIMENTO] [S3_PATH] [CAMINHO_CSV] [DATABASE_ORIGEM]
    ex.: spark-submit dsac_telefonia_fixa.py 2025 01/12/2026
    ex.: spark-submit dsac_telefonia_fixa.py 2025 01/12/2026 s3://meu-bucket/cureted/dsac/dsac_telefonia_fixa/
"""
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Destino no Athena (Glue Data Catalog). Ajuste para o seu ambiente:
DATABASE_DESTINO = "cureted"           # database da camada cureted no Athena
TABELA_DESTINO = "dsac_telefonia_fixa"  # Athena só aceita minúsculas, números e _
S3_DESTINO = "s3://SEU-BUCKET/cureted/dsac/dsac_telefonia_fixa/"  # TODO: bucket da camada cureted

# Database (Glue/Athena) onde estão as tabelas de origem. No Athena o editor já
# tem um database selecionado; no Spark/Glue Job o padrão é "default", por isso
# é preciso informar. Deixe None para o script procurar sozinho.
DATABASE_ORIGEM = None  # ex.: "cureted", "trusted", "raw_dsac"
TABELAS_ORIGEM = ["dsac_net_fone", "dsac_claro_fone", "dsac_sumexec"]

INDICADORES = ["Base de Conectados", "Instalação"]

# Layout final (ordem das linhas do arquivo) + de/para do código da query (NVTF)
# para o código Anatel (VNTF). Linhas com origem None não têm fonte na query
# e saem com QTD_SERVICO vazio, como no arquivo modelo.
LAYOUT = [
    (1,  "VNTF.1.1.1.1", "ACESSO RESIDENCIAL - ASSINATURA",       "Assinantes",                      "NVTF.1.3.1.1"),
    (2,  "VNTF.1.1.1.2", "ACESSO RESIDENCIAL - HABILITAÇÃO",      "Quantidade de habilitações",      "NVTF.1.3.2.1"),
    (3,  "VNTF.1.2.1.1", "ACESSO TRONCO - ASSINATURA",            "Assinantes",                      "NVTF.2.2.1.1"),
    (4,  "VNTF.1.2.1.2", "ACESSO TRONCO - HABILITAÇÃO",           "Quantidade de habilitações",      "NVTF.2.2.2.1"),
    (5,  "VNTF.1.2.1.3", "ACESSO TRONCO - DDR",                   "Quantidade de ramais DDR ativos", None),
    (6,  "VNTF.1.3.1.1", "ACESSO NÃO RESIDENCIAL - ASSINATURA",   "Assinantes",                      "NVTF.3.2.1.1"),
    (7,  "VNTF.1.3.1.2", "ACESSO NÃO RESIDENCIAL - HABILITAÇÃO",  "Quantidade de habilitações",      "NVTF.3.2.2.1"),
    (8,  "VNTF.1.3.1.3", "ACESSO NÃO RESIDENCIAL - PABX VIRTUAL", "Assinantes",                      None),
    (9,  "VNTF.1.8.2.1", "PUC'S - LOCAL",                         "Quantidade de PUC's",             "NVTF.8.2.1.1"),
    (10, "VNTF.1.8.2.2", "PUC'S - LDN E LDI",                     "Quantidade de PUC's",             None),
]


def descobre_database_origem(spark: SparkSession, database: str = None) -> str:
    """Valida o database informado ou procura o que contém as 3 tabelas de origem."""
    if database:
        faltando = [t for t in TABELAS_ORIGEM if not spark.catalog.tableExists(f"{database}.{t}")]
        if faltando:
            raise ValueError(f"Tabelas {faltando} não encontradas no database '{database}'.")
        return database
    for db in spark.catalog.listDatabases():
        if all(spark.catalog.tableExists(f"{db.name}.{t}") for t in TABELAS_ORIGEM):
            print(f"Tabelas de origem encontradas no database: {db.name}")
            return db.name
    raise ValueError(
        f"Nenhum database visível contém {TABELAS_ORIGEM}. Verifique se o job usa o "
        "Glue Data Catalog e se a role tem permissão nesses databases; ou informe "
        "DATABASE_ORIGEM / o 5º parâmetro."
    )


def _filtra_ano(df: DataFrame, coluna: str, ano: str) -> DataFrame:
    # equivalente a: cast(coluna as varchar) like '2025%'
    return df.where(F.col(coluna).cast("string").startswith(ano))


def _fone(spark: SparkSession, tabela: str, ano: str) -> DataFrame:
    return (
        _filtra_ano(spark.table(tabela), "data_base", ano)
        .where(F.col("nm_indicador_negocio_bi").isin(INDICADORES))
        .select(
            F.col("nm_tipo_produto_marca_bi").alias("produto"),
            F.col("nm_indicador_negocio_bi").alias("indicador"),
            F.col("nm_linha_negocio_bi").alias("linha"),
            F.col("qtde"),
        )
    )


def calcula_servicos(spark: SparkSession, ano: str, db: str) -> DataFrame:
    """Reproduz a query SQL: retorna (servico_anatel, total) com os códigos NVTF."""
    net = _fone(spark, f"{db}.dsac_net_fone", ano)
    claro = _fone(spark, f"{db}.dsac_claro_fone", ano)
    ind, prod = F.col("indicador"), F.col("produto")

    # --BASE E INSTALAÇÕES NET FONE/CLARO FONE
    tipo = F.when(F.col("linha").like("%Empresa%"), "EMPRESA").otherwise("RESIDENCIAL")
    bloco1 = (
        net.unionByName(claro)
        .withColumn("tipo_produto", tipo)
        .select(
            F.when((ind == "Base de Conectados") & (F.col("tipo_produto") == "RESIDENCIAL"), "NVTF.1.3.1.1")
             .when((ind == "Base de Conectados") & (F.col("tipo_produto") == "EMPRESA"), "NVTF.3.2.1.1")
             .when((ind == "Instalação") & (F.col("tipo_produto") == "RESIDENCIAL"), "NVTF.1.3.2.1")
             .when((ind == "Instalação") & (F.col("tipo_produto") == "EMPRESA"), "NVTF.3.2.2.1")
             .otherwise("ND").alias("servico_anatel"),
            F.col("qtde").alias("total"),
        )
    )

    # --BASE E INSTALAÇÕES CLARO FONE
    bloco2 = claro.select(
        F.when((ind == "Base de Conectados") & (prod == "Claro Fone"), "NVTF.8.2.1.1")
         .when((ind == "Instalação") & (prod == "Claro Fone"), "NVTF.8.3.1.1")
         .otherwise("ND").alias("servico_anatel"),
        F.col("qtde").alias("total"),
    )

    # --BASE E ATIVAÇÕES E1S EMPRESARIAL (arredonda por ano_mes/categoria, como na query)
    sumexec = (
        _filtra_ano(spark.table(f"{db}.dsac_sumexec"), "ano_mes", ano)
        .where(F.col("categoria").like("%E1%"))
        .groupBy("ano_mes", "categoria")
        .agg(
            F.round(F.sum("qtd_base"), 0).alias("base"),
            F.round(F.sum("qtd_ativ"), 0).alias("ativ"),
        )
    )
    bloco3 = sumexec.select(F.lit("NVTF.2.2.1.1").alias("servico_anatel"), F.col("base").alias("total")).unionByName(
        sumexec.select(F.lit("NVTF.2.2.2.1").alias("servico_anatel"), F.col("ativ").alias("total"))
    )

    return (
        bloco1.unionByName(bloco2)
        .unionByName(bloco3)
        .groupBy("servico_anatel")
        .agg(F.sum("total").alias("total"))
    )


def gera_dsac(spark: SparkSession, ano: str, dat_movimento: str, database_origem: str = None) -> DataFrame:
    """Monta o DataFrame final no layout do arquivo da Anatel."""
    db = descobre_database_origem(spark, database_origem or DATABASE_ORIGEM)
    servicos = calcula_servicos(spark, ano, db)
    layout = spark.createDataFrame(
        LAYOUT,
        "ordem int, DSC_SERVICO_ANATEL string, DSC_PRODUTO_ANATEL string, "
        "DSC_UNIDADE_DE_MEDIDA string, servico_origem string",
    )
    return (
        layout.join(servicos, layout.servico_origem == servicos.servico_anatel, "left")
        .orderBy("ordem")
        .select(
            "DSC_SERVICO_ANATEL",
            "DSC_PRODUTO_ANATEL",
            F.col("total").cast("long").alias("QTD_SERVICO"),
            "DSC_UNIDADE_DE_MEDIDA",
            F.lit(dat_movimento).alias("DAT_MOVIMENTO"),
            F.lit(ano).alias("ANO_MOVIMENTO"),
        )
    )


def salva_csv(df: DataFrame, caminho: str) -> None:
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .option("sep", ";")
        .option("encoding", "UTF-8")
        .option("nullValue", "")
        .csv(caminho)
    )


def cria_tabela_athena(spark: SparkSession, database: str, tabela: str, s3_path: str) -> None:
    """Cria a tabela externa Parquet no Glue Data Catalog (visível no Athena)."""
    spark.sql(f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {database}.{tabela} (
            dsc_servico_anatel    string,
            dsc_produto_anatel    string,
            qtd_servico           bigint,
            dsc_unidade_de_medida string,
            dat_movimento         string
        )
        PARTITIONED BY (ano_movimento string)
        STORED AS PARQUET
        LOCATION '{s3_path}'
        TBLPROPERTIES ('parquet.compression'='SNAPPY')
    """)


def salva_athena(spark: SparkSession, df: DataFrame, database: str, tabela: str, s3_path: str) -> None:
    """Grava no S3 e registra a partição do ano no Glue; sobrescreve só esse ano."""
    cria_tabela_athena(spark, database, tabela, s3_path)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
    # insertInto usa a posição das colunas: ano_movimento (partição) é a última
    df.toDF(*[c.lower() for c in df.columns]).write.insertInto(f"{database}.{tabela}", overwrite=True)


if __name__ == "__main__":
    ano = sys.argv[1] if len(sys.argv) > 1 else "2025"
    dat_movimento = sys.argv[2] if len(sys.argv) > 2 else "01/12/2026"
    s3_path = sys.argv[3] if len(sys.argv) > 3 else S3_DESTINO
    saida_csv = sys.argv[4] if len(sys.argv) > 4 and sys.argv[4] else None
    database_origem = sys.argv[5] if len(sys.argv) > 5 else None

    spark = SparkSession.builder.appName("DSAC_Telefonia_Fixa").enableHiveSupport().getOrCreate()
    df = gera_dsac(spark, ano, dat_movimento, database_origem)
    df.show(truncate=False)
    salva_athena(spark, df, DATABASE_DESTINO, TABELA_DESTINO, s3_path)
    if saida_csv:
        salva_csv(df, saida_csv)
