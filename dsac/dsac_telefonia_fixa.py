"""
Dados de Assinatura, Habilitação e Troncos da Telefonia Fixa - DSAC
Tabelas: dsac_net_fone, dsac_claro_fone e dsac_sumexec

Versão PySpark da query SQL. Gera a saída no layout do arquivo da Anatel:
DSC_SERVICO_ANATEL;DSC_PRODUTO_ANATEL;QTD_SERVICO;DSC_UNIDADE_DE_MEDIDA;DAT_MOVIMENTO;ANO_MOVIMENTO

Grava o resultado na tabela cureted.dsac.dsac_telefonia_fixa (particionada por
ANO_MOVIMENTO: reprocessar um ano substitui só aquele ano).

Uso:
    spark-submit dsac_telefonia_fixa.py [ANO] [DAT_MOVIMENTO] [TABELA_DESTINO] [CAMINHO_CSV]
    ex.: spark-submit dsac_telefonia_fixa.py 2025 01/12/2026
    ex.: spark-submit dsac_telefonia_fixa.py 2025 01/12/2026 cureted.dsac.dsac_telefonia_fixa /caminho/csv
"""
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TABELA_DESTINO = "cureted.dsac.dsac_telefonia_fixa"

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


def calcula_servicos(spark: SparkSession, ano: str) -> DataFrame:
    """Reproduz a query SQL: retorna (servico_anatel, total) com os códigos NVTF."""
    net = _fone(spark, "dsac_net_fone", ano)
    claro = _fone(spark, "dsac_claro_fone", ano)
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
        _filtra_ano(spark.table("dsac_sumexec"), "ano_mes", ano)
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


def gera_dsac(spark: SparkSession, ano: str, dat_movimento: str) -> DataFrame:
    """Monta o DataFrame final no layout do arquivo da Anatel."""
    servicos = calcula_servicos(spark, ano)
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


def salva_tabela(spark: SparkSession, df: DataFrame, tabela: str) -> None:
    """Cria a tabela na primeira execução; depois sobrescreve só a partição do ano."""
    if spark.catalog.tableExists(tabela):
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        df.write.insertInto(tabela, overwrite=True)  # ANO_MOVIMENTO é a última coluna
    else:
        df.write.mode("overwrite").partitionBy("ANO_MOVIMENTO").saveAsTable(tabela)


if __name__ == "__main__":
    ano = sys.argv[1] if len(sys.argv) > 1 else "2025"
    dat_movimento = sys.argv[2] if len(sys.argv) > 2 else "01/12/2026"
    tabela = sys.argv[3] if len(sys.argv) > 3 else TABELA_DESTINO
    saida_csv = sys.argv[4] if len(sys.argv) > 4 else None

    spark = SparkSession.builder.appName("DSAC_Telefonia_Fixa").enableHiveSupport().getOrCreate()
    df = gera_dsac(spark, ano, dat_movimento)
    df.show(truncate=False)
    salva_tabela(spark, df, tabela)
    if saida_csv:
        salva_csv(df, saida_csv)
