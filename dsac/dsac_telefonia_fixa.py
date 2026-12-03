# -*- coding: utf-8 -*-
"""
Dados de Assinatura, Habilitação e Troncos da Telefonia Fixa - DSAC

Conversão para PySpark da query Oracle que lia as tabelas:
    INN.FS_NET_FONE_MES            -> s3://niif-lakehouse-591667019086-sa-east-1-an/03_trusted/.../dsac/net_fone/
    INN.FS_CLARO_FONE_MES          -> s3://niif-lakehouse-591667019086-sa-east-1-an/03_trusted/.../dsac/claro_fone/
    INRG.IN_SUMEXEC_RESUMO@SOE     -> s3://niif-lakehouse-591667019086-sa-east-1-an/03_trusted/.../dsac/sumexec/

Saída (parquet + tabela no Glue Data Catalog):
    s3://niif-lakehouse-591667019086-sa-east-1-an/04_curated/dir_projetos_financeiros_fluxo_caixa/dsac/

Layout final (igual ao relatório entregue à ANATEL):
    DSC_SERVICO_ANATEL | DSC_PRODUTO_ANATEL | QTD_SERVICO |
    DSC_UNIDADE_DE_MEDIDA | DAT_MOVIMENTO | ANO_MOVIMENTO

Execução (Glue Job ou spark-submit):
    spark-submit dsac_telefonia_fixa.py --ano 2025
    Parâmetros opcionais: --dat_movimento 2026-12-01 --database curated_db
                          --tabela dsac_telefonia_fixa --formato_origem parquet
"""

import argparse
import sys
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --------------------------------------------------------------------------- #
# Caminhos
# --------------------------------------------------------------------------- #
# Bucket único; trusted e curated são pastas dentro dele:
#   s3://niif-lakehouse-591667019086-sa-east-1-an/03_trusted/dir_projetos_financeiros_fluxo_caixa/dsac/
#   s3://niif-lakehouse-591667019086-sa-east-1-an/04_curated/dir_projetos_financeiros_fluxo_caixa/dsac/
# Podem ser sobrescritos por --bucket / --pasta_trusted / --pasta_curated.
BUCKET = "niif-lakehouse-591667019086-sa-east-1-an"
PASTA_TRUSTED = "03_trusted"
PASTA_CURATED = "04_curated"
PREFIXO = "dir_projetos_financeiros_fluxo_caixa/dsac"


def s3(bucket: str, pasta: str, *partes: str) -> str:
    bucket = bucket.replace("s3://", "").strip("/")
    return "s3://" + "/".join([bucket, pasta.strip("/"), PREFIXO, *partes])

# --------------------------------------------------------------------------- #
# De/para: código da query (NVTF) -> linha do relatório DSAC (VNTF)
# A ordem da lista é a ordem do relatório. Produtos sem origem na query
# (DDR, PABX Virtual, PUC's LDN/LDI) saem com QTD_SERVICO nulo, como no print.
# --------------------------------------------------------------------------- #
LAYOUT_DSAC = [
    # (servico_query, DSC_SERVICO_ANATEL, DSC_PRODUTO_ANATEL, DSC_UNIDADE_DE_MEDIDA)
    ("NVTF.1.3.1.1", "VNTF.1.1.1.1", "ACESSO RESIDENCIAL - ASSINATURA", "Assinantes"),
    ("NVTF.1.3.2.1", "VNTF.1.1.1.2", "ACESSO RESIDENCIAL - HABILITAÇÃO", "Quantidade de habilitações"),
    ("NVTF.2.2.1.1", "VNTF.1.2.1.1", "ACESSO TRONCO - ASSINATURA", "Assinantes"),
    ("NVTF.2.2.2.1", "VNTF.1.2.1.2", "ACESSO TRONCO - HABILITAÇÃO", "Quantidade de habilitações"),
    (None,           "VNTF.1.2.1.3", "ACESSO TRONCO - DDR", "Quantidade de ramais DDR ativos"),
    ("NVTF.3.2.1.1", "VNTF.1.3.1.1", "ACESSO NÃO RESIDENCIAL - ASSINATURA", "Assinantes"),
    ("NVTF.3.2.2.1", "VNTF.1.3.1.2", "ACESSO NÃO RESIDENCIAL - HABILITAÇÃO", "Quantidade de habilitações"),
    (None,           "VNTF.1.3.1.3", "ACESSO NÃO RESIDENCIAL - PABX VIRTUAL", "Assinantes"),
    ("NVTF.8.2.1.1", "VNTF.1.8.2.1", "PUC'S - LOCAL", "Quantidade de PUC's"),
    (None,           "VNTF.1.8.2.2", "PUC'S - LDN E LDI", "Quantidade de PUC's"),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ano", default="2025", help="Ano de referência (ANO_MOVIMENTO)")
    parser.add_argument("--dat_movimento", default=None,
                        help="yyyy-MM-dd. Padrão: 1º dia do mês corrente")
    parser.add_argument("--database", default="curated_db", help="Database no Glue Data Catalog")
    parser.add_argument("--tabela", default="dsac_telefonia_fixa")
    parser.add_argument("--formato_origem", default="parquet")
    parser.add_argument("--bucket", default=BUCKET)
    parser.add_argument("--pasta_trusted", default=PASTA_TRUSTED)
    parser.add_argument("--pasta_curated", default=PASTA_CURATED)
    # parse_known_args: ignora os argumentos que o AWS Glue injeta (--JOB_NAME etc.)
    args, _ = parser.parse_known_args(sys.argv[1:])
    return args


# --------------------------------------------------------------------------- #
# Leitura
# --------------------------------------------------------------------------- #
def ler(spark: SparkSession, path: str, formato: str) -> DataFrame:
    return spark.read.format(formato).load(path)


def filtra_ano(col_data: str, ano: str):
    """Equivalente a `data_base LIKE '2025%'` (funciona p/ string ou date)."""
    return F.col(col_data).cast("string").startswith(ano)


# --------------------------------------------------------------------------- #
# Blocos da query
# --------------------------------------------------------------------------- #
def bloco_net_claro_fone(net_fone: DataFrame, claro_fone: DataFrame, ano: str) -> DataFrame:
    """--BASE E INSTALAÇÕES NET FONE/CLARO FONE (Residencial x Empresa)."""

    def agrega(df: DataFrame) -> DataFrame:
        return (
            df.where(filtra_ano("data_base", ano))
              .where(F.col("nm_indicador_negocio_bi").isin("Base de Conectados", "Instalação"))
              .withColumn("ano", F.substring(F.col("data_base").cast("string"), 1, 4))
              .withColumn("tipo_produto",
                          F.when(F.col("nm_linha_negocio_bi").like("%Empresa%"), "EMPRESA")
                           .otherwise("RESIDENCIAL"))
              .groupBy("ano",
                       F.col("nm_tipo_produto_marca_bi").alias("produto"),
                       F.col("nm_indicador_negocio_bi").alias("indicador"),
                       "nm_linha_negocio_bi", "tipo_produto")
              .agg(F.sum("qtde").alias("total"))
              .drop("nm_linha_negocio_bi")
        )

    ind, tp = F.col("indicador"), F.col("tipo_produto")
    servico = (
        F.when((ind == "Base de Conectados") & (tp == "RESIDENCIAL"), "NVTF.1.3.1.1")
         .when((ind == "Base de Conectados") & (tp == "EMPRESA"), "NVTF.3.2.1.1")
         .when((ind == "Instalação") & (tp == "RESIDENCIAL"), "NVTF.1.3.2.1")
         .when((ind == "Instalação") & (tp == "EMPRESA"), "NVTF.3.2.2.1")
         .otherwise("ND")
    )
    produto = (
        F.when((ind == "Base de Conectados") & (tp == "RESIDENCIAL"), "Assinatura Residencial")
         .when((ind == "Base de Conectados") & (tp == "EMPRESA"), "Assinatura Não Residencial")
         .when((ind == "Instalação") & (tp == "RESIDENCIAL"), "Habilitação Residencial")
         .when((ind == "Instalação") & (tp == "EMPRESA"), "Habilitação Não Residencial")
         .otherwise("ND")
    )

    return (
        agrega(net_fone).unionByName(agrega(claro_fone))
        .groupBy("ano", "produto", "indicador", "tipo_produto")
        .agg(F.sum("total").alias("total"))
        .select("ano", "produto", "indicador",
                servico.alias("servico_anatel"), produto.alias("produto_anatel"), "total")
    )


def bloco_claro_fone_puc(claro_fone: DataFrame, ano: str) -> DataFrame:
    """--BASE E INSTALAÇÕES CLARO FONE (PUCs)."""
    ind, prod = F.col("indicador"), F.col("produto")
    servico = (
        F.when((ind == "Base de Conectados") & (prod == "Claro Fone"), "NVTF.8.2.1.1")
         .when((ind == "Instalação") & (prod == "Claro Fone"), "NVTF.8.3.1.1")
         .otherwise("ND")
    )
    produto = (
        F.when((ind == "Base de Conectados") & (prod == "Claro Fone"), "PUCs Local")
         .when((ind == "Instalação") & (prod == "Claro Fone"),
               "Outras linhas de produto_Outros Serviços_Outros Serviços_Outros Serviços")
         .otherwise("ND")
    )
    return (
        claro_fone.where(filtra_ano("data_base", ano))
        .where(F.col("nm_indicador_negocio_bi").isin("Base de Conectados", "Instalação"))
        .groupBy(F.substring(F.col("data_base").cast("string"), 1, 4).alias("ano"),
                 F.col("nm_tipo_produto_marca_bi").alias("produto"),
                 F.col("nm_indicador_negocio_bi").alias("indicador"))
        .agg(F.sum("qtde").alias("total"))
        .select("ano", "produto", "indicador",
                servico.alias("servico_anatel"), produto.alias("produto_anatel"), "total")
    )


def bloco_e1_empresarial(sumexec: DataFrame, ano: str) -> DataFrame:
    """--BASE E ATIVAÇÕES E1S EMPRESARIAL (Troncos)."""
    base = sumexec.where(F.col("categoria").like("%E1%")).where(filtra_ano("ano_mes", ano))

    def agrega(col_qtd: str, indicador: str) -> DataFrame:
        return (
            base.groupBy("ano_mes", "categoria")
                .agg(F.round(F.sum(col_qtd), 0).alias("total"))
                .select(F.substring(F.col("ano_mes").cast("string"), 1, 4).alias("ano"),
                        F.col("categoria").alias("produto"),
                        F.lit(indicador).alias("indicador"),
                        "total")
        )

    ind = F.col("indicador")
    servico = (F.when(ind == "BASE", "NVTF.2.2.1.1")
                .when(ind == "ATIVAÇÕES", "NVTF.2.2.2.1").otherwise("ND"))
    produto = (F.when(ind == "BASE", "Assinatura Tronco")
                .when(ind == "ATIVAÇÕES", "Habilitação Tronco").otherwise("ND"))

    return (
        agrega("qtd_base", "BASE").unionByName(agrega("qtd_ativ", "ATIVAÇÕES"))
        .groupBy("ano", "produto", "indicador")
        .agg(F.sum("total").alias("total"))
        .select("ano", "produto", "indicador",
                servico.alias("servico_anatel"), produto.alias("produto_anatel"), "total")
    )


def resultado_query(net_fone: DataFrame, claro_fone: DataFrame,
                    sumexec: DataFrame, ano: str) -> DataFrame:
    """Resultado equivalente ao SELECT externo da query original."""
    return (
        bloco_net_claro_fone(net_fone, claro_fone, ano)
        .unionByName(bloco_claro_fone_puc(claro_fone, ano))
        .unionByName(bloco_e1_empresarial(sumexec, ano))
        .groupBy("servico_anatel", "produto_anatel")
        .agg(F.sum("total").alias("total"))
        .orderBy("servico_anatel")
    )


def layout_dsac(spark: SparkSession, df_query: DataFrame, ano: str,
                dat_movimento: Optional[str]) -> DataFrame:
    """Aplica o de/para e monta o layout do relatório (print)."""
    schema = T.StructType([
        T.StructField("servico_anatel", T.StringType()),
        T.StructField("DSC_SERVICO_ANATEL", T.StringType()),
        T.StructField("DSC_PRODUTO_ANATEL", T.StringType()),
        T.StructField("DSC_UNIDADE_DE_MEDIDA", T.StringType()),
        T.StructField("ordem", T.IntegerType()),
    ])
    dim = spark.createDataFrame(
        [(*linha, i) for i, linha in enumerate(LAYOUT_DSAC, start=1)], schema
    )

    dat_mov = (F.to_date(F.lit(dat_movimento)) if dat_movimento
               else F.trunc(F.current_date(), "month"))

    return (
        dim.join(df_query, on="servico_anatel", how="left")
           .select(
               "DSC_SERVICO_ANATEL",
               "DSC_PRODUTO_ANATEL",
               F.col("total").cast("long").alias("QTD_SERVICO"),
               "DSC_UNIDADE_DE_MEDIDA",
               dat_mov.alias("DAT_MOVIMENTO"),
               F.lit(int(ano)).alias("ANO_MOVIMENTO"),
               "ordem",
           )
           .orderBy("ordem")
           .drop("ordem")
    )


# --------------------------------------------------------------------------- #
# Gravação: parquet no curated + tabela no Glue Data Catalog
# --------------------------------------------------------------------------- #
def gravar(spark: SparkSession, df: DataFrame, database: str, tabela: str,
           path: str) -> None:
    """Grava parquet direto em `path` (particionado por ANO_MOVIMENTO) e
    registra/atualiza a tabela no Glue Data Catalog apontando para esse local.

    Overwrite dinâmico: só a partição do ano processado (ANO_MOVIMENTO=2025/)
    é substituída; nada mais dentro de `path` é apagado.
    """
    nome = f"{database}.{tabela}"

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (df.coalesce(1).write
       .mode("overwrite")
       .partitionBy("ANO_MOVIMENTO")
       .parquet(path))

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {nome} (
            DSC_SERVICO_ANATEL    STRING,
            DSC_PRODUTO_ANATEL    STRING,
            QTD_SERVICO           BIGINT,
            DSC_UNIDADE_DE_MEDIDA STRING,
            DAT_MOVIMENTO         DATE,
            ANO_MOVIMENTO         INT
        )
        USING PARQUET
        PARTITIONED BY (ANO_MOVIMENTO)
        LOCATION '{path}'
    """)
    # Registra no catálogo as partições novas (ex.: ANO_MOVIMENTO=2025)
    spark.sql(f"MSCK REPAIR TABLE {nome}")
    spark.catalog.refreshTable(nome)
    print(f"Tabela {nome} gravada em {path}")


def main() -> None:
    args = parse_args()

    spark = (SparkSession.builder
             .appName("dsac_telefonia_fixa")
             .enableHiveSupport()  # Glue Data Catalog como metastore
             .getOrCreate())

    print("Lendo de:", s3(args.bucket, args.pasta_trusted))
    net_fone = ler(spark, s3(args.bucket, args.pasta_trusted, "net_fone"), args.formato_origem)
    claro_fone = ler(spark, s3(args.bucket, args.pasta_trusted, "claro_fone"), args.formato_origem)
    sumexec = ler(spark, s3(args.bucket, args.pasta_trusted, "sumexec"), args.formato_origem)

    df_query = resultado_query(net_fone, claro_fone, sumexec, args.ano)
    df_final = layout_dsac(spark, df_query, args.ano, args.dat_movimento)

    df_final.show(truncate=False)
    path_saida = s3(args.bucket, args.pasta_curated) + "/"
    gravar(spark, df_final, args.database, args.tabela, path_saida)


if __name__ == "__main__":
    main()
