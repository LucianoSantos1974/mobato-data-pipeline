"""
Utils

Módulo utilitário compartilhado entre os pipelines Bronze, Silver e Gold.

Responsável por centralizar:
  - criação da SparkSession
  - leitura de tabelas Delta
  - escrita idempotente em Delta Lake
  - configurações comuns do projeto

gravar_postgres_debug
    Função auxiliar utilizada para exportação temporária dos datasets
    para PostgreSQL durante validações locais no DBeaver.
    Não utilizada no fluxo principal do pipeline.
"""

#from pathlib import Path
#import os

from pyspark.sql import DataFrame, SparkSession

## Variavel com o caminho dos arquivos.
#BASE_DIR = Path(__file__).resolve().parents[2]
#
#OUTPUT_BASE_PATH = os.getenv(
#    "OUTPUT_BASE_PATH",
#    str(BASE_DIR / "output"),
#)

# -----------------------------------------------------------------------------
# Spark
# -----------------------------------------------------------------------------
def get_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )

    return spark

# -----------------------------------------------------------------------------
# Leitura
# -----------------------------------------------------------------------------
def read_delta(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.format("delta").load(path)

    return df

# -----------------------------------------------------------------------------
# Saida do resultado
# -----------------------------------------------------------------------------
def write_delta(df: DataFrame, path: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

# -----------------------------------------------------------------------------
# Rotina pra gravar os dados na postgres para analise/debug via dbeaver
# -----------------------------------------------------------------------------
def gravar_postgres_debug(df: DataFrame, name: str) -> None:
    (
        df.write
        .format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/mobato")
        .option("dbtable", f"mobato.{name}")
        .option("user", "mobato_user")
        .option("password", "mobato_pass")
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )
