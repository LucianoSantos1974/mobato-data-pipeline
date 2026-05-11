"""
Camada Bronze — leitura das fontes e limpeza inicial.

Responsabilidades:
  - Ler vendas_oficina, oficinas, oficinas_historico do Postgres via JDBC
  - Tratar duplicatas suspeitas (mesma chave de negócio em janela de 60s)
  - Persistir em Delta Lake na pasta output/bronze/

Decisão de deduplicação:
  - Considera duplicata operacional uma venda com mesmo
    (id_oficina, id_veiculo, valor) ocorrida até 60 segundos após
    uma venda anterior do mesmo grupo.
  - Mantém o primeiro evento da janela e descarta os posteriores.

Idempotência:
  - A escrita utiliza mode("overwrite"), portanto reprocessamentos não duplicam dados.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.utils import (get_spark, write_delta)
import pipeline.settings as settings

# -----------------------------------------------------------------------------
# JDBC
# -----------------------------------------------------------------------------
def read_postgres_table(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Lê uma tabela do schema mobato no Postgres via JDBC.
    """
    df = (
        spark.read.format("jdbc")
        .option("url", settings.JDBC_URL)
        .option("dbtable", f"{settings.POSTGRES_SCHEMA}.{table_name}")
        .option("user", settings.POSTGRES_USER)
        .option("password", settings.POSTGRES_PASSWORD)
        .option("driver", settings.JDBC_DRIVER)
        .load()
    )

    return df

# -----------------------------------------------------------------------------
# Regra de vendas
# -----------------------------------------------------------------------------
def deduplicate_vendas(vendas_df: DataFrame) -> DataFrame:
    """
    Remove duplicatas suspeitas de vendas.

    Regra:
      - Agrupa por id_oficina, id_veiculo e valor.
      - Ordena por data_hora_evento, data_carga e id_venda.
      - Calcula diferença em segundos entre o evento atual e o anterior.
      - Mantém o primeiro registro ou registros com diferença maior que 60s.
    """
    window_spec = Window.partitionBy(
        "id_oficina",
        "id_veiculo",
        "valor",
    ).orderBy(
        F.col("data_hora_evento").asc(),
        F.col("data_carga").asc(),
        F.col("id_venda").asc(),
    )

    df = (
        vendas_df
        .withColumn("data_hora_evento_anterior", F.lag("data_hora_evento").over(window_spec))
        .withColumn("dif_60_seg", F.unix_timestamp("data_hora_evento") - F.unix_timestamp("data_hora_evento_anterior"),
        )
        .filter((F.col("data_hora_evento_anterior").isNull()) | (F.col("dif_60_seg") > 60))
        .select(
            "id_venda",
            "id_oficina",
            "id_veiculo",
            "valor",
            "data_hora_evento",
            "data_carga",
        )
    )

    return df

# -----------------------------------------------------------------------------
# Pipeline
# -----------------------------------------------------------------------------
def run(spark: SparkSession | None = None) -> None:
    should_stop_spark = spark is None

    if spark is None:
        spark = get_spark("mobato-bronze")

    vendas_raw_df = read_postgres_table(spark, settings.VENDAS_TABLE)
    oficinas_df = read_postgres_table(spark, settings.OFICINAS_TABLE)
    oficinas_historico_df = read_postgres_table(spark, settings.OFICINAS_HISTORICO_TABLE)

    vendas_bronze_df = deduplicate_vendas(vendas_raw_df)

    write_delta(vendas_bronze_df, settings.VENDAS_BRONZE_PATH)
    write_delta(oficinas_df, settings.OFICINAS_BRONZE_PATH)
    write_delta(oficinas_historico_df, settings.OFICINAS_HISTORICO_BRONZE_PATH)

    if should_stop_spark:
        spark.stop()

if __name__ == "__main__":
    run()
