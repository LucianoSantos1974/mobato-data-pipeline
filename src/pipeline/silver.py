"""
Camada Silver — padronização e versionamento intermediário.

Responsabilidades:
  - Ler oficinas e oficinas_historico da Bronze
  - Construir base versionada de oficinas
  - Persistir em Delta Lake na pasta output/silver/
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.utils import (get_spark, read_delta, write_delta)
import pipeline.settings as settings

# -----------------------------------------------------------------------------
# Regra de versionamento das oficinas - Historico e atual
# -----------------------------------------------------------------------------
def build_oficinas_versionadas(
    oficinas_df: DataFrame,
    oficinas_historico_df: DataFrame,
) -> DataFrame:
    """
    Constrói a base versionada de oficinas a partir do snapshot atual
    e do histórico de versões antigas.

    Regras:
      - Linhas vindas de oficinas representam a versão atual.
      - Linhas vindas de oficinas_historico representam versões antigas.
      - Para oficinas com histórico, a versão atual inicia no dia seguinte
        ao maior data_fim_validade histórico.
      - A versão atual recebe data_fim_validade = 9999-12-31.
    """

    # Padronizando estrutura de campos da tabela oficina
    oficinas_atual_df = oficinas_df.select(
        "id_oficina",
        "nome",
        "cidade",
        "uf",
        "plano",
        F.col("data_cadastro").cast("date").alias("data_cadastro"),
        F.col("data_cadastro").cast("date").alias("data_inicio_validade"),
        F.lit(None).cast("date").alias("data_fim_validade"),
        F.lit(True).alias("flag_atual"),
    )

    # Padronizando estrutura de campos da tabela oficina_historico
    oficinas_historico_padronizado_df = oficinas_historico_df.select(
        "id_oficina",
        "nome",
        "cidade",
        "uf",
        "plano",
        F.lit(None).cast("date").alias("data_cadastro"),
        F.col("data_inicio_validade").cast("date").alias("data_inicio_validade"),
        F.col("data_fim_validade").cast("date").alias("data_fim_validade"),
        F.lit(False).alias("flag_atual"),
    )

    # União das duas tabelas preservando todas as versões históricas.
    oficinas_union_df = oficinas_atual_df.unionByName(
        oficinas_historico_padronizado_df
    )

    # Trazer a ultima data final que eu possuo por oficina
    # Iremos propagar o data_cadastro mantendo a regra de que ele é o inicio do cadastro da oficina.
    window_spec = Window.partitionBy("id_oficina")

    oficinas_com_datas_df = (
        oficinas_union_df
        .withColumn(
            "data_cadastro_max",
            F.max("data_cadastro").over(window_spec),
        )
        .withColumn(
            "data_fim_max",
            F.max("data_fim_validade").over(window_spec),
        )
    )

    # Aplicando a regra de versionamento.
    oficinas_versionadas_df = (
        oficinas_com_datas_df
        .withColumn(
            "data_inicio_validade",
            F.when(
                (F.col("flag_atual") == F.lit(True))
                & (F.col("data_fim_max").isNotNull()),
                F.date_add(F.col("data_fim_max"), 1),
            ).otherwise(F.col("data_inicio_validade")),
        )
        .withColumn(
            "data_fim_validade",
            F.coalesce(
                F.col("data_fim_validade"),
                F.lit("9999-12-31").cast("date"),
            ),
        )
        .withColumn(
            "data_cadastro",
            F.col("data_cadastro_max"),
        )
        .select(
            "id_oficina",
            "nome",
            "cidade",
            "uf",
            "plano",
            "data_cadastro",
            "data_inicio_validade",
            "data_fim_validade",
            "flag_atual",
            F.current_timestamp().alias("data_processamento"),
        )
    )

    return oficinas_versionadas_df

# -----------------------------------------------------------------------------
# Pipeline
# -----------------------------------------------------------------------------
def run(spark: SparkSession | None = None) -> None:
    should_stop_spark = spark is None

    if spark is None:
        spark = get_spark("mobato-silver")

    oficinas_df = read_delta(spark, settings.OFICINAS_BRONZE_PATH)
    oficinas_historico_df = read_delta(spark, settings.OFICINAS_HISTORICO_BRONZE_PATH)

    oficinas_versionadas_df = build_oficinas_versionadas(
        oficinas_df,
        oficinas_historico_df,
    )

    write_delta(
        oficinas_versionadas_df,
        settings.OFICINAS_VERSIONADAS_SILVER_PATH,
    )

    if should_stop_spark:
        spark.stop()


if __name__ == "__main__":
    run()