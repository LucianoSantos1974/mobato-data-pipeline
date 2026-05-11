"""
Camada Gold — modelagem dimensional.

Responsabilidades:
  - Construir d_oficinas como SCD Type 2 a partir da Silver
  - Construir f_vendas com surrogate key apontando para a versão correta da dimensão
  - Persistir em Delta Lake na pasta output/gold/

Decisões:
  - sk_oficina é gerada com hash determinístico para garantir idempotência.
  - f_vendas preserva o grão de 1 linha por venda deduplicada.
  - O lookup temporal usa LEFT JOIN para preservar vendas sem dimensão vigente.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.utils import (get_spark, read_delta, write_delta)
import pipeline.settings as settings

# -----------------------------------------------------------------------------
# Dimensao d_oficinas
# -----------------------------------------------------------------------------
def build_d_oficinas(oficinas_versionadas_df: DataFrame) -> DataFrame:
    """
    Constrói a dimensão d_oficinas com SCD Type 2.

    A surrogate key é determinística, baseada na business key e na data de início
    da versão. Isso evita mudança de chave em reprocessamentos.
    """
    d_oficinas_df = (
        oficinas_versionadas_df
        .withColumn(
            "sk_oficina",
            F.md5(
                F.concat_ws(
                    "|",
                    F.col("id_oficina"),
                    F.col("data_inicio_validade").cast("string"),
                )
            ),
        )
        .select(
            "sk_oficina",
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

    return d_oficinas_df


# -----------------------------------------------------------------------------
# Fato f_vendas
# -----------------------------------------------------------------------------
def build_f_vendas(
    vendas_df: DataFrame,
    d_oficinas_df: DataFrame,
) -> DataFrame:
    """
    Constrói a fato f_vendas.

    Regras:
      - Preserva 1 linha por venda deduplicada.
      - Usa LEFT JOIN temporal para buscar a versão da oficina vigente
        em data_hora_evento.
      - Mantém sk_oficina nula quando não há versão dimensional válida.
    """
    vendas_alias = vendas_df.alias("v")
    oficinas_alias = d_oficinas_df.alias("d")

    f_vendas_df = (
        vendas_alias
        .join(
            oficinas_alias,
            on=(
                (F.col("v.id_oficina") == F.col("d.id_oficina"))
                & (
                    F.to_date(F.col("v.data_hora_evento")).between(
                        F.col("d.data_inicio_validade"),
                        F.col("d.data_fim_validade"),
                    )
                )
            ),
            how="left",
        )
        .select(
            F.col("v.id_venda").alias("id_venda"),
            F.col("d.sk_oficina").alias("sk_oficina"),
            F.col("v.id_oficina").alias("id_oficina"),
            F.col("v.id_veiculo").alias("id_veiculo"),
            F.col("v.valor").alias("valor"),
            F.col("v.data_hora_evento").alias("data_hora_evento"),
            F.current_timestamp().alias("data_processamento"),
        )
    )

    return f_vendas_df

# -----------------------------------------------------------------------------
# Pipeline
# -----------------------------------------------------------------------------
def run(spark: SparkSession | None = None) -> None:
    should_stop_spark = spark is None

    if spark is None:
        spark = get_spark("mobato-gold")

    vendas_df = read_delta(spark, settings.VENDAS_BRONZE_PATH)
    oficinas_versionadas_df = read_delta(spark, settings.OFICINAS_VERSIONADAS_SILVER_PATH)

    d_oficinas_df = build_d_oficinas(oficinas_versionadas_df)
    f_vendas_df = build_f_vendas(vendas_df, d_oficinas_df)

    write_delta(d_oficinas_df, settings.D_OFICINAS_GOLD_PATH)
    write_delta(f_vendas_df, settings.F_VENDAS_GOLD_PATH)

    if should_stop_spark:
        spark.stop()


if __name__ == "__main__":
    run()
