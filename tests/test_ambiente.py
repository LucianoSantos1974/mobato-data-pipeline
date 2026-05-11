"""
Teste de smoke para validar que o ambiente está funcional.

Este teste já vem pronto. Os outros testes são responsabilidade do candidato.
"""

from delta.tables import DeltaTable
from pyspark.sql import functions as F


def test_spark_funciona(spark):
    """Sanity check: SparkSession sobe e cria DataFrame."""
    df = spark.range(10)
    assert df.count() == 10


def test_delta_funciona(spark, output_dir):
    """Sanity check: Delta Lake escreve e lê."""
    df = spark.range(5).withColumn("dobro", F.col("id") * 2)
    df.write.format("delta").save(str(output_dir / "delta-smoke"))

    df_lido = spark.read.format("delta").load(str(output_dir / "delta-smoke"))
    assert df_lido.count() == 5

    # Confirma que o transaction log do Delta foi criado
    delta_tbl = DeltaTable.forPath(spark, str(output_dir / "delta-smoke"))
    assert delta_tbl is not None


def test_jdbc_postgres_funciona(spark, jdbc_props):
    """
    Sanity check: leitura JDBC do Postgres do docker-compose.

    Esse teste só passa se o container Postgres estiver de pé com os dados
    carregados. Se falhar, rode 'make up' primeiro.
    """
    df = (
        spark.read
            .format("jdbc")
            .options(**jdbc_props)
            .option("dbtable", "mobato.oficinas")
            .load()
    )
    # Esperamos ~200 oficinas no estado atual
    assert df.count() == 200
