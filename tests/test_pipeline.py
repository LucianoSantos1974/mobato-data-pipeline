"""
1. teste de deduplicação Bronze
2. teste de SCD2 d_oficinas
3. teste de grão f_vendas
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

###
# Teste para camada gold, d_oficinas e f_vendas
###
def test_d_oficinas_tem_apenas_uma_versao_atual_por_oficina(spark, repo_root):
    df = spark.read.format("delta").load(str(repo_root / "output/gold/d_oficinas"))

    inconsistencias = (
        df.filter(F.col("flag_atual") == True)
        .groupBy("id_oficina")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert inconsistencias == 0

def test_d_oficinas_tem_sk_oficina_unica(spark, repo_root):
    df = spark.read.format("delta").load(str(repo_root / "output/gold/d_oficinas"))

    total = df.count()
    total_sk = df.select("sk_oficina").distinct().count()
    total_sk_nula = df.filter(F.col("sk_oficina").isNull()).count()

    assert total_sk_nula == 0
    assert total == total_sk

def test_f_vendas_nao_tem_id_venda_duplicado(spark, repo_root):
    df = spark.read.format("delta").load(str(repo_root / "output/gold/f_vendas"))

    duplicados = (
        df.groupBy("id_venda")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicados == 0

def test_d_oficinas_versao_atual_tem_data_fim_9999(spark, repo_root):
    df = spark.read.format("delta").load(str(repo_root / "output/gold/d_oficinas"))

    inconsistencias = (
        df.filter(F.col("flag_atual"))
        .filter(
            (F.col("data_fim_validade").isNull()) |
            (F.col("data_fim_validade") != F.lit("9999-12-31").cast("date"))
        )
        .count()
    )

    assert inconsistencias == 0

###
# Teste para camada bronze
###
def test_bronze_vendas_sem_duplicatas_em_janela_60_segundos(spark, repo_root):
    df = spark.read.format("delta").load(str(repo_root / "output/bronze/vendas_oficina"))

    window = Window.partitionBy(
        "id_veiculo",
        "id_oficina",
        "valor"
    ).orderBy("data_hora_evento")

    df_validacao = (
        df.withColumn("data_hora_anterior", F.lag("data_hora_evento").over(window))
        .withColumn(
            "diff_segundos",
            F.col("data_hora_evento").cast("long") - F.col("data_hora_anterior").cast("long")
        )
    )

    duplicatas_restantes = (
        df_validacao
        .filter(F.col("diff_segundos").between(0, 60))
        .count()
    )

    assert duplicatas_restantes == 0
