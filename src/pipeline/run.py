"""
Pipeline principal — orquestra os jobs ponta a ponta.

Uso:
    python -m pipeline.run                # roda tudo
    python -m pipeline.run --apenas-bronze
    python -m pipeline.run --data 2026-04-30

ESTE ARQUIVO É UM SKELETON. O candidato deve preencher.

A estrutura sugerida é:
  1. Parsear argumentos (data de processamento, modo, etc.)
  2. Criar SparkSession
  3. Chamar bronze.run(spark, ...)
  4. Chamar gold.run(spark, ...)
  5. Logar métricas e fechar SparkSession

Bons hábitos esperados:
  - Idempotência: rodar duas vezes não deve duplicar dados
  - Parâmetros via argparse, não via variáveis globais
  - Não usar datetime.now() no meio do pipeline — receber data via argumento
  - Logs claros que ajudam a debugar
"""

from __future__ import annotations

from pipeline import bronze, silver, gold
from pipeline.utils import get_spark

def run() -> None:
    spark = get_spark("mobato-pipeline")

    try:
        print("Iniciando Bronze...")
        bronze.run(spark)
        print("Bronze finalizada.")

        print("Iniciando Silver...")
        silver.run(spark)
        print("Silver finalizada.")

        print("Iniciando Gold...")
        gold.run(spark)
        print("Gold finalizada.")

        print("Pipeline executado com sucesso.")

    except Exception as e:
        print(f"Erro no pipeline: {e}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    run()