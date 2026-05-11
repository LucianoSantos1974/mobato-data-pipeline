"""
Fixtures compartilhadas para os testes.

A SparkSession é cara de criar — usamos scope='session' para criar uma única
instância e reaproveitar entre testes.
"""

import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """SparkSession configurada com Delta Lake e o driver JDBC do Postgres."""
    spark = (
        SparkSession.builder
            .appName("mobato-tests")
            .master("local[2]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.driver.memory", "1g")
            # Reduz spam de log durante testes
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


@pytest.fixture
def jdbc_props():
    """Propriedades para conectar via JDBC no Postgres do docker-compose."""
    return {
        "url": (
            f"jdbc:postgresql://"
            f"{os.environ.get('POSTGRES_HOST', 'postgres')}:"
            f"{os.environ.get('POSTGRES_PORT', '5432')}/"
            f"{os.environ.get('POSTGRES_DB', 'mobato')}"
        ),
        "user": os.environ.get("POSTGRES_USER", "mobato_user"),
        "password": os.environ.get("POSTGRES_PASSWORD", "mobato_pass"),
        "driver": "org.postgresql.Driver",
    }


@pytest.fixture
def output_dir(tmp_path):
    """Diretório isolado para escrita de Delta nos testes."""
    return tmp_path / "delta-test"


@pytest.fixture
def repo_root():
    """Caminho para a raiz do repositório (útil para fixtures de dados)."""
    return Path(__file__).resolve().parent.parent
