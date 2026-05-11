import os
from pathlib import Path


# Variavel com o caminho dos arquivos.
BASE_DIR = Path(__file__).resolve().parents[2]

OUTPUT_BASE_PATH = os.getenv("OUTPUT_BASE_PATH", str(BASE_DIR / "output"),)


## Declaracao das variaveis - BRONZE ##
# postgres
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "postgres")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_SCHEMA = os.getenv("POSTGRES_SCHEMA", "mobato")

# Saida dos resultados
BRONZE_PATH = str(Path(OUTPUT_BASE_PATH) / "bronze")

# Nome de tabela
VENDAS_TABLE = "vendas_oficina"
OFICINAS_TABLE = "oficinas"
OFICINAS_HISTORICO_TABLE = "oficinas_historico"

# Caminho completo
VENDAS_BRONZE_PATH = f"{BRONZE_PATH}/vendas_oficina"
OFICINAS_BRONZE_PATH = f"{BRONZE_PATH}/oficinas"
OFICINAS_HISTORICO_BRONZE_PATH = f"{BRONZE_PATH}/oficinas_historico"

# JDBC
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
JDBC_DRIVER = "org.postgresql.Driver"

## Declaracao de variaveis - SILVER
SILVER_PATH = str(Path(OUTPUT_BASE_PATH) / "silver")
OFICINAS_VERSIONADAS_SILVER_PATH = f"{SILVER_PATH}/oficinas_versionadas"

## Declaracao de variaveis - GOLD
GOLD_PATH = str(Path(OUTPUT_BASE_PATH) / "gold")

D_OFICINAS_GOLD_PATH = f"{GOLD_PATH}/d_oficinas"
F_VENDAS_GOLD_PATH = f"{GOLD_PATH}/f_vendas"
