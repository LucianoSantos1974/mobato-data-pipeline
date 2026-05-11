# Troubleshooting

Problemas comuns e como resolver. Se mesmo assim travar, fale conosco.

---

## 1. `make up` falha — porta 5432 ou 5433 já está em uso

**Sintoma**:
```
Error response from daemon: driver failed programming external connectivity on endpoint
mobato-postgres: Bind for 0.0.0.0:5432 failed: port is already allocated
```

**Causa**: você tem outro PostgreSQL rodando localmente (instalado via Homebrew, apt, outro Docker).

**Soluções**:

a) **Parar o outro Postgres temporariamente**:
   - macOS Homebrew: `brew services stop postgresql`
   - Linux: `sudo systemctl stop postgresql`

b) **Mudar a porta do nosso Postgres** — edite `docker-compose.yml`:
   ```yaml
   postgres:
     ports:
       - "5433:5432"   # host:container
   ```
   E ajuste a variável `POSTGRES_PORT` no `docker-compose.yml` ou no seu código:
   ```yaml
   spark:
     environment:
       POSTGRES_PORT: "5432"   # dentro da rede Docker, sempre 5432
   ```
   (entre containers a porta interna não muda — você só mudou para acessar do host).

---

## 2. Build da imagem Spark falha por timeout no download dos JARs

**Sintoma**: `curl: (28) Operation timed out` ao baixar `delta-spark`, `delta-storage` ou `postgresql`.

**Causa**: rede instável ou repo Maven Central lento naquele momento.

**Soluções**:

a) **Tentar de novo**: `make build` — Docker reaproveita layers anteriores.

b) **Verificar conectividade**:
   ```bash
   curl -I https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar
   ```
   Esperado: `HTTP/2 200`. Se der `403` ou `timeout`, o problema é rede.

c) **Atrás de proxy corporativo**: configure proxy no Docker Desktop (Settings → Resources → Proxies) e tente novamente.

---

## 3. Docker Desktop com pouca RAM — Spark trava ou OOM

**Sintoma**: `make run` ou `make test` derruba o container, ou queda lenta com mensagens `OutOfMemoryError`, `Container killed`.

**Causa**: Docker Desktop default aloca 2GB de RAM total — Postgres + Spark juntos precisam de pelo menos 4GB.

**Solução**: aumentar a memória do Docker Desktop:

- **macOS / Windows**: Docker Desktop → Settings → Resources → Memory → mover para **6GB** (ou mais se tiver folga).
- **Linux**: Docker usa toda a RAM da máquina por padrão, sem limite. Se mesmo assim faltar memória, reduza `SPARK_DRIVER_MEMORY` e `SPARK_EXECUTOR_MEMORY` no `docker-compose.yml` para `1g`.

Teste com `docker stats` em outro terminal — se você ver containers usando perto do limite, é falta de RAM.

---

## 4. `make psql` ou `make run` retorna "connection refused"

**Sintoma**:
```
psql: error: connection to server at "postgres" failed: Connection refused
```

**Causa mais comum**: o container Postgres ainda não terminou de subir e carregar os dados.

**Solução**:

a) **Aguardar**: na primeira subida, o `\copy` dos 100k linhas leva ~10-15 segundos. O healthcheck cobre isso, mas se você rodou `make up` há menos de 30s, espere.

b) **Verificar logs do Postgres**:
   ```bash
   docker compose logs postgres | tail -50
   ```
   Se você vê `database system is ready to accept connections` E `Carga concluída`, está pronto.

c) **Se o container não está de pé**: `docker compose ps`. Se `mobato-postgres` está em estado `Exited` ou `Restarting`, há algum erro no `init.sql` — veja os logs.

---

## 5. `make run` falha com "ClassNotFoundException: org.postgresql.Driver"

**Sintoma**: PySpark não acha o driver JDBC ao tentar ler do Postgres.

**Causa**: a imagem do Spark não foi construída corretamente, ou você está rodando localmente fora do container.

**Solução**:

a) **Rebuild forçado**:
   ```bash
   make down
   make build
   make up
   ```

b) **Verificar que o JAR está no container**:
   ```bash
   make shell
   ls -la /opt/spark/jars/postgresql-*.jar
   ```
   Esperado: `postgresql-42.7.3.jar`. Se não existe, o build falhou silenciosamente — refazer build.

c) **Se você está rodando fora do container** (instalou PySpark no host): instale o driver via `--packages` no `SparkSession.builder`:
   ```python
   .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
   ```
   Mas o **jeito recomendado é rodar tudo dentro do container** via `make run`.

---

## 6. Permissões em volume `output/` no Linux

**Sintoma** (apenas em hosts Linux): arquivos Delta em `output/` ficam owned por `root` ou pelo UID 185 (Spark), e você não consegue inspecionar/deletar do host.

**Causa**: o usuário `spark` dentro do container (UID 185) escreve com sua identidade.

**Soluções**:

a) **Para inspecionar como leitura**: `sudo` é suficiente.

b) **Para deletar**:
   ```bash
   sudo rm -rf output/*
   # ou: docker compose run --rm spark rm -rf /workspace/output/*
   ```

c) **Para evitar o problema**: edite `docker-compose.yml` adicionando `user: "${UID:-1000}:${GID:-1000}"` no serviço `spark`. Mas isso pode quebrar permissões internas do Spark — só faça se souber o que está fazendo.

---

## 7. `make run` está muito lento / Spark UI mostra 1 task lenta

**Sintoma**: o pipeline demora mais de 5 minutos para processar 100k linhas, ou você vê uma única task pendurada no Spark UI.

**Causa provável**: leitura JDBC sem particionamento — uma única conexão fazendo SELECT de toda a tabela.

**Solução**: configurar `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` no reader JDBC. Isso paraleliza a leitura.

> Esta é uma das coisas que a gente avalia. Se você notou esse problema sozinho e resolveu, mencione no README como decisão arquitetural — é sinal de senioridade.

---

## 8. Caracteres acentuados aparecem como "Vila MarianÌa" ou "?"

**Sintoma**: nomes de oficinas com acentos vêm corrompidos.

**Causa**: charset/encoding incorreto na leitura JDBC ou na escrita Delta.

**Soluções**:

a) **JDBC**: já está OK no nosso setup (Postgres 16 usa UTF-8 por padrão). Verifique:
   ```bash
   make psql
   \encoding
   # esperado: UTF8
   ```

b) **No PySpark**, adicione na opção JDBC:
   ```python
   .option("driver", "org.postgresql.Driver")
   ```

c) **Terminal**: garanta que seu locale está UTF-8: `echo $LANG` deve retornar algo com `UTF-8` (ex: `en_US.UTF-8`, `pt_BR.UTF-8`).

---

## 9. `make test` falha com "session not active" ou "SparkContext was shut down"

**Sintoma**: testes falham depois do primeiro, ou sessão Spark "morre" entre testes.

**Causa**: pytest com `scope='session'` na fixture do Spark precisa ser respeitado por todos os testes.

**Solução**: NÃO crie `SparkSession` dentro dos seus testes — use o fixture `spark` que já vem em `conftest.py`:

```python
def teste_meu(spark):  # usa o fixture
    df = spark.read...   # já está pronto
```

NÃO faça:
```python
def teste_meu():
    spark = SparkSession.builder.getOrCreate()  # ❌ cria nova sessão
```

---

## 10. "Não consigo conectar via DBeaver / outro cliente externo"

**Sintoma**: você quer inspecionar o Postgres com um cliente gráfico (DBeaver, pgAdmin, DataGrip).

**Solução**: configurações:

| Campo | Valor |
|---|---|
| Host | `localhost` |
| Porta | `5432` (a que você expôs no `docker-compose.yml`) |
| Database | `mobato` |
| User | `mobato_user` |
| Password | `mobato_pass` |
| SSL | desabilitado |

Funciona enquanto `make up` estiver de pé.

---

## Continua travado?

Manda mensagem para o RH com:

1. Qual comando rodou.
2. Mensagem de erro completa (copy/paste, não screenshot).
3. Sistema operacional + versão do Docker (`docker --version` e `docker compose version`).

A gente responde rápido. **Preferimos ajudar a deixar você travado**.
