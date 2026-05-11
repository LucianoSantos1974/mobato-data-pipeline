# Pipeline de Dados - Mobato

## Objetivo

Construir um pipeline de dados utilizando PySpark e Delta Lake para ingestão, tratamento e modelagem dimensional dos dados de oficinas e vendas, seguindo arquitetura em camadas Bronze e Gold.

O pipeline realiza leitura de dados transacionais via JDBC no PostgreSQL, tratamento e deduplicação de registros, construção de uma dimensão SCD Type 2 e disponibilização de datasets analíticos prontos para consumo.

---

# Arquitetura do Pipeline

Embora o enunciado solicite oficialmente as camadas Bronze e Gold, foi utilizada internamente uma etapa intermediária equivalente à camada Silver para organização das transformações e separação de responsabilidades.

A arquitetura ficou organizada da seguinte forma:

- Bronze
- Silver (camada lógica intermediária)
- Gold

## Bronze

Responsável pela ingestão e persistência inicial dos dados brutos provenientes do PostgreSQL via JDBC.

Nesta camada foram realizados:
- leitura das tabelas transacionais;
- padronização inicial;
- deduplicação das vendas;
- persistência em Delta Lake.

Os dados são persistidos nos seguintes caminhos:

```text
output/bronze/vendas_oficina
output/bronze/oficinas
output/bronze/oficinas_historico
```

### Deduplicação

A tabela `vendas_oficina` possui duplicidades plantadas propositalmente.

A estratégia adotada considerou:

- `id_veiculo`
- `id_oficina`
- `valor`
- janela temporal de 60 segundos

Foi mantido apenas o primeiro evento encontrado dentro da janela definida.

## Silver

Camada intermediária utilizada para aplicação das regras de negócio e preparação dos datasets analíticos.

Nesta etapa foram realizadas:
- tratamento de vigência dos registros;
- construção do histórico consolidado das oficinas;
- preparação dos relacionamentos temporais;
- enriquecimento dos dados.

A camada Silver foi utilizada como separação lógica de responsabilidades, facilitando manutenção, legibilidade e rastreabilidade das transformações.

Os dados são persistidos no seguinte caminho:

```text
output/silver/oficinas_versionadas
```

## Gold

A camada Gold contém os datasets analíticos finais.

Foram criados os seguintes datasets:

- `d_oficinas`
- `f_vendas`

A modelagem foi construída utilizando conceitos de Data Warehouse e Slowly Changing Dimension Type 2 (SCD2).

Os dados são persistidos nos seguintes caminhos:

```text
output/gold/d_oficinas
output/gold/f_vendas
```

---

# Modelagem Dimensional

A modelagem dimensional foi construída em formato estrela simplificado, com a tabela fato `f_vendas` centralizando os eventos válidos de venda e se relacionando com a dimensão histórica `d_oficinas`.

A dimensão `d_oficinas` foi modelada com SCD Type 2, permitindo preservar o histórico de alterações das oficinas e associar cada venda à versão correta da oficina vigente no momento do evento.

## Diagrama Dimensional

```mermaid
erDiagram
    F_VENDAS {
        string id_venda
        string sk_oficina
        string id_oficina
        string id_veiculo
        decimal valor
        timestamp data_hora_evento
        timestamp data_processamento
    }

    D_OFICINAS {
        string sk_oficina
        string id_oficina
        string nome
        string cidade
        string uf
        string plano
        date data_cadastro
        date data_inicio_validade
        date data_fim_validade
        boolean flag_atual
        timestamp data_processamento
    }

    F_VENDAS }o--|| D_OFICINAS : sk_oficina
```

## d_oficinas

Dimensão modelada utilizando SCD Type 2 para preservar o histórico de alterações das oficinas.

A dimensão foi construída através da união das tabelas:

- `oficinas`
- `oficinas_historico`

A tabela mantém:

- Surrogate Key (`sk_oficina`)
- Business Key (`id_oficina`)
- Histórico de alterações
- Controle de vigência
- Identificação da versão atual

### Principais colunas

| Coluna | Descrição |
|---|---|
| sk_oficina | Surrogate key da dimensão |
| id_oficina | Chave de negócio |
| nome | Nome da oficina |
| cidade | Cidade da oficina |
| uf | Estado |
| plano | Plano vigente |
| data_cadastro | Data original de cadastro |
| data_inicio_validade | Início da vigência |
| data_fim_validade | Fim da vigência |
| flag_atual | Identifica versão atual |
| data_processamento | Data e hora de processamento do registro no pipeline |

### Estratégia SCD Type 2

Foi realizada a união dos dados atuais (`oficinas`) com os dados históricos (`oficinas_historico`) para construção da dimensão versionada.

As versões atuais foram marcadas com:

```text
flag_atual = true
```

E receberam:

```text
data_fim_validade = 9999-12-31
```

Essa abordagem facilita consultas temporais e joins analíticos.

---

## f_vendas

Tabela fato contendo os eventos válidos de vendas.

### Grão da tabela

1 linha por venda válida identificada por `id_venda`.

### Principais colunas

| Coluna | Descrição |
|---|---|
| id_venda | Identificador da venda |
| sk_oficina | Surrogate key da dimensão |
| id_oficina | Chave de negócio da oficina |
| id_veiculo | Identificador do veículo |
| valor | Valor da venda |
| data_hora_evento | Data e hora do evento |
| data_processamento | Data e hora de processamento do registro no pipeline |

### Lookup temporal

A fato utiliza a surrogate key da versão da oficina vigente no momento da venda.

O relacionamento temporal foi realizado utilizando:

```text
f_vendas.data_hora_evento
BETWEEN
 d_oficinas.data_inicio_validade
AND
 d_oficinas.data_fim_validade
```

Dessa forma, vendas com correspondência temporal válida permanecem associadas ao plano e cidade corretos da época do evento.

Durante as validações foi identificado que parte dos eventos não possuíam cobertura histórica completa na dimensão, resultando em registros sem correspondência temporal válida.

---

# Idempotência e Reprocessamento

O pipeline foi desenvolvido de forma idempotente.

As escritas Delta utilizam overwrite controlado, garantindo que múltiplas execuções não gerem duplicidade de dados.

A lógica permite reprocessamento completo das tabelas mantendo consistência dos datasets Gold.

---

# Como Executar
Os comandos abaixo devem ser executados via terminal na raiz do projeto após realizar o clone do repositório.

## Subir ambiente

```bash
make up
```

## Executar pipeline

```bash
make run
```

## Executar testes

```bash
make test
```

---

# Testes de Qualidade

Foram implementados testes reais utilizando `pytest`.

Os testes validam:

- Funcionamento do Spark
- Funcionamento do Delta Lake
- Conectividade JDBC
- Deduplicação da camada Bronze
- Unicidade da surrogate key
- Controle de versão SCD2
- Ausência de duplicidade na fato
- Integridade da versão atual da dimensão

Os testes implementados validam comportamento funcional do pipeline e integridade dos dados processados.

Resultado dos testes:

```text
9 passed
```

---

# Query Analítica

## Pergunta de negócio

Qual o ticket médio de vendas por plano da oficina considerando o plano vigente no momento da venda?

## Query

```sql
SELECT
    d.plano,
    ROUND(AVG(f.valor), 2) AS ticket_medio,
    COUNT(*) AS total_vendas
FROM f_vendas f
INNER JOIN d_oficinas d
    ON f.sk_oficina = d.sk_oficina
GROUP BY d.plano
ORDER BY ticket_medio DESC;
```

## Justificativa do uso da dimensão SCD2

A utilização da dimensão SCD Type 2 permite preservar o contexto histórico correto da oficina no momento da venda.

Caso fosse utilizada apenas a tabela atual de oficinas, vendas antigas poderiam ser associadas incorretamente a planos ou cidades atuais, gerando inconsistência analítica.

---

# Validação de Cobertura Temporal

Durante as validações do pipeline foi realizada análise da cobertura temporal da dimensão SCD2 sobre os eventos da fato.

```sql
SELECT
    CASE
        WHEN sk_oficina IS NULL THEN 'Sem correspondência temporal'
        ELSE 'Com correspondência temporal'
    END AS status_lookup,
    COUNT(*) AS total_registros
FROM f_vendas
GROUP BY 1;
```
---

# Time Travel Demo

Foi realizada demonstração de Time Travel utilizando Delta Lake sobre a tabela `f_vendas`, permitindo consulta de versões históricas da tabela para fins de auditoria e rastreabilidade.

A funcionalidade de Time Travel permite consultar versões anteriores da tabela, possibilitando:

- auditoria;
- rastreabilidade;
- validação de reprocessamentos;
- recuperação de estados históricos.

## Consulta do histórico de versões
As consultas de Time Travel foram executadas através do Spark SQL utilizando PySpark, uma vez que a funcionalidade é nativa do Delta Lake.


```python
df_history = spark.sql("""
DESCRIBE HISTORY delta.`/workspace/output/gold/f_vendas`
""")

df_history.select(
    "version",
    "timestamp",
    "operation",
    "operationParameters"
).show(truncate=False)
```

Exemplo de versões identificadas:

| Version | Descrição |
|---|---|
| 0 | Primeira carga da tabela |
| 12 | Versão atual após reprocessamentos |

## Consulta de versão histórica

```python
spark.sql("""
SELECT *
FROM delta.`/workspace/output/gold/f_vendas`
VERSION AS OF 0
""").show()
```

## Comparação entre versões

Foi realizada comparação entre versões históricas da tabela utilizando PySpark.

Exemplo:

```python
df_v0 = spark.sql("""
SELECT
    id_venda,
    sk_oficina,
    id_oficina,
    id_veiculo,
    valor,
    data_hora_evento
FROM delta.`/workspace/output/gold/f_vendas`
VERSION AS OF 0
""")

df_v12 = spark.sql("""
SELECT
    id_venda,
    sk_oficina,
    id_oficina,
    id_veiculo,
    valor,
    data_hora_evento
FROM delta.`/workspace/output/gold/f_vendas`
VERSION AS OF 12
""")

df_v12.exceptAll(df_v0).show(truncate=False)
```

A validação demonstrou consistência dos dados de negócio entre reprocessamentos, reforçando a idempotência do pipeline.

Diferenças identificadas entre versões estavam relacionadas apenas a colunas técnicas de processamento (`data_processamento`), evidenciando a criação de novas versões físicas da tabela Delta.

---

# Decisões Arquiteturais e Trade-offs

## Surrogate Key

Foi utilizada surrogate key na dimensão `d_oficinas` para permitir joins analíticos estáveis e independentes da chave de negócio.

A abordagem facilita versionamento histórico e desacoplamento do sistema transacional.

A surrogate key foi gerada utilizando hash MD5 determinístico baseado na chave de negócio e vigência do registro.

## Delta Lake

Foi utilizado Delta Lake devido às funcionalidades:

- ACID Transactions
- Controle de versão
- Facilidade de reprocessamento
- Compatibilidade com arquitetura Lakehouse

## Estratégia de escrita

A abordagem priorizou simplicidade e idempotência para o contexto da atividade.

Foi utilizada escrita em modo overwrite para simplificar o reprocessamento completo durante a atividade.

Em ambiente produtivo, seria recomendada estratégia incremental com MERGE.

## Estratégia de deduplicação

A deduplicação baseada em janela temporal foi escolhida para reproduzir comportamento comum em sistemas transacionais e eventos duplicados próximos no tempo.

## Particionamento

Não foi implementado particionamento físico nas tabelas Delta devido ao baixo volume de dados utilizado na atividade.

Neste cenário, o particionamento adicionaria complexidade operacional sem ganho relevante de performance.

Em ambiente produtivo com maior volumetria, seria recomendada estratégia de particionamento baseada em data do evento ou período analítico.

## Centralização de Configurações

Foi criado um arquivo central de configurações (`settings.py`) para concentrar variáveis utilizadas no pipeline, como caminhos de entrada e saída, nomes de tabelas e parâmetros operacionais.

A abordagem reduz duplicação de código, facilita manutenção e simplifica futuras alterações de ambiente.

---

# Como Rodaria em Produção AWS

Em ambiente produtivo AWS, o pipeline poderia ser executado utilizando arquitetura baseada em Data Lake.

Os dados seriam armazenados em Amazon S3 utilizando separação por camadas Bronze, Silver e Gold.

A orquestração poderia ser realizada através de:

- EventBridge para agendamento
- Glue Workflows para orquestração
- AWS Glue Jobs para execução Spark

O controle de permissões e governança poderia ser realizado utilizando AWS Lake Formation.

A arquitetura permitiria escalabilidade, controle de acesso centralizado e integração com ferramentas analíticas.

---

# Uso de IA

Durante o desenvolvimento da atividade foram utilizadas ferramentas de IA como apoio técnico.

Ferramentas utilizadas:

- ChatGPT

Principais utilizações:

- Apoio na revisão de modelagem dimensional
- Validação da estratégia SCD Type 2
- Apoio na construção dos testes em PySpark
- Debug de ambiente Docker e Makefile
- Revisão do README e documentação técnica

As decisões de negócio, validação dos resultados e interpretação do enunciado foram realizadas manualmente.

Em alguns momentos a IA sugeriu abordagens que não refletiam corretamente o comportamento esperado do histórico das oficinas, principalmente na interpretação da vigência dos registros históricos.

Esses pontos foram identificados através da validação manual dos dados e análise das regras de negócio descritas no enunciado.

---

# Melhorias Futuras

Possíveis melhorias futuras:

- Implementação de carga incremental
- Uso de MERGE INTO no Delta Lake
- Inclusão de CI/CD com GitHub Actions
- Implementação de Data Contract
- Criação de monitoramento e métricas de execução
- Particionamento otimizado dos datasets
- Implementação de Time Travel para auditoria

