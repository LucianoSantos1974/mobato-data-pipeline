# Atividade Técnica — Engenheiro(a) de Dados Mobato

> Este documento descreve **o que você precisa entregar**. Se ainda não rodou o ambiente, comece pelo `README.md`.

---

## Contexto de negócio

A Mobato é a marca de soluções digitais do Grupo Revise para o setor automotivo. Uma das frentes do nosso Data Lake é integrar dados das oficinas parceiras — atendimentos, garantias, vendas de serviço — em uma plataforma analítica única.

Você vai construir um pipeline em escala reduzida que reproduz o tipo de trabalho que fazemos em produção: ingerir dados de um banco transacional, tratar e modelar dimensionalmente, e disponibilizar para análise.

> **Sobre o banco**: em produção real usamos **SQL Server** como sistema operacional. Para este exercício, optamos por **PostgreSQL** apenas para simplificar o setup — as habilidades de leitura JDBC, particionamento e tratamento de fontes transacionais são equivalentes, e queremos seu tempo focado em modelagem e qualidade, não em configuração de driver.

---

## O que você recebeu pronto

Três tabelas já populadas no Postgres (schema `mobato`):

### `mobato.vendas_oficina` — eventos de venda/atendimento

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_venda` | VARCHAR | ID gerado pelo sistema OLTP |
| `id_oficina` | VARCHAR | FK para oficina |
| `id_veiculo` | VARCHAR | Identificador do veículo atendido |
| `valor` | NUMERIC | Valor do serviço |
| `data_hora_evento` | TIMESTAMP | Quando o atendimento aconteceu |
| `data_carga` | TIMESTAMP | Quando chegou no nosso pipeline |

**~100k linhas**, com **duplicatas plantadas intencionalmente**: a mesma transação aparece com `id_venda` diferente, mesmo combo `(id_veiculo, id_oficina, valor)`, dentro de janela de 60 segundos. Você precisa tratar isso.

### `mobato.oficinas` — cadastro atual

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_oficina` | VARCHAR | PK |
| `nome` | VARCHAR | Nome fantasia |
| `cidade`, `uf` | VARCHAR | Localização atual |
| `plano` | VARCHAR | Bronze / Silver / Gold |
| `data_cadastro` | DATE | Data original de entrada |
| `data_atualizacao` | DATE | Última mudança |
| `status` | VARCHAR | "ativa" |

**200 oficinas**. Reflete apenas o **estado atual** (snapshot). Mudanças passadas não estão aqui.

### `mobato.oficinas_historico` — versões antigas

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_oficina` | VARCHAR | FK para oficina |
| `nome`, `cidade`, `uf`, `plano` | VARCHAR | Atributos vigentes naquela versão |
| `data_inicio_validade` | DATE | Início do período |
| `data_fim_validade` | DATE | Fim do período (inclusive) |

**18 versões** distribuídas em 14 oficinas. Cada linha representa um período em que a oficina teve um plano/cidade diferente.

> **Dica**: para construir o SCD Type 2, você vai querer **fazer UNION dos dois** (oficinas + oficinas_historico) e converter em uma única tabela versionada. Isso reproduz o caso real onde o sistema OLTP só tem snapshot atual + log de auditoria histórica.

---

## O que você precisa entregar

### 1. Pipeline funcional em PySpark + Delta Lake

- Roda ponta a ponta com **um único comando** (sugerimos `make run`).
- Estruturado em camadas — sugerimos **Bronze** (limpa, deduplicada) e **Gold** (modelo dimensional). Use `output/bronze/` e `output/gold/`.
- **Idempotente**: rodar duas vezes não duplica dados.

### 2. Dois datasets gold em Delta Lake

#### `f_vendas` (fato)

- 1 linha por venda válida.
- **Grão claramente definido** no seu README — "1 linha por venda finalizada, identificada por `id_venda`".
- **Surrogate key** (`sk_oficina`) apontando para a versão da `d_oficinas` **vigente em `data_hora_evento`**, não a versão atual.
- Sem duplicatas (você tratou as plantadas).

#### `d_oficinas` (dimensão SCD Type 2)

- Combina `oficinas` + `oficinas_historico` em uma única dimensão versionada.
- **Surrogate key** (`sk_oficina`) auto-incremento ou hash determinístico.
- Mantém a **business key** (`id_oficina`) para rastreio.
- Colunas mínimas: `sk_oficina`, `id_oficina`, `nome`, `cidade`, `uf`, `plano`, `data_inicio_validade`, `data_fim_validade`, `flag_atual`.
- Versão atual marcada com `flag_atual = true` e `data_fim_validade = '9999-12-31'` (ou NULL — sua escolha, justifique).

### 3. Pelo menos uma query SQL analítica

Documentada no README, com:
- A **pergunta de negócio** que ela responde (ex: "Qual o ticket médio por plano vigente nos últimos 3 meses?").
- A **query** propriamente.
- Por que ela usa `d_oficinas` SCD2 em vez de só ler `oficinas` direto do Postgres.

### 4. Pelo menos 3 testes reais

Sugestões do que vale a pena testar:

- **Dedup funcionou**: depois do bronze, não há duplicatas dentro da janela de 60s.
- **SCD2 versionou corretamente**: oficinas com histórico têm múltiplas linhas em `d_oficinas`, oficinas sem histórico têm apenas 1.
- **Grão da fato**: `f_vendas` não tem `id_venda` duplicado.
- **Lookup temporal correto**: para uma oficina que mudou de plano, vendas anteriores à mudança apontam para a versão antiga.

Use `pytest` (já configurado em `tests/conftest.py`). Testes decorativos (`assert True`) **não contam** e levantam alerta na revisão.

### 5. README com decisões arquiteturais

**Substitua o `README.md` atual pelo seu**. Inclua:

- Como instalar e rodar (testar em uma máquina limpa antes de submeter).
- **Decisões que você tomou e os trade-offs assumidos**. Exemplos:
  - Como você gerou a surrogate key e por quê.
  - Como você lidou com escrita Delta (overwrite, MERGE, append).
  - Por que escolheu uma estratégia de dedup em vez de outra.
- **Como esse pipeline rodaria em produção AWS na Mobato**. Não precisa código — só raciocínio. Mencione: Glue Workflows, EventBridge, Lake Formation, S3. 1-2 parágrafos.
- **Seção "Uso de IA"** (obrigatória — veja abaixo).

### 6. Seção "Uso de IA" no README

**Obrigatória, com peso na avaliação.**

Sabemos que ferramentas de IA fazem parte do trabalho de qualquer engenheiro Sênior hoje. Não somos contra. O que avaliamos é **maturidade no uso**.

Declare no README:

- Quais ferramentas de IA você usou (Copilot, Cursor, ChatGPT, Claude, etc.).
- Em que partes do projeto (geração de código, debug, documentação, modelagem).
- Onde você **não** confiou na IA e preferiu fazer manualmente — e por quê.
- Algum caso em que a IA induziu ao erro, e como você percebeu.

Não usar IA é uma resposta válida — declare. **Mentir sobre o uso é o único red flag automático nesta atividade.**

### 7. Repositório Git público

- GitHub ou GitLab.
- **Commits incrementais** ao longo do trabalho — não um único commit gigante com tudo pronto.
- `.gitignore` apropriado (já incluído no template).
- Atenção: não comite credenciais, mesmo de Docker local.

---

## Diferenciais (opcionais)

Se você entregou todos os obrigatórios com qualidade e tem tempo, escolha 1 ou 2 dos itens abaixo. **Não tente entregar tudo** — capacidade de priorizar é parte do que avaliamos.

- **Data contract**: arquivo YAML/JSON formalizando o schema esperado da fonte (`vendas_oficina`), versionado em Git.
- **CI básico**: GitHub Actions ou GitLab CI rodando lint + testes a cada push/PR.
- **Time travel demo**: uma query mostrando estado de uma tabela Delta em versão anterior (útil para auditoria).
- **Diagrama de modelo dimensional**: PNG, Mermaid ou ferramenta de sua escolha.

---

## Como sua entrega será avaliada

| Critério | Peso |
|---|---|
| Modelagem dimensional (grão, SCD2, surrogate keys) | 25% |
| Código limpo, modular, com tipagem | 20% |
| Pipeline funcional ponta a ponta | 15% |
| Testes de qualidade (que validam comportamento real) | 15% |
| README e documentação (incluindo decisões arquiteturais) | 10% |
| Idempotência e reprocessamento | 10% |
| Declaração honesta sobre uso de IA | 5% |

---

## Defesa ao vivo (após a entrega)

Depois que você submeter, agendaremos uma sessão de **~30 minutos** onde vamos revisar seu código juntos — formato pair review. Vamos discutir:

- Por que você fez as escolhas de modelagem que fez.
- Como você desenharia esse pipeline em produção AWS (Glue, EventBridge, Lake Formation) — não precisa preparar nada, vamos discutir na hora.
- O que você faria diferente com mais tempo.
- Como você resolveria cenários de falha ou crescimento de volume.

É uma conversa, não uma prova oral. Se você não souber algo, **dizer "não sei, mas pensaria assim" vale mais do que tentar enrolar**.

---

## Prazos

- **5 dias corridos** a partir do recebimento.
- Pode entregar antes — não há vantagem nem desvantagem em entregar mais cedo.
- Defesa ao vivo agendada nos 3 dias seguintes.

## Se algo der errado

Imprevistos acontecem. Se em algum momento você precisar de **mais tempo** ou de **ajuste no escopo**, fale conosco **antes do prazo, não depois**. Avaliamos caso a caso e somos flexíveis quando há comunicação clara.

---

## Como entregar

Envie por e-mail o link do **repositório Git público** para o RH (e-mail no convite original). Se quiser, inclua uma observação curta com algo que você queira destacar — não é obrigatório.

Boa sorte e divirta-se. Estamos torcendo por você.
