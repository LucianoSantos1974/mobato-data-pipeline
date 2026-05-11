-- ============================================================================
-- Inicialização do PostgreSQL para o take-home da Mobato
-- ============================================================================
-- Este script é executado automaticamente quando o container Postgres sobe
-- pela primeira vez (via /docker-entrypoint-initdb.d/).
--
-- O que ele faz:
--   1. Cria o schema 'mobato' (separado do public para não poluir)
--   2. Cria 3 tabelas: vendas_oficina, oficinas, oficinas_historico
--   3. Carrega os CSVs montados em /seed/
--   4. Cria índices úteis para extração via JDBC
--
-- IMPORTANTE: este script faz parte do ambiente de teste e NÃO representa
-- a estrutura exata do banco transacional em produção. É um snapshot
-- simplificado para o exercício.
-- ============================================================================

\echo 'Iniciando carga de dados de teste...'

-- ----------------------------------------------------------------------------
-- Schema
-- ----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS mobato;
SET search_path TO mobato, public;

-- ----------------------------------------------------------------------------
-- Tabela: oficinas (estado atual — snapshot do sistema operacional)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS oficinas (
    id_oficina         VARCHAR(20)  PRIMARY KEY,
    nome               VARCHAR(120) NOT NULL,
    cidade             VARCHAR(80)  NOT NULL,
    uf                 CHAR(2)      NOT NULL,
    plano              VARCHAR(20)  NOT NULL,
    data_cadastro      DATE         NOT NULL,
    data_atualizacao   DATE         NOT NULL,
    status             VARCHAR(20)  NOT NULL DEFAULT 'ativa'
);

COMMENT ON TABLE oficinas IS
    'Snapshot ATUAL das oficinas parceiras. Reflete o estado de hoje. Mudanças históricas (plano, cidade) estão em oficinas_historico.';

\copy mobato.oficinas (id_oficina, nome, cidade, uf, plano, data_cadastro, data_atualizacao, status) FROM '/seed/oficinas.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');

-- ----------------------------------------------------------------------------
-- Tabela: oficinas_historico (versões antigas — log de auditoria)
-- ----------------------------------------------------------------------------
-- No mundo real, esse "log" pode vir de:
--   - Tabela de auditoria do sistema OLTP
--   - Captura via CDC (Debezium, AWS DMS)
--   - Snapshots manuais de auditoria
-- Para o exercício, fornecemos as versões antigas já consolidadas.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS oficinas_historico (
    id_oficina            VARCHAR(20)  NOT NULL,
    nome                  VARCHAR(120) NOT NULL,
    cidade                VARCHAR(80)  NOT NULL,
    uf                    CHAR(2)      NOT NULL,
    plano                 VARCHAR(20)  NOT NULL,
    data_inicio_validade  DATE         NOT NULL,
    data_fim_validade     DATE         NOT NULL,
    PRIMARY KEY (id_oficina, data_inicio_validade)
);

COMMENT ON TABLE oficinas_historico IS
    'Versões antigas das oficinas. Cada linha representa um período em que um conjunto de atributos (plano, cidade) esteve vigente. A versão atual NÃO está aqui — está em mobato.oficinas.';

\copy mobato.oficinas_historico (id_oficina, nome, cidade, uf, plano, data_inicio_validade, data_fim_validade) FROM '/seed/oficinas_historico.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');

-- ----------------------------------------------------------------------------
-- Tabela: vendas_oficina (eventos de venda/atendimento)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS vendas_oficina (
    id_venda           VARCHAR(20)   PRIMARY KEY,
    id_oficina         VARCHAR(20)   NOT NULL,
    id_veiculo         VARCHAR(20)   NOT NULL,
    valor              NUMERIC(10,2) NOT NULL,
    data_hora_evento   TIMESTAMP     NOT NULL,
    data_carga         TIMESTAMP     NOT NULL
);

COMMENT ON TABLE vendas_oficina IS
    'Eventos de venda/atendimento nas oficinas. NOTA: contém duplicatas plantadas intencionalmente — a mesma transação aparece com id_venda diferente, dentro de janela de 60 segundos, mesmo combo (id_veiculo, id_oficina, valor). Você precisa tratar isso.';

\copy mobato.vendas_oficina (id_venda, id_oficina, id_veiculo, valor, data_hora_evento, data_carga) FROM '/seed/vendas.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');

-- ----------------------------------------------------------------------------
-- Índices úteis para extração via JDBC
-- ----------------------------------------------------------------------------
-- Em produção, a extração via Spark JDBC tipicamente particiona por uma
-- coluna numérica/temporal. Criamos índices para suportar essa leitura.
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_vendas_data_hora
    ON mobato.vendas_oficina (data_hora_evento);

CREATE INDEX IF NOT EXISTS idx_vendas_oficina
    ON mobato.vendas_oficina (id_oficina);

-- ----------------------------------------------------------------------------
-- Verificação final
-- ----------------------------------------------------------------------------
\echo ''
\echo '=== Carga concluída — contagens ==='

SELECT 'oficinas'           AS tabela, COUNT(*) AS linhas FROM mobato.oficinas
UNION ALL
SELECT 'oficinas_historico' AS tabela, COUNT(*) AS linhas FROM mobato.oficinas_historico
UNION ALL
SELECT 'vendas_oficina'     AS tabela, COUNT(*) AS linhas FROM mobato.vendas_oficina;

\echo ''
\echo 'Banco pronto para uso. Connection string para JDBC:'
\echo '  jdbc:postgresql://postgres:5432/mobato'
\echo '  user: mobato_user'
\echo '  password: mobato_pass (em produção real, jamais hardcodar — use Secrets Manager)'
