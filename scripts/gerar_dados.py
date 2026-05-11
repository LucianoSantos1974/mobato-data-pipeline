"""
Gera CSVs sintéticos para o take-home da Mobato.

Saída:
- data/vendas.csv         ~100k linhas, com ~3% duplicatas plantadas
- data/oficinas.csv       200 oficinas (estado atual)
- data/oficinas_historico.csv   ~30 versões antigas (mudanças de plano/cidade)

Padrão de duplicatas plantadas:
- Mesmo (id_veiculo, id_oficina, valor, data_hora_evento) com id_venda diferente,
  separadas por <60s — segue exatamente o cenário da P1 da entrevista.

Padrão de SCD2 nas oficinas:
- oficinas.csv tem o estado ATUAL (snapshot do Postgres em produção).
- oficinas_historico.csv tem versões antigas, com data_fim_validade preenchida.
- O candidato deve fazer UNION dos dois e modelar como SCD2 no Delta.
"""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)  # determinismo: todo candidato recebe os mesmos dados

OUT_DIR = Path(__file__).resolve().parent.parent / "data"
OUT_DIR.mkdir(exist_ok=True)

PLANOS = ["Bronze", "Silver", "Gold"]
CIDADES = [
    ("São Paulo", "SP"), ("Rio de Janeiro", "RJ"), ("Belo Horizonte", "MG"),
    ("Curitiba", "PR"), ("Porto Alegre", "RS"), ("Salvador", "BA"),
    ("Recife", "PE"), ("Fortaleza", "CE"), ("Brasília", "DF"),
    ("Goiânia", "GO"), ("Manaus", "AM"), ("Campinas", "SP"),
]
NOMES_OFICINA = [
    "Auto Center", "Mecânica", "Garage", "Oficina", "Centro Automotivo",
    "Servi-Car", "AutoFix", "Premium Motors", "RodaCar", "TurboMec"
]
SOBRENOMES = [
    "Vila Mariana", "Santana", "Centro", "Tatuapé", "Pinheiros", "Lapa",
    "Moema", "Ipiranga", "Liberdade", "Brooklin", "Mooca", "Bela Vista",
    "Itaim", "Jardins", "Bom Retiro", "Saúde", "Aclimação", "Penha",
    "do João", "do Pedro", "do Carlos", "Leste", "Norte", "Sul"
]

INICIO_HISTORICO = datetime(2024, 1, 1)
FIM_HISTORICO    = datetime(2026, 4, 30)


# ---------------------------------------------------------------------------
# Oficinas
# ---------------------------------------------------------------------------
def gerar_oficinas():
    """
    Gera 200 oficinas. Para ~10% delas, gera 1-2 versões antigas (mudanças
    de plano e/ou cidade) que vão para o oficinas_historico.csv.
    """
    oficinas_atual = []
    oficinas_historico = []

    for i in range(1, 201):
        id_oficina = f"OF-{i:04d}"
        nome_base = random.choice(NOMES_OFICINA)
        sobrenome = random.choice(SOBRENOMES)
        nome = f"{nome_base} {sobrenome}"

        # Estado atual
        cidade_atual, uf_atual = random.choice(CIDADES)
        plano_atual = random.choices(PLANOS, weights=[5, 3, 2])[0]
        data_cadastro = INICIO_HISTORICO + timedelta(days=random.randint(0, 365))

        # ~10% das oficinas têm 1-2 mudanças no histórico
        tem_historico = random.random() < 0.10
        if tem_historico:
            n_versoes_antigas = random.choice([1, 2])
            data_inicio = data_cadastro
            for v in range(n_versoes_antigas):
                # versão antiga
                cidade_v, uf_v = random.choice(CIDADES)
                plano_v = random.choice(PLANOS)

                # data_fim da versão antiga é uma data entre o cadastro e hoje
                dias_max = (FIM_HISTORICO - data_inicio).days
                if dias_max < 30:
                    break
                data_fim = data_inicio + timedelta(days=random.randint(30, dias_max - 30))

                oficinas_historico.append({
                    "id_oficina": id_oficina,
                    "nome": nome,
                    "cidade": cidade_v,
                    "uf": uf_v,
                    "plano": plano_v,
                    "data_inicio_validade": data_inicio.strftime("%Y-%m-%d"),
                    "data_fim_validade": data_fim.strftime("%Y-%m-%d"),
                })

                data_inicio = data_fim + timedelta(days=1)

            # estado atual começa após a última versão antiga
            data_atualizacao = data_inicio
        else:
            data_atualizacao = data_cadastro

        oficinas_atual.append({
            "id_oficina": id_oficina,
            "nome": nome,
            "cidade": cidade_atual,
            "uf": uf_atual,
            "plano": plano_atual,
            "data_cadastro": data_cadastro.strftime("%Y-%m-%d"),
            "data_atualizacao": data_atualizacao.strftime("%Y-%m-%d"),
            "status": "ativa",
        })

    return oficinas_atual, oficinas_historico


# ---------------------------------------------------------------------------
# Vendas
# ---------------------------------------------------------------------------
def gerar_vendas(oficinas_atual, n_vendas=100_000, taxa_duplicatas=0.03):
    """
    Gera n_vendas linhas. Para ~taxa_duplicatas das vendas, planta 1-2
    duplicatas com id_venda diferente, mesmo combo de chave de negócio,
    em janela de até 60 segundos.
    """
    vendas = []
    id_venda_counter = 1

    # Veículos: 5000 únicos, alguns aparecem mais que outros (skew controlado)
    veiculos = [f"V-{i:05d}" for i in range(1, 5001)]

    # Quantos eventos "originais" vou gerar (antes de plantar duplicatas)
    n_originais = int(n_vendas / (1 + taxa_duplicatas))

    for _ in range(n_originais):
        id_venda = f"VND-{id_venda_counter:08d}"
        id_venda_counter += 1

        id_oficina = random.choice(oficinas_atual)["id_oficina"]
        id_veiculo = random.choice(veiculos)

        # Valores realistas: distribuição com cauda longa
        valor = round(random.choices(
            [random.uniform(80, 300),
             random.uniform(300, 800),
             random.uniform(800, 2500),
             random.uniform(2500, 8000)],
            weights=[5, 4, 2, 1]
        )[0], 2)

        # data_hora_evento: distribuída no histórico
        delta_seconds = random.randint(0, int((FIM_HISTORICO - INICIO_HISTORICO).total_seconds()))
        data_hora_evento = INICIO_HISTORICO + timedelta(seconds=delta_seconds)

        # data_carga: alguns minutos a algumas horas após o evento
        data_carga = data_hora_evento + timedelta(seconds=random.randint(30, 7200))

        venda = {
            "id_venda": id_venda,
            "id_oficina": id_oficina,
            "id_veiculo": id_veiculo,
            "valor": valor,
            "data_hora_evento": data_hora_evento.strftime("%Y-%m-%d %H:%M:%S"),
            "data_carga": data_carga.strftime("%Y-%m-%d %H:%M:%S"),
        }
        vendas.append(venda)

        # Plantar duplicata?
        if random.random() < taxa_duplicatas:
            n_dups = random.choice([1, 1, 2])  # geralmente 1, raramente 2
            for _ in range(n_dups):
                id_venda_dup = f"VND-{id_venda_counter:08d}"
                id_venda_counter += 1

                # offset de 1-58 segundos: cabe na janela de 60s
                offset_sec = random.randint(1, 58)
                data_hora_dup = data_hora_evento + timedelta(seconds=offset_sec)
                data_carga_dup = data_hora_dup + timedelta(seconds=random.randint(30, 7200))

                vendas.append({
                    "id_venda": id_venda_dup,
                    "id_oficina": id_oficina,        # mesmo
                    "id_veiculo": id_veiculo,        # mesmo
                    "valor": valor,                   # mesmo
                    "data_hora_evento": data_hora_dup.strftime("%Y-%m-%d %H:%M:%S"),
                    "data_carga": data_carga_dup.strftime("%Y-%m-%d %H:%M:%S"),
                })

    # Embaralha para que duplicatas não fiquem necessariamente próximas no arquivo
    random.shuffle(vendas)
    return vendas


# ---------------------------------------------------------------------------
# Escrita
# ---------------------------------------------------------------------------
def escrever_csv(path, rows, fieldnames):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, quoting=csv.QUOTE_MINIMAL)
        writer.writeheader()
        writer.writerows(rows)


def main():
    print("Gerando oficinas...")
    oficinas_atual, oficinas_historico = gerar_oficinas()

    escrever_csv(
        OUT_DIR / "oficinas.csv",
        oficinas_atual,
        ["id_oficina", "nome", "cidade", "uf", "plano",
         "data_cadastro", "data_atualizacao", "status"]
    )
    print(f"  -> data/oficinas.csv ({len(oficinas_atual)} linhas)")

    escrever_csv(
        OUT_DIR / "oficinas_historico.csv",
        oficinas_historico,
        ["id_oficina", "nome", "cidade", "uf", "plano",
         "data_inicio_validade", "data_fim_validade"]
    )
    print(f"  -> data/oficinas_historico.csv ({len(oficinas_historico)} linhas)")

    print("Gerando vendas...")
    vendas = gerar_vendas(oficinas_atual)
    escrever_csv(
        OUT_DIR / "vendas.csv",
        vendas,
        ["id_venda", "id_oficina", "id_veiculo", "valor",
         "data_hora_evento", "data_carga"]
    )
    print(f"  -> data/vendas.csv ({len(vendas)} linhas)")

    print("\nDados gerados com sucesso.")


if __name__ == "__main__":
    main()
