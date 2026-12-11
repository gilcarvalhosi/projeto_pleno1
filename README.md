# 🇧🇷🚢 Comex Brasil Lakehouse — Inteligência da Balança Comercial Brasileira

[![CI · Qualidade, Bundle & Cibersegurança](https://github.com/gilcarvalhosi/projeto_pleno1/actions/workflows/ci.yml/badge.svg)](https://github.com/gilcarvalhosi/projeto_pleno1/actions/workflows/ci.yml)
[![Deploy · GitHub Pages](https://github.com/gilcarvalhosi/projeto_pleno1/actions/workflows/pages.yml/badge.svg)](https://gilcarvalhosi.github.io/projeto_pleno1/)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition%20%7C%20Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%2B%20CDF-00ADD8?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governan%C3%A7a-1B3139)
![DAB](https://img.shields.io/badge/Databricks-Asset%20Bundles-0F4C81)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Security](https://img.shields.io/badge/Security-Zero%20Secrets%20%7C%20Bandit%20%2B%20Ruff-16A34A)

---

## 🎯 Visão Geral e Pergunta de Negócio

O **Comex Brasil Lakehouse** é um pipeline ponta a ponta de Engenharia de Dados construído no **Databricks (Serverless + Unity Catalog + Delta Lake + Databricks Asset Bundles)** que consome dados oficiais da **API pública ComexStat (MDIC)** — **100% sem autenticação** — da camada **Landing** até a camada **Gold**, entregando **6 tabelas analíticas em SQL**, auditoria contínua de **Data Quality** e **6 relatórios HTML interativos** no padrão brasileiro.

### 💡 Pergunta Central de Negócio
> **Como evoluiu a Balança Comercial do Brasil em 2025 em exportações, importações, saldo comercial, desempenho estadual (UF), pauta de produtos (capítulos NCM) e valor agregado (`US$/kg`), com reconciliação 100% comprovada desde a API oficial até os indicadores executivos?**

---

## 📊 Relatórios Executivos Interativos (GitHub Pages)

Todos os relatórios são publicados automaticamente no **GitHub Pages** via [`.github/workflows/pages.yml`](.github/workflows/pages.yml), são **100% autossuficientes (sem scripts externos/CDN)**, com gráficos interativos, tabelas filtráveis e **datas (`dd/MM/yyyy`) e valores no padrão brasileiro (`pt-BR`)**:

- 🏠 **[Portal Central de Relatórios (GitHub Pages)](https://gilcarvalhosi.github.io/projeto_pleno1/)** — Acesso unificado com KPIs consolidados de 2025.

| # | Relatório HTML (Acesso Direto no GitHub Pages) | Tabela Gold Origem | Pergunta de Negócio Respondida |
|---|---|---|---|
| 1 | 📈 **[01 · Balança Comercial Mensal](https://gilcarvalhosi.github.io/projeto_pleno1/01_balanca_comercial_mensal.html)** | `gold.balanca_comercial_mensal` | Como evoluíram mês a mês as exportações, importações, o superávit e o índice de cobertura? |
| 2 | 🗺️ **[02 · Ranking por Estado (UF)](https://gilcarvalhosi.github.io/projeto_pleno1/02_ranking_estados_uf.html)** | `gold.desempenho_por_uf` | Quais estados brasileiros concentram os maiores superávits e déficits comerciais? |
| 3 | 📦 **[03 · Pauta por Capítulo NCM](https://gilcarvalhosi.github.io/projeto_pleno1/03_pauta_exportadora_importadora.html)** | `gold.pauta_por_capitulo_ncm` | Quais cadeias produtivas (capítulos NCM) dominam as exportações e importações? |
| 4 | ⚙️ **[04 · Valor Agregado Setorial (`US$/kg`)](https://gilcarvalhosi.github.io/projeto_pleno1/04_valor_agregado_setorial.html)** | `gold.valor_agregado_setorial` | Qual o contraste de densidade econômica (`US$/kg`) entre commodities e alta tecnologia? |
| 5 | 🌾 **[05 · Sazonalidade por Macrorregião](https://gilcarvalhosi.github.io/projeto_pleno1/05_sazonalidade_macroregioes.html)** | `gold.balanca_por_regiao_mes` | Como a sazonalidade de safras e polos industriais afeta cada Macrorregião do Brasil? |
| 6 | 🛡️ **[06 · Governança, Reconciliação & DQ](https://gilcarvalhosi.github.io/projeto_pleno1/06_qualidade_governanca_reconciliacao.html)** | `gold.resumo_qualidade_e_escopo` | Os números batem 100% da API à Gold? Quais anomalias reais existem nos dados de 2025? |

> 💡 **Uso offline:** os mesmos arquivos HTML ficam versionados em `reports/` e podem ser abertos localmente com duplo clique após clonar o repositório.

---

## 🏗️ Arquitetura Medalhão no Databricks

```mermaid
flowchart LR
    API["🌐 API ComexStat (MDIC)<br/>POST /general · GET /dates/updated<br/>Sem autenticação · JSON"]

    subgraph UC["🛡️ Unity Catalog · Catálogo: comex_brasil"]
        direction LR
        LAND["📂 Landing Volume<br/>/Volumes/comex_brasil/bronze/landing/<br/>comexstat/&lt;fluxo&gt;/ano=2025/mes=MM/dados.json<br/>(byte a byte + conferido)"]
        BRZ["🥉 Bronze (Auto Loader)<br/>bronze.export_raw<br/>bronze.import_raw<br/>bronze.controle_api"]
        SLV["🥈 Silver (Contrato + MERGE + DQ)<br/>silver.operacoes_comex<br/>PARTITIONED BY (ano, mes)<br/>+ silver.dq_audit + CDF"]
        GLD["🥇 Gold (6 Tabelas SQL)<br/>balanca_comercial_mensal<br/>desempenho_por_uf<br/>pauta_por_capitulo_ncm<br/>valor_agregado_setorial<br/>balanca_por_regiao_mes<br/>resumo_qualidade_e_escopo"]
    end

    REP["📊 Relatórios HTML<br/>reports/01..06 + index.html<br/>Gráficos Interativos · Padrão BR"]

    API -->|"01_bronze_ingestao.py<br/>Retry + Reconciliação FOB/KG"| LAND
    LAND -->|"cloudFiles (availableNow)<br/>Checkpoint isolado por fluxo"| BRZ
    BRZ -->|"02_silver_operacoes.py<br/>Explode + Cast + Dedup + 7 DQ + MERGE"| SLV
    SLV -->|"03_gold_analitico.py<br/>SQL CREATE OR REPLACE + Soma Exata"| GLD
    GLD --> REP
```

### ⛓️ Orquestração do Job no Databricks Asset Bundle (`databricks.yml`)

```mermaid
flowchart LR
    S["00 · setup_catalogo"] --> BE["01 · bronze_export<br/>(fluxo=export)"]
    S --> BI["01 · bronze_import<br/>(fluxo=import)"]
    BE --> SE["02 · silver_export<br/>(fluxo=export)"]
    BI --> SI["02 · silver_import<br/>(fluxo=import)"]
    SE -->|"Sequencial: evita<br/>ConcurrentAppendException"| SI
    SI --> G["03 · gold_analitico<br/>(6 tabelas Gold + conferência)"]
```

---

## 🌐 Sobre a API Pública Escolhida (ComexStat — MDIC)

| Característica | Detalhamento |
|---|---|
| **Provedor Oficial** | Ministério do Desenvolvimento, Indústria, Comércio e Serviços (MDIC) — Governo Federal |
| **Endpoints** | `POST https://api-comexstat.mdic.gov.br/general` e `GET https://api-comexstat.mdic.gov.br/general/dates/updated` |
| **Autenticação** | **Não exige chave/token** (100% pública) |
| **Formato** | REST JSON (`data.list`, `success`, `language`) |
| **Fatia Parametrizada (Bronze)** | `fluxo` (`export` ou `import`) + `ano` (`2025`) + `extrair` (`sim` ou `nao`) |
| **Proteção contra Carga Parcial** | Cada mês retorna integralmente em **1 única chamada** (~1.525 a 1.741 linhas/mês) e só é gravado na Landing se `SUM(metricFOB)` e `SUM(metricKG)` baterem **100%** com uma consulta independente de controle (`details=["chapter"]`) |
| **Última Revisão Oficial Testada** | `04/12/2026` (`updated = 2026-12-04`) |

---

## 🧭 Decisões Técnicas Documentadas

### 1. Grão, Chave Primária e Critério de Versão
- **Bronze (`bronze.<fluxo>_raw`):** `1 linha = 1 resposta mensal JSON` (12 arquivos/ano por fluxo), espelho fiel da API + colunas de auditoria (`_ingested_at`, `_source_file`, `_fluxo`, `_api_updated_date`) e partições Hive (`ano`, `mes`).
- **Silver (`silver.operacoes_comex`):** `1 linha = 1 combinação única de (fluxo, ano, mes, uf_nome, codigo_capitulo)`.
  - **Chave Primária (`PRIMARY KEY`):** `(fluxo, ano, mes, uf_nome, codigo_capitulo)`.
  - **Particionamento Físico:** `PARTITIONED BY (ano, mes)` — estrutura Hive (`ano=2025/mes=01`) facilitando parametrização e *partition pruning*.
  - **Critério de Versão (`atualizado_em`):** data oficial retornada por `GET /general/dates/updated` (revisões mensais oficiais do MDIC). O `MERGE` só atualiza quando `s.atualizado_em > t.atualizado_em`.
  - **Change Data Feed (`delta.enableChangeDataFeed = true`):** habilitado para auditar antes/depois de revisões futuras do MDIC.
  - **Serialização na Silver (`silver_import` depende de `silver_export`):** as duas tasks Bronze rodam em paralelo (tabelas e checkpoints isolados); na Silver, ambas fazem `MERGE` na mesma tabela Delta, portanto rodam sequencialmente para evitar `ConcurrentAppendException`.
- **Gold (`gold.*`):** recriadas atomicamente com `CREATE OR REPLACE TABLE ... COMMENT ...` em SQL puro (pequenas, derivadas e legíveis para analistas).

### 2. Reconciliação Exata entre Todas as Camadas (Dados Reais de 2025)

| Camada / Objeto | Registros Export | Registros Import | Total Registros | Corrente FOB 2025 (US$) | Status |
|---|---:|---:|---:|---:|:---:|
| **API ComexStat (`controle_api`)** | `18.724` | `20.326` | **`39.050`** | **US$ 628.486.890.020** | ✅ `bate = true` |
| **Landing Volume (`24` arquivos JSON)** | `18.724` | `20.326` | **`39.050`** | **US$ 628.486.890.020** | ✅ `bate = true` |
| **Bronze (`export_raw` + `import_raw`)** | `18.724` | `20.326` | **`39.050`** | **US$ 628.486.890.020** | ✅ `bate = true` |
| **Silver (`operacoes_comex`)** | `18.724` | `20.326` | **`39.050`** | **US$ 628.486.890.020** | ✅ `bate = true` |
| **Gold (todas as 6 tabelas SQL)** | `18.724` | `20.326` | **`39.050`** | **US$ 628.486.890.020** | ✅ `bate = true` |

- **Exportações 2025:** `US$ 348.278.456.345` (`859,83 milhões de toneladas`)
- **Importações 2025:** `US$ 280.208.433.675` (`186,87 milhões de toneladas`)
- **Superávit Comercial 2025:** **`+US$ 68.070.022.670`** (positivo nos 12 meses do ano!)
- **Nota de Transparência Técnica:** a soma de `details=["state", "chapter"]` bate **100,0000%** com `details=["chapter"]` em todos os 24 meses. Frente ao agregado macro sem capítulo (`details=[]`), há diferença residual de `US$ 6.155` em exportações (`0,0000018%`) e `US$ 150` em importações (`0,00000005%`) oriunda de registros sem capítulo NCM atribuído no banco de origem do MDIC.

### 3. Idempotência Comprovada
- **Landing:** caminho determinístico (`ano=2025/mes=01/dados.json`) sobrescrito apenas após reconciliação completa.
- **Bronze:** Auto Loader (`cloudFiles`) com checkpoint isolado por fluxo → **2ª execução grava `0` linhas novas**.
- **Silver:** deduplicação por `Window + row_number()` + `MERGE` com condição `s.atualizado_em > t.atualizado_em` → **2º `MERGE` retorna `num_affected_rows = 0`** (validado automaticamente no notebook `02_silver_operacoes.py` e nos testes unitários).

### 4. Regras de Data Quality na Silver (`silver.dq_audit` — Baseadas nos Dados Reais de 2025)

| Código | Regra Avaliada | Severidade | Violações (2025) | Decisão Documentada |
|---|---|---|---:|---|
| `DQ01_CHAVE_NULA` | Nenhum campo da chave primária pode ser nulo/vazio | 🔴 Bloqueante | `0` | Falha o Job (`AssertionError`) |
| `DQ02_CHAVE_DUPLICADA` | Unicidade estrita por `(fluxo, ano, mes, uf_nome, codigo_capitulo)` | 🔴 Bloqueante | `0` | Falha o Job (`AssertionError`) |
| `DQ03_VALOR_NEGATIVO` | `valor_fob_usd >= 0` e `peso_kg >= 0` | 🔴 Bloqueante | `0` | Falha o Job (`AssertionError`) |
| `DQ04_COMPETENCIA_INVALIDA` | `mes BETWEEN 1 AND 12` e `referencia_mes <= current_date()` | 🔴 Bloqueante | `0` | Falha o Job (`AssertionError`) |
| `DQ05_PESO_ZERADO_COM_FOB` | `peso_kg = 0 AND valor_fob_usd > 0` | 🟡 Informativa | `368` (`201` exp / `167` imp) | **Mantido com flag** `dq_peso_zerado = true` e `valor_por_kg_usd = NULL` (dado real: energia elétrica, itens < 1 kg) |
| `DQ06_FOB_ZERADO` | `valor_fob_usd = 0` | 🟡 Informativa | `25` (`22` exp / `3` imp) | **Mantido com flag** `dq_fob_zerado = true` (amostras/doações oficiais sem valor comercial) |
| `DQ07_UF_NAO_DECLARADA` | `uf_nome = 'Não Declarada'` | 🟡 Informativa | `603` (`603` exp / `0` imp) | **Mantido com flag** `uf_declarada = false` e `uf_sigla = 'ND'` (provisão de bordo e regimes especiais oficiais do MDIC) |

---

## 📁 Estrutura do Repositório

```text
projeto_pleno1/
├── .github/
│   └── workflows/
│       ├── ci.yml                       # 🤖 CI/CD: Ruff, Bandit (SAST), Pytest, validação YAML e anti-secrets
│       └── pages.yml                    # 🌐 Deploy automático dos relatórios HTML no GitHub Pages
├── .vscode/
│   └── extensions.json                  # 🧩 Extensões recomendadas (Databricks, Python, Ruff, YAML)
├── notebooks/
│   ├── 00_setup_catalogo.py             # 🛡️ Setup idempotente do Unity Catalog (schemas + volumes)
│   ├── 01_bronze_ingestao.py            # 🥉 Extração conferida (API -> Landing) + Auto Loader -> Bronze
│   ├── 02_silver_operacoes.py           # 🥈 Contrato, particionamento (ano,mes), 7 DQ, MERGE idempotente + CDF
│   └── 03_gold_analitico.py             # 🥇 6 tabelas Gold em SQL puro + reconciliação Silver vs Gold
├── reports/
│   ├── index.html                       # 🏠 Portal executivo dos relatórios (100% offline)
│   ├── 01_balanca_comercial_mensal.html # 📈 Balança comercial mês a mês
│   ├── 02_ranking_estados_uf.html       # 🗺️ Desempenho e saldo por UF
│   ├── 03_pauta_exportadora_importadora.html # 📦 Top capítulos NCM
│   ├── 04_valor_agregado_setorial.html  # ⚙️ Valor agregado (US$/kg)
│   ├── 05_sazonalidade_macroregioes.html # 🌾 Sazonalidade regional
│   └── 06_qualidade_governanca_reconciliacao.html # 🛡️ Reconciliação & Data Quality
├── src/
│   └── comex_brasil/
│       ├── __init__.py
│       ├── transforms.py                # ⚙️ Regras puras testáveis (validação, DQ, MERGE, formatação BR)
│       └── report_builder.py            # 🎨 Gerador reprodutível dos relatórios HTML
├── tests/
│   ├── test_transforms.py               # ✅ Testes unitários de validação, reconciliação, MERGE, DQ e BR
│   └── test_bundle_and_security.py      # 🔒 Testes do databricks.yml, .gitignore, relatórios e anti-secrets
├── databricks.yml                       # 🚀 Databricks Asset Bundle (Job versionado com 6 tasks)
├── pyproject.toml                       # ⚙️ Configuração de Pytest, Ruff e Bandit
├── requirements-dev.txt                 # 📦 Dependências de desenvolvimento e qualidade
├── SECURITY.md                          # 🔐 Política de segurança (Zero Secrets & menor privilégio)
├── .gitignore                           # 🙈 Bloqueia local/, .env, .databrickscfg, chaves e caches
└── README.md                            # 📖 Esta documentação
```

> 🔒 **Pasta `local/`:** arquivos internos de rascunho (`esboço.txt` e `spec_projeto_pleno1.md`) ficam isolados em `local/`, bloqueada no `.gitignore` e verificada automaticamente no CI para nunca subir ao GitHub.

---

## 🚀 Como Clonar, Validar e Executar o Projeto (Passo a Passo)

### 1️⃣ Pré-requisitos
- **Git** e **Python 3.10+**
- Conta gratuita no **Databricks Free Edition** (`https://login.databricks.com`)
- **Databricks CLI >= 0.218** (com suporte a Asset Bundles)

### 2️⃣ Clonar o Repositório
```powershell
git clone https://github.com/gilcarvalhosi/projeto_pleno1.git
cd projeto_pleno1
```

### 3️⃣ Instalar o Databricks CLI e Autenticar (Sem Expor Host ou Token)
```powershell
# Windows (PowerShell)
winget install Databricks.DatabricksCLI

# Conferir versão e comando bundle
databricks -v
databricks bundle --help

# Autenticar via OAuth no navegador (salva apenas no ~/.databrickscfg local)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile comex
databricks current-user me -p comex
```

> 🔐 **Segurança:** o endereço do seu workspace fica **apenas** no perfil local `~/.databrickscfg` (ignorado pelo `.gitignore`), nunca no `databricks.yml`.

### 4️⃣ Validar, Implantar e Rodar o Pipeline pelo Bundle (`databricks.yml`)
```powershell
# 1. Validar sintaxe YAML e caminhos relativos dos notebooks
databricks bundle validate -p comex

# 2. Publicar notebooks e criar/atualizar o Job [dev <usuario>] pipeline_comex_brasil
databricks bundle deploy -p comex

# 3. Executar a carga completa de 2025 (Landing -> Bronze -> Silver -> Gold)
databricks bundle run pipeline_comex_brasil -p comex

# 4. Rodar novamente sem chamar a API (prova de idempotência: 0 linhas novas na Bronze e 0 no MERGE Silver)
databricks bundle run pipeline_comex_brasil -p comex --params ano=2025,extrair=nao
```

> 💡 **Catálogo restrito no Free Edition?** Caso sua conta não permita `CREATE CATALOG`, passe `--params catalogo=workspace,ano=2025,extrair=sim` sem precisar editar nenhum arquivo!

### 5️⃣ Executar Testes Unitários, Lint e Auditoria de Segurança Localmente
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

# Testes unitários, validação do databricks.yml e scanner anti-secrets
pytest

# Lint + verificações de segurança Python
ruff check src tests notebooks

# Análise estática de cibersegurança (SAST)
bandit -r src notebooks
```

---

## 🔒 Cibersegurança & Boas Práticas de Engenharia

- ✅ **Zero Secrets:** API sem autenticação; nenhum token, senha ou URL de workspace no código ou histórico Git.
- ✅ **SQL Seguro:** validação estrita por regex em identificadores de catálogo + consultas parametrizadas (`spark.sql(..., args={...})`) sem interpolação insegura.
- ✅ **Relatórios 100% Offline:** sem carregamento de scripts de CDNs externos (mitigação de ataques de supply-chain) e escape HTML sistemático contra XSS.
- ✅ **CI/CD Hardened:** GitHub Actions com `permissions: contents: read`, `ruff`, `bandit`, `pytest` e guarda contra versionamento acidental de `local/`.
- ✅ Consulte [SECURITY.md](SECURITY.md) para detalhes completos da política de segurança.

---

## 📜 Licença e Créditos

- **Autor:** Gilberto Carvalho — *Projeto1 - Trilha Pleno - Aceleração EmpregaDados*
- **Dados Públicos:** Ministério do Desenvolvimento, Indústria, Comércio e Serviços (MDIC) — API Pública ComexStat (`https://api-comexstat.mdic.gov.br/`), domínio público.
