# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do Catálogo no Unity Catalog (`comex_brasil`)
# MAGIC
# MAGIC **Objetivo:** Preparar de forma **100% idempotente** toda a fundação de governança do projeto
# MAGIC **Comex Brasil Lakehouse** no Unity Catalog (Databricks Free Edition / Serverless):
# MAGIC
# MAGIC 1. **Catálogo:** `comex_brasil` (parametrizável via widget `catalogo`, com suporte a `workspace` caso o ambiente restrinja criação de catálogo).
# MAGIC 2. **Schemas da Arquitetura Medalhão:**
# MAGIC    - `bronze`: espelho fiel das respostas JSON da API ComexStat + tabela de controle de reconciliação.
# MAGIC    - `silver`: dados tipados, enriquecidos (UF/Macrorregião), deduplicados, particionados (`ano`, `mes`) e auditados por Data Quality.
# MAGIC    - `gold`: tabelas analíticas prontas para consumo executivo e BI.
# MAGIC 3. **Volumes Governados (Unity Catalog Volumes):**
# MAGIC    - `bronze.landing`: armazena os arquivos JSON originais **byte a byte** em pastas Hive (`ano=AAAA/mes=MM/dados.json`).
# MAGIC    - `bronze.checkpoints`: guarda o estado de leitura e schema do Auto Loader (um diretório isolado por fluxo).
# MAGIC
# MAGIC > Todos os comandos usam `IF NOT EXISTS`. Executar este notebook 1 ou 10 vezes produz exatamente o mesmo resultado.

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "comex_brasil", "Catálogo Unity Catalog")
CATALOGO = dbutils.widgets.get("catalogo").strip()

if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", CATALOGO):
    raise ValueError(f"Nome de catálogo inválido: {CATALOGO!r}")

print(f"Catálogo selecionado: {CATALOGO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 1 · Criar o Catálogo (com fallback seguro se já existir)

# COMMAND ----------

if CATALOGO != "workspace":
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO} COMMENT 'Lakehouse de Inteligência do Comércio Exterior Brasileiro (ComexStat/MDIC)'")
        print(f"Catálogo '{CATALOGO}' garantido com sucesso.")
    except Exception as exc:
        raise RuntimeError(
            f"Não foi possível criar o catálogo '{CATALOGO}'. "
            "Se sua conta Databricks Free Edition restringir criação de catálogos, "
            "altere o parâmetro 'catalogo' para 'workspace' e execute novamente."
        ) from exc
else:
    print("Utilizando o catálogo padrão 'workspace'.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 2 · Criar os Schemas (`bronze`, `silver`, `gold`) e Volumes (`landing`, `checkpoints`)

# COMMAND ----------

ddl_statements = [
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze COMMENT 'Camada Bronze: espelho bruto JSON da API ComexStat/MDIC com colunas de auditoria'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver COMMENT 'Camada Silver: dados tipados, deduplicados, particionados (ano, mes) e validados por Data Quality'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold COMMENT 'Camada Gold: visões agregadas prontas para responder perguntas de negócio'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Arquivos JSON originais da API ComexStat gravados byte a byte em partições ano=AAAA/mes=MM'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints e schemas inferidos do Auto Loader, isolados por fluxo'",
]

for stmt in ddl_statements:
    spark.sql(stmt)
    print(f"OK -> {stmt.split('COMMENT')[0].strip()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 3 · Conferência da Estrutura Criada no Unity Catalog

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze"))

print(f"Landing Volume:     /Volumes/{CATALOGO}/bronze/landing")
print(f"Checkpoints Volume: /Volumes/{CATALOGO}/bronze/checkpoints")
