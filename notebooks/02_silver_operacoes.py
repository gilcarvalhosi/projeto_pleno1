# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Camada Bronze → Silver (`02_silver_operacoes`)
# MAGIC
# MAGIC A camada **Silver** transforma os payloads brutos da Bronze em uma tabela única, tipada,
# MAGIC governada, deduplicada, particionada em estrutura Hive (`ano=AAAA/mes=MM`) e auditada por
# MAGIC regras explícitas de **Data Quality**: `comex_brasil.silver.operacoes_comex`.
# MAGIC
# MAGIC ### As 5 Promessas da Silver
# MAGIC 1. **Contrato Explícito:** `CREATE TABLE IF NOT EXISTS` com tipos definidos, `COMMENT` em todas as colunas, `PRIMARY KEY` e `PARTITIONED BY (ano, mes)`.
# MAGIC 2. **Grão Definido:** `1 linha = 1 operação agregada por (fluxo, ano, mes, uf_nome, codigo_capitulo)`.
# MAGIC 3. **Decisão de Escopo Escrita:** mantemos registros oficiais com `uf = 'Não Declarada'`, `peso_kg = 0` e `valor_fob_usd = 0` devidamente sinalizados por flags booleanas, preservando reconciliação 100% com a Bronze e o MDIC.
# MAGIC 4. **Data Quality Baseado nos Dados Reais:** 7 regras (4 bloqueantes + 3 informativas com flags), registradas em `silver.dq_audit`.
# MAGIC 5. **Idempotência e Controle de Versão (`MERGE`):** atualiza apenas quando `s.atualizado_em > t.atualizado_em`. O **2º MERGE executa 0 linhas afetadas**, e o passado nunca sobrescreve o presente.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 · Parâmetros e Validação

# COMMAND ----------

import re

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "comex_brasil", "Catálogo Unity Catalog")
dbutils.widgets.dropdown("fluxo", "export", ["export", "import"], "Fluxo a processar")
dbutils.widgets.dropdown("simular_revisao", "nao", ["nao", "sim"], "Executar demo de revisão + RESTORE?")

CATALOGO = dbutils.widgets.get("catalogo").strip()
FLUXO = dbutils.widgets.get("fluxo").strip().lower()
SIMULAR_REVISAO = dbutils.widgets.get("simular_revisao").strip().lower() == "sim"

if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", CATALOGO):
    raise ValueError(f"Catálogo inválido: {CATALOGO!r}")
if FLUXO not in ("export", "import"):
    raise ValueError(f"Fluxo inválido: {FLUXO!r}")

TABELA_BRONZE = f"{CATALOGO}.bronze.{FLUXO}_raw"
TABELA_SILVER = f"{CATALOGO}.silver.operacoes_comex"
TABELA_DQ = f"{CATALOGO}.silver.dq_audit"

print(f"Processando Silver | origem={TABELA_BRONZE} -> destino={TABELA_SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Contrato Explícito da Tabela Silver e Tabela de Auditoria DQ

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS silver.operacoes_comex (
      fluxo              STRING         NOT NULL COMMENT 'Fluxo comercial na API ComexStat: export ou import',
      ano                INT            NOT NULL COMMENT 'Ano de competência da operação (chave de partição Hive ano=AAAA)',
      mes                INT            NOT NULL COMMENT 'Mês de competência de 1 a 12 (chave de partição Hive mes=MM)',
      referencia_mes     DATE           NOT NULL COMMENT 'Primeiro dia do mês de competência (AAAA-MM-01)',
      uf_nome            STRING         NOT NULL COMMENT 'Nome oficial da Unidade Federativa ou Não Declarada (MDIC)',
      uf_sigla           STRING         NOT NULL COMMENT 'Sigla de 2 letras da UF (SP, RJ, MG, ..., ou ND para Não Declarada)',
      regiao             STRING         NOT NULL COMMENT 'Macrorregião brasileira (Sudeste, Sul, Norte, Nordeste, Centro-Oeste, Não Declarada)',
      uf_declarada       BOOLEAN        NOT NULL COMMENT 'Indica se a operação possui UF brasileira declarada (false para provisão de bordo/regimes especiais)',
      codigo_capitulo    STRING         NOT NULL COMMENT 'Código de 2 dígitos do Capítulo NCM/SH (01 a 99)',
      descricao_capitulo STRING         NOT NULL COMMENT 'Descrição oficial do Capítulo NCM/SH em português',
      valor_fob_usd      BIGINT         NOT NULL COMMENT 'Valor Free On Board (FOB) em dólares norte-americanos inteiros (padrão MDIC/OMC)',
      peso_kg            BIGINT         NOT NULL COMMENT 'Peso líquido total movimentado em quilogramas',
      valor_por_kg_usd   DOUBLE                  COMMENT 'Densidade de valor (US$/kg); NULL quando peso_kg = 0 para evitar divisão por zero',
      dq_peso_zerado     BOOLEAN        NOT NULL COMMENT 'Flag DQ05: true quando peso_kg = 0 e valor_fob_usd > 0 (ex.: energia elétrica ou itens < 1 kg)',
      dq_fob_zerado      BOOLEAN        NOT NULL COMMENT 'Flag DQ06: true quando valor_fob_usd = 0 (amostras/doações oficiais sem valor comercial)',
      atualizado_em      TIMESTAMP      NOT NULL COMMENT 'Data/hora oficial da última revisão da base ComexStat/MDIC (critério de versão do MERGE)',
      _ingested_at       TIMESTAMP      NOT NULL COMMENT 'Timestamp UTC em que o arquivo bruto entrou na camada Bronze',
      _source_file       STRING         NOT NULL COMMENT 'Caminho completo do arquivo JSON original na Landing Volume',
      CONSTRAINT pk_operacoes_comex PRIMARY KEY (fluxo, ano, mes, uf_nome, codigo_capitulo)
    )
    USING DELTA
    PARTITIONED BY (ano, mes)
    TBLPROPERTIES (
      'delta.enableChangeDataFeed' = 'true'
    )
    COMMENT 'Operações mensais oficiais de Comércio Exterior do Brasil (ComexStat/MDIC) por UF e Capítulo NCM, particionadas em ano/mes'
    """
)

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS silver.dq_audit (
      executado_em TIMESTAMP COMMENT 'Momento UTC da verificação de Data Quality',
      fluxo        STRING    COMMENT 'Fluxo avaliado (export ou import)',
      regra        STRING    COMMENT 'Código da regra de Data Quality (DQ01..DQ07)',
      severidade   STRING    COMMENT 'BLOQUEANTE (falha Job) ou INFORMATIVA (marca flag na Silver)',
      violacoes    BIGINT    COMMENT 'Quantidade exata de linhas que violaram a regra',
      acao         STRING    COMMENT 'Decisão documentada aplicada às linhas violadoras',
      aprovado     BOOLEAN   COMMENT 'Indica se a regra passou dentro da política definida'
    )
    USING DELTA
    COMMENT 'Histórico de auditoria das regras de Data Quality da camada Silver'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Explodir Array da Bronze, Tipar Colunas e Enriquecer UF/Região

# COMMAND ----------

UF_MAP = {
    "Acre": ("AC", "Norte"),
    "Alagoas": ("AL", "Nordeste"),
    "Amapá": ("AP", "Norte"),
    "Amazonas": ("AM", "Norte"),
    "Bahia": ("BA", "Nordeste"),
    "Ceará": ("CE", "Nordeste"),
    "Distrito Federal": ("DF", "Centro-Oeste"),
    "Espírito Santo": ("ES", "Sudeste"),
    "Goiás": ("GO", "Centro-Oeste"),
    "Maranhão": ("MA", "Nordeste"),
    "Mato Grosso": ("MT", "Centro-Oeste"),
    "Mato Grosso do Sul": ("MS", "Centro-Oeste"),
    "Minas Gerais": ("MG", "Sudeste"),
    "Pará": ("PA", "Norte"),
    "Paraíba": ("PB", "Nordeste"),
    "Paraná": ("PR", "Sul"),
    "Pernambuco": ("PE", "Nordeste"),
    "Piauí": ("PI", "Nordeste"),
    "Rio de Janeiro": ("RJ", "Sudeste"),
    "Rio Grande do Norte": ("RN", "Nordeste"),
    "Rio Grande do Sul": ("RS", "Sul"),
    "Rondônia": ("RO", "Norte"),
    "Roraima": ("RR", "Norte"),
    "Santa Catarina": ("SC", "Sul"),
    "São Paulo": ("SP", "Sudeste"),
    "Sergipe": ("SE", "Nordeste"),
    "Tocantins": ("TO", "Norte"),
    "Não Declarada": ("ND", "Não Declarada"),
}

sigla_expr = F.create_map([F.lit(x) for k, (s, _) in UF_MAP.items() for x in (k, s)])
regiao_expr = F.create_map([F.lit(x) for k, (_, r) in UF_MAP.items() for x in (k, r)])

df_bronze = spark.table(TABELA_BRONZE)
qtd_arquivos_bronze = df_bronze.count()

df_explodido = df_bronze.select(
    F.lit(FLUXO).alias("fluxo"),
    F.explode("data.list").alias("item"),
    F.col("_api_updated_date"),
    F.col("_ingested_at"),
    F.col("_source_file"),
)

df_tipado = (
    df_explodido.select(
        F.col("fluxo"),
        F.col("item.year").cast("INT").alias("ano"),
        F.col("item.monthNumber").cast("INT").alias("mes"),
        F.make_date(F.col("item.year").cast("INT"), F.col("item.monthNumber").cast("INT"), F.lit(1)).alias("referencia_mes"),
        F.trim(F.col("item.state")).alias("uf_nome"),
        F.coalesce(sigla_expr[F.trim(F.col("item.state"))], F.lit("ND")).alias("uf_sigla"),
        F.coalesce(regiao_expr[F.trim(F.col("item.state"))], F.lit("Não Declarada")).alias("regiao"),
        (F.trim(F.col("item.state")) != F.lit("Não Declarada")).alias("uf_declarada"),
        F.lpad(F.trim(F.col("item.chapterCode")), 2, "0").alias("codigo_capitulo"),
        F.trim(F.col("item.chapter")).alias("descricao_capitulo"),
        F.col("item.metricFOB").cast("BIGINT").alias("valor_fob_usd"),
        F.col("item.metricKG").cast("BIGINT").alias("peso_kg"),
        F.when(
            F.col("item.metricKG").cast("BIGINT") > 0,
            F.round(F.col("item.metricFOB").cast("DOUBLE") / F.col("item.metricKG").cast("DOUBLE"), 4),
        )
        .otherwise(F.lit(None).cast("DOUBLE"))
        .alias("valor_por_kg_usd"),
        (
            (F.col("item.metricKG").cast("BIGINT") == 0)
            & (F.col("item.metricFOB").cast("BIGINT") > 0)
        ).alias("dq_peso_zerado"),
        (F.col("item.metricFOB").cast("BIGINT") == 0).alias("dq_fob_zerado"),
        F.col("_api_updated_date").cast("TIMESTAMP").alias("atualizado_em"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
)

qtd_explodida = df_tipado.count()
print(f"Bronze ({TABELA_BRONZE}): {qtd_arquivos_bronze} arquivos -> {qtd_explodida:,} registros explodidos.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Deduplicação Determinística (1 Linha por Chave Primária)
# MAGIC
# MAGIC O `MERGE` exige unicidade na origem. Caso uma carga incremental futura traga revisões múltiplas
# MAGIC na Bronze, a janela mantém apenas a versão mais recente por `(fluxo, ano, mes, uf_nome, codigo_capitulo)`.

# COMMAND ----------

janela_mais_nova = Window.partitionBy("fluxo", "ano", "mes", "uf_nome", "codigo_capitulo").orderBy(
    F.col("atualizado_em").desc(),
    F.col("_ingested_at").desc(),
)

colunas_contrato = [field.name for field in spark.table(TABELA_SILVER).schema.fields]

df_origem = (
    df_tipado.withColumn("_ordem", F.row_number().over(janela_mais_nova))
    .filter(F.col("_ordem") == 1)
    .drop("_ordem")
    .select(*colunas_contrato)
)

qtd_dedup = df_origem.count()
print(f"Antes da deduplicação: {qtd_explodida:,} | Depois da deduplicação: {qtd_dedup:,} (removidas: {qtd_explodida - qtd_dedup:,})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 · Data Quality na Silver (Regras Baseadas nos Dados Reais + Decisões Escritas)
# MAGIC
# MAGIC Avaliamos **7 regras** (4 bloqueantes + 3 informativas com flags explícitas) e gravamos o
# MAGIC resultado em `silver.dq_audit`:
# MAGIC - **DQ01–DQ04 (Bloqueantes):** chave nula, chave duplicada, valores negativos, competência inválida/futura → **falham o Job**.
# MAGIC - **DQ05 (`dq_peso_zerado`):** `peso_kg = 0` e `valor_fob_usd > 0` → **mantido com flag** (energia elétrica, itens < 1 kg e serviços aduaneiros).
# MAGIC - **DQ06 (`dq_fob_zerado`):** `valor_fob_usd = 0` → **mantido com flag** (amostras/doações oficiais sem valor comercial).
# MAGIC - **DQ07 (`uf_declarada = false`):** `uf_nome = 'Não Declarada'` → **mantido com flag** (provisão de bordo / regimes especiais oficiais do MDIC).

# COMMAND ----------

dq_metrics = df_origem.agg(
    F.sum(
        F.when(
            F.col("fluxo").isNull()
            | F.col("ano").isNull()
            | F.col("mes").isNull()
            | F.col("uf_nome").isNull()
            | F.col("codigo_capitulo").isNull(),
            1,
        ).otherwise(0)
    ).alias("dq01_chave_nula"),
    (F.count("*") - F.countDistinct("fluxo", "ano", "mes", "uf_nome", "codigo_capitulo")).alias("dq02_chave_duplicada"),
    F.sum(F.when((F.col("valor_fob_usd") < 0) | (F.col("peso_kg") < 0), 1).otherwise(0)).alias("dq03_valor_negativo"),
    F.sum(
        F.when((~F.col("mes").between(1, 12)) | (F.col("referencia_mes") > F.current_date()), 1).otherwise(0)
    ).alias("dq04_competencia_invalida"),
    F.sum(F.when(F.col("dq_peso_zerado"), 1).otherwise(0)).alias("dq05_peso_zerado"),
    F.sum(F.when(F.col("dq_fob_zerado"), 1).otherwise(0)).alias("dq06_fob_zerado"),
    F.sum(F.when(~F.col("uf_declarada"), 1).otherwise(0)).alias("dq07_uf_nao_declarada"),
).first()

regras_dq = [
    ("DQ01_CHAVE_NULA", "BLOQUEANTE", int(dq_metrics["dq01_chave_nula"]), "FALHAR_JOB", dq_metrics["dq01_chave_nula"] == 0),
    ("DQ02_CHAVE_DUPLICADA", "BLOQUEANTE", int(dq_metrics["dq02_chave_duplicada"]), "FALHAR_JOB", dq_metrics["dq02_chave_duplicada"] == 0),
    ("DQ03_VALOR_NEGATIVO", "BLOQUEANTE", int(dq_metrics["dq03_valor_negativo"]), "FALHAR_JOB", dq_metrics["dq03_valor_negativo"] == 0),
    ("DQ04_COMPETENCIA_INVALIDA", "BLOQUEANTE", int(dq_metrics["dq04_competencia_invalida"]), "FALHAR_JOB", dq_metrics["dq04_competencia_invalida"] == 0),
    ("DQ05_PESO_ZERADO_COM_FOB", "INFORMATIVA", int(dq_metrics["dq05_peso_zerado"]), "MANTER_COM_FLAG_DQ_PESO_ZERADO", True),
    ("DQ06_FOB_ZERADO", "INFORMATIVA", int(dq_metrics["dq06_fob_zerado"]), "MANTER_COM_FLAG_DQ_FOB_ZERADO", True),
    ("DQ07_UF_NAO_DECLARADA", "INFORMATIVA", int(dq_metrics["dq07_uf_nao_declarada"]), "MANTER_COM_FLAG_UF_DECLARADA_FALSE", True),
]

df_dq_audit = spark.createDataFrame(
    [(FLUXO, r, sev, viol, acao, ok) for r, sev, viol, acao, ok in regras_dq],
    schema="fluxo STRING, regra STRING, severidade STRING, violacoes BIGINT, acao STRING, aprovado BOOLEAN",
).withColumn("executado_em", F.current_timestamp()).select(
    "executado_em", "fluxo", "regra", "severidade", "violacoes", "acao", "aprovado"
)

df_dq_audit.write.mode("append").saveAsTable(TABELA_DQ)
display(df_dq_audit)

falhas_bloqueantes = [r for r, sev, viol, _, ok in regras_dq if sev == "BLOQUEANTE" and not ok]
if falhas_bloqueantes:
    raise AssertionError(f"Regras bloqueantes de Data Quality reprovadas: {falhas_bloqueantes}")

print("Data Quality (4 regras bloqueantes + 3 informativas): APROVADO!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 · MERGE Idempotente com Guarda de Versão (`atualizado_em`)

# COMMAND ----------


def executar_merge(df_source, fluxo_nome: str):
    """Executa MERGE por chave primária atualizando apenas revisões mais recentes."""
    df_source.createOrReplaceTempView("vw_silver_origem")
    return spark.sql(
        """
        MERGE INTO silver.operacoes_comex AS t
        USING vw_silver_origem AS s
        ON t.fluxo = :fluxo
           AND t.fluxo = s.fluxo
           AND t.ano = s.ano
           AND t.mes = s.mes
           AND t.uf_nome = s.uf_nome
           AND t.codigo_capitulo = s.codigo_capitulo
        WHEN MATCHED AND s.atualizado_em > t.atualizado_em
          THEN UPDATE SET *
        WHEN NOT MATCHED
          THEN INSERT *
        """,
        args={"fluxo": fluxo_nome},
    )


print("=== 1º MERGE (carga/atualização) ===")
res_merge_1 = executar_merge(df_origem, FLUXO)
display(res_merge_1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 6 · Prova de Idempotência: 2º MERGE Deve Mexer em `0` Linhas

# COMMAND ----------

print("=== 2º MERGE (verificação automática de idempotência) ===")
res_merge_2 = executar_merge(df_origem, FLUXO)
display(res_merge_2)

linhas_afetadas_2 = res_merge_2.first()["num_affected_rows"]
if linhas_afetadas_2 != 0:
    raise AssertionError(f"Falha de idempotência! 2º MERGE afetou {linhas_afetadas_2} linhas (esperado: 0).")
print("Idempotência confirmada: 2º MERGE retornou num_affected_rows = 0.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 7 · Demonstração Opcional de Revisão + Change Data Feed + RESTORE
# MAGIC
# MAGIC Ative `simular_revisao = sim` para provar ao vivo que:
# MAGIC 1. Uma revisão mais nova atualiza exatamente `1` linha e fica registrada no **Change Data Feed** (`table_changes`);
# MAGIC 2. Reprocessar a Bronze antiga não sobrescreve a revisão nova (`num_updated_rows = 0`);
# MAGIC 3. O `RESTORE TABLE TO VERSION AS OF` desfaz a simulação preservando auditoria no histórico Delta.

# COMMAND ----------

if SIMULAR_REVISAO:
    versao_antes = int(spark.sql("DESCRIBE HISTORY silver.operacoes_comex").first()["version"])
    amostra = df_origem.limit(1).withColumn("valor_fob_usd", F.col("valor_fob_usd") + F.lit(1)).withColumn(
        "atualizado_em", F.expr("atualizado_em + INTERVAL 1 DAY")
    )

    print("1) Aplicando revisão simulada (+1 US$, versão +1 dia)...")
    display(executar_merge(amostra, FLUXO))

    print("2) Lendo antes/depois via Change Data Feed (table_changes)...")
    df_cdf = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", versao_antes + 1)
        .table(TABELA_SILVER)
        .select("_change_type", "fluxo", "ano", "mes", "uf_sigla", "codigo_capitulo", "valor_fob_usd", "atualizado_em")
    )
    display(df_cdf)

    print("3) Reaplicando Bronze antiga (passado NÃO pode sobrescrever presente)...")
    res_protecao = executar_merge(df_origem, FLUXO)
    display(res_protecao)
    if res_protecao.first()["num_affected_rows"] != 0:
        raise AssertionError("Passado sobrescreveu presente!")

    print(f"4) Restaurando tabela para versão {versao_antes}...")
    spark.sql(f"RESTORE TABLE silver.operacoes_comex TO VERSION AS OF {versao_antes}")
    print("Simulação concluída e restaurada com sucesso.")
else:
    print("simular_revisao=nao -> demonstração pulada (modo padrão de produção/Job).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 8 · Conferência SQL: Bronze vs Silver (Números Exatamente Iguais)

# COMMAND ----------

spark.table(TABELA_BRONZE).createOrReplaceTempView("vw_bronze_atual")

df_conf_silver = spark.sql(
    """
    WITH b AS (
      SELECT
        :fluxo AS fluxo,
        SUM(size(data.list)) AS bronze_registros,
        SUM(aggregate(data.list, CAST(0 AS BIGINT), (acc, x) -> acc + CAST(x.metricFOB AS BIGINT))) AS bronze_fob_usd,
        SUM(aggregate(data.list, CAST(0 AS BIGINT), (acc, x) -> acc + CAST(x.metricKG AS BIGINT))) AS bronze_peso_kg
      FROM vw_bronze_atual
    ),
    s AS (
      SELECT
        fluxo,
        COUNT(*) AS silver_registros,
        COUNT(DISTINCT concat_ws('|', fluxo, CAST(ano AS STRING), CAST(mes AS STRING), uf_nome, codigo_capitulo)) AS chaves_distintas,
        SUM(valor_fob_usd) AS silver_fob_usd,
        SUM(peso_kg) AS silver_peso_kg
      FROM silver.operacoes_comex
      WHERE fluxo = :fluxo
      GROUP BY fluxo
    )
    SELECT
      b.fluxo,
      b.bronze_registros,
      s.silver_registros,
      s.chaves_distintas,
      b.bronze_fob_usd,
      s.silver_fob_usd,
      b.bronze_peso_kg,
      s.silver_peso_kg,
      (b.bronze_registros = s.silver_registros
       AND s.silver_registros = s.chaves_distintas
       AND b.bronze_fob_usd = s.silver_fob_usd
       AND b.bronze_peso_kg = s.silver_peso_kg) AS bate
    FROM b
    JOIN s ON b.fluxo = s.fluxo
    """,
    args={"fluxo": FLUXO},
)

display(df_conf_silver)

linha_conf = df_conf_silver.first()
if not linha_conf or not linha_conf["bate"]:
    raise AssertionError("Falha na conferência Bronze -> Silver! Verifique os números acima.")

print(f"Conferência Bronze -> Silver ({FLUXO}): 100% APROVADA ({linha_conf['silver_registros']:,} linhas).")
