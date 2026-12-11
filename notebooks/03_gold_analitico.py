# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Camada Silver → Gold (`03_gold_analitico`)
# MAGIC
# MAGIC A camada **Gold** entrega **6 tabelas analíticas em SQL puro** (`CREATE OR REPLACE TABLE ... COMMENT ...`),
# MAGIC cada uma respondendo uma pergunta executiva sobre a Balança Comercial do Brasil, além de uma
# MAGIC **conferência final de reconciliação** provando que a soma de todas as tabelas Gold bate
# MAGIC **100% exatamente** com a Silver (`comex_brasil.silver.operacoes_comex`).
# MAGIC
# MAGIC ### Tabelas Gold Criadas
# MAGIC | # | Tabela Gold | Pergunta de Negócio Respondida |
# MAGIC |---|---|---|
# MAGIC | 1 | `gold.balanca_comercial_mensal` | Como evoluíram mês a mês as exportações, importações, o saldo (superávit/déficit) e a corrente de comércio? |
# MAGIC | 2 | `gold.desempenho_por_uf` | Quais estados brasileiros geram os maiores superávits e déficits comerciais? |
# MAGIC | 3 | `gold.pauta_por_capitulo_ncm` | Quais cadeias produtivas (capítulos NCM) dominam as exportações e importações brasileiras? |
# MAGIC | 4 | `gold.valor_agregado_setorial` | Qual é a densidade de valor (`US$/kg`) entre commodities e manufaturados de alta tecnologia? |
# MAGIC | 5 | `gold.balanca_por_regiao_mes` | Como se comporta a sazonalidade comercial de cada Macrorregião do Brasil ao longo do ano? |
# MAGIC | 6 | `gold.resumo_qualidade_e_escopo` | Qual é a incidência das flags de Data Quality (`peso_zerado`, `fob_zerado`, `uf_nao_declarada`) por fluxo e mês? |

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "comex_brasil", "Catálogo Unity Catalog")
CATALOGO = dbutils.widgets.get("catalogo").strip()

if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", CATALOGO):
    raise ValueError(f"Catálogo inválido: {CATALOGO!r}")

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
print(f"Construindo camada Gold no catálogo: {CATALOGO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · `gold.balanca_comercial_mensal` — Evolução Mensal da Balança Comercial

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.balanca_comercial_mensal
    COMMENT 'Evolução mensal da Balança Comercial do Brasil (Exportação, Importação, Saldo, Corrente de Comércio e Índice de Cobertura). Fonte: ComexStat/MDIC.'
    AS
    SELECT
      ano,
      mes,
      referencia_mes,
      COUNT(*) AS total_registros,
      SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export') AS exportacao_fob_usd,
      SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import') AS importacao_fob_usd,
      COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0)
        - COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0) AS saldo_comercial_usd,
      SUM(valor_fob_usd) AS corrente_comercio_usd,
      SUM(peso_kg) FILTER (WHERE fluxo = 'export') AS exportacao_peso_kg,
      SUM(peso_kg) FILTER (WHERE fluxo = 'import') AS importacao_peso_kg,
      ROUND(
        100.0 * COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0)
        / NULLIF(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0),
        2
      ) AS indice_cobertura_pct
    FROM silver.operacoes_comex
    GROUP BY ano, mes, referencia_mes
    ORDER BY ano, mes
    """
)
display(spark.table("gold.balanca_comercial_mensal"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · `gold.desempenho_por_uf` — Ranking Estadual e Saldo Comercial por UF

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.desempenho_por_uf
    COMMENT 'Desempenho anual por Unidade Federativa (incluindo Não Declarada para reconciliação 100% com o MDIC): exportação, importação, saldo e participação percentual.'
    AS
    WITH base AS (
      SELECT
        ano,
        uf_sigla,
        uf_nome,
        regiao,
        uf_declarada,
        COUNT(*) AS total_registros,
        COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_fob_usd,
        COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0) AS importacao_fob_usd,
        COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_peso_kg,
        COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'import'), 0) AS importacao_peso_kg
      FROM silver.operacoes_comex
      GROUP BY ano, uf_sigla, uf_nome, regiao, uf_declarada
    )
    SELECT
      *,
      (exportacao_fob_usd - importacao_fob_usd) AS saldo_comercial_usd,
      (exportacao_fob_usd + importacao_fob_usd) AS corrente_comercio_usd,
      ROUND(100.0 * exportacao_fob_usd / NULLIF(SUM(exportacao_fob_usd) OVER (PARTITION BY ano), 0), 2) AS pct_exportacao_brasil,
      ROUND(100.0 * importacao_fob_usd / NULLIF(SUM(importacao_fob_usd) OVER (PARTITION BY ano), 0), 2) AS pct_importacao_brasil
    FROM base
    ORDER BY ano, exportacao_fob_usd DESC
    """
)
display(spark.table("gold.desempenho_por_uf").limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `gold.pauta_por_capitulo_ncm` — Pauta Exportadora e Importadora por Capítulo NCM

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.pauta_por_capitulo_ncm
    COMMENT 'Pauta comercial consolidada por Capítulo NCM/SH: exportação, importação, saldo setorial e participação na pauta nacional.'
    AS
    WITH base AS (
      SELECT
        ano,
        codigo_capitulo,
        MAX(descricao_capitulo) AS descricao_capitulo,
        COUNT(*) AS total_registros,
        COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_fob_usd,
        COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0) AS importacao_fob_usd,
        COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_peso_kg,
        COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'import'), 0) AS importacao_peso_kg
      FROM silver.operacoes_comex
      GROUP BY ano, codigo_capitulo
    )
    SELECT
      *,
      (exportacao_fob_usd - importacao_fob_usd) AS saldo_setorial_usd,
      (exportacao_fob_usd + importacao_fob_usd) AS corrente_setorial_usd,
      ROUND(100.0 * exportacao_fob_usd / NULLIF(SUM(exportacao_fob_usd) OVER (PARTITION BY ano), 0), 2) AS pct_exportacao_brasil,
      ROUND(100.0 * importacao_fob_usd / NULLIF(SUM(importacao_fob_usd) OVER (PARTITION BY ano), 0), 2) AS pct_importacao_brasil
    FROM base
    ORDER BY ano, corrente_setorial_usd DESC
    """
)
display(spark.table("gold.pauta_por_capitulo_ncm").limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · `gold.valor_agregado_setorial` — Densidade de Valor (`US$/kg`) por Fluxo e Capítulo NCM

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.valor_agregado_setorial
    COMMENT 'Preço médio ponderado por quilograma (US$/kg) por fluxo e capítulo NCM, evidenciando o contraste entre commodities de grande volume e manufaturados de alto valor agregado.'
    AS
    SELECT
      ano,
      fluxo,
      codigo_capitulo,
      MAX(descricao_capitulo) AS descricao_capitulo,
      COUNT(*) AS total_registros,
      SUM(valor_fob_usd) AS valor_fob_usd,
      SUM(peso_kg) AS peso_kg,
      ROUND(SUM(valor_fob_usd) / NULLIF(CAST(SUM(peso_kg) AS DOUBLE), 0.0), 4) AS preco_medio_usd_por_kg,
      CASE
        WHEN SUM(peso_kg) = 0 THEN 'Sem Peso Registrado'
        WHEN SUM(valor_fob_usd) / CAST(SUM(peso_kg) AS DOUBLE) >= 20.0 THEN 'Alto Valor Agregado (>= US$ 20/kg)'
        WHEN SUM(valor_fob_usd) / CAST(SUM(peso_kg) AS DOUBLE) >= 2.0 THEN 'Valor Intermediário (US$ 2 a 20/kg)'
        ELSE 'Commodity / Volume Intensivo (< US$ 2/kg)'
      END AS faixa_valor_agregado
    FROM silver.operacoes_comex
    GROUP BY ano, fluxo, codigo_capitulo
    ORDER BY ano, fluxo, valor_fob_usd DESC
    """
)
display(spark.table("gold.valor_agregado_setorial").limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · `gold.balanca_por_regiao_mes` — Sazonalidade Mensal por Macrorregião

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.balanca_por_regiao_mes
    COMMENT 'Série mensal por Macrorregião brasileira para análise de sazonalidade de safra, exportação mineral e demanda industrial.'
    AS
    SELECT
      ano,
      mes,
      referencia_mes,
      regiao,
      COUNT(*) AS total_registros,
      COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_fob_usd,
      COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0) AS importacao_fob_usd,
      COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'export'), 0)
        - COALESCE(SUM(valor_fob_usd) FILTER (WHERE fluxo = 'import'), 0) AS saldo_comercial_usd,
      COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'export'), 0) AS exportacao_peso_kg,
      COALESCE(SUM(peso_kg) FILTER (WHERE fluxo = 'import'), 0) AS importacao_peso_kg
    FROM silver.operacoes_comex
    GROUP BY ano, mes, referencia_mes, regiao
    ORDER BY ano, mes, regiao
    """
)
display(spark.table("gold.balanca_por_regiao_mes").limit(18))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · `gold.resumo_qualidade_e_escopo` — Governança e Indicadores de Data Quality

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE gold.resumo_qualidade_e_escopo
    COMMENT 'Painel mensal de governança e transparência de escopo: contagem de registros, peso zerado, FOB zerado e UF Não Declarada por fluxo.'
    AS
    SELECT
      ano,
      mes,
      fluxo,
      COUNT(*) AS total_registros,
      SUM(valor_fob_usd) AS valor_fob_usd,
      SUM(peso_kg) AS peso_kg,
      COUNT_IF(dq_peso_zerado) AS qtd_peso_zerado_com_fob,
      COUNT_IF(dq_fob_zerado) AS qtd_fob_zerado,
      COUNT_IF(NOT uf_declarada) AS qtd_uf_nao_declarada,
      MAX(atualizado_em) AS ultima_revisao_mdic
    FROM silver.operacoes_comex
    GROUP BY ano, mes, fluxo
    ORDER BY ano, mes, fluxo
    """
)
display(spark.table("gold.resumo_qualidade_e_escopo"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferência Final SQL: Reconciliação Exata Silver vs Todas as 6 Tabelas Gold
# MAGIC
# MAGIC Toda tabela Gold precisa somar **exatamente o mesmo total de registros, FOB e peso** da camada Silver.

# COMMAND ----------

df_reconciliacao_gold = spark.sql(
    """
    WITH silver_ref AS (
      SELECT
        COUNT(*) AS registros,
        SUM(valor_fob_usd) AS fob_usd,
        SUM(peso_kg) AS peso_kg
      FROM silver.operacoes_comex
    ),
    golds AS (
      SELECT 'balanca_comercial_mensal' AS tabela_gold,
             SUM(total_registros) AS registros,
             SUM(corrente_comercio_usd) AS fob_usd,
             SUM(COALESCE(exportacao_peso_kg, 0) + COALESCE(importacao_peso_kg, 0)) AS peso_kg
      FROM gold.balanca_comercial_mensal
      UNION ALL
      SELECT 'desempenho_por_uf',
             SUM(total_registros),
             SUM(corrente_comercio_usd),
             SUM(exportacao_peso_kg + importacao_peso_kg)
      FROM gold.desempenho_por_uf
      UNION ALL
      SELECT 'pauta_por_capitulo_ncm',
             SUM(total_registros),
             SUM(corrente_setorial_usd),
             SUM(exportacao_peso_kg + importacao_peso_kg)
      FROM gold.pauta_por_capitulo_ncm
      UNION ALL
      SELECT 'valor_agregado_setorial',
             SUM(total_registros),
             SUM(valor_fob_usd),
             SUM(peso_kg)
      FROM gold.valor_agregado_setorial
      UNION ALL
      SELECT 'balanca_por_regiao_mes',
             SUM(total_registros),
             SUM(exportacao_fob_usd + importacao_fob_usd),
             SUM(exportacao_peso_kg + importacao_peso_kg)
      FROM gold.balanca_por_regiao_mes
      UNION ALL
      SELECT 'resumo_qualidade_e_escopo',
             SUM(total_registros),
             SUM(valor_fob_usd),
             SUM(peso_kg)
      FROM gold.resumo_qualidade_e_escopo
    )
    SELECT
      g.tabela_gold,
      s.registros AS silver_registros,
      g.registros AS gold_registros,
      s.fob_usd AS silver_fob_usd,
      g.fob_usd AS gold_fob_usd,
      s.peso_kg AS silver_peso_kg,
      g.peso_kg AS gold_peso_kg,
      (s.registros = g.registros AND s.fob_usd = g.fob_usd AND s.peso_kg = g.peso_kg) AS bate
    FROM golds g
    CROSS JOIN silver_ref s
    ORDER BY g.tabela_gold
    """
)

display(df_reconciliacao_gold)

falhas_gold = df_reconciliacao_gold.filter("bate IS NULL OR bate = false").count()
if falhas_gold > 0:
    raise AssertionError(f"Reconciliação Silver -> Gold falhou em {falhas_gold} tabela(s)!")
print("Reconciliação Silver -> Gold: 100% APROVADA em todas as 6 tabelas Gold!")
