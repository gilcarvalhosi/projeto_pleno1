# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Camada Landing → Bronze (`bronze_ingestao`)
# MAGIC
# MAGIC **Notebook único e 100% parametrizável** para ingestão da API pública **ComexStat (MDIC)**
# MAGIC (sem autenticação) nas camadas **Landing** e **Bronze**.
# MAGIC
# MAGIC ### Como funciona (passo a passo)
# MAGIC 1. **Parâmetros (`dbutils.widgets`):** `catalogo`, `fluxo` (`export` ou `import`), `ano` (`2025`) e `extrair` (`sim` ou `nao`).
# MAGIC 2. **Derivação automática de caminhos (nada escolhido na mão):**
# MAGIC    - Landing: `/Volumes/<catalogo>/bronze/landing/comexstat/<fluxo>/ano=<ano>/mes=<MM>/dados.json`
# MAGIC    - Checkpoint: `/Volumes/<catalogo>/bronze/checkpoints/comexstat/<fluxo>` *(isolado por fluxo para evitar `LOCATION_OVERLAP`)*
# MAGIC    - Tabela Bronze: `<catalogo>.bronze.<fluxo>_raw`
# MAGIC 3. **Extração resiliente com controle contra carga parcial:**
# MAGIC    - Consulta `GET /general/dates/updated` para capturar a data oficial de revisão do MDIC.
# MAGIC    - Consulta `POST /general` (`details=["chapter"]`) como controle independente de FOB e KG por mês.
# MAGIC    - Extrai cada mês (`01` a `12`) com `details=["state", "chapter"]`, retry com backoff exponencial (`429`/`5xx`) e falha imediata em `4xx`.
# MAGIC    - **Só grava na Landing (byte a byte)** se `sum(metricFOB)` e `sum(metricKG)` baterem **100% exatamente** com o controle!
# MAGIC 4. **Carga incremental com Auto Loader (`cloudFiles`):**
# MAGIC    - `multiLine=true`, `inferColumnTypes=true`, `partitionColumns="ano,mes"`, `trigger(availableNow=True)`.
# MAGIC    - Na 2ª execução sem arquivos novos, grava **0 linhas novas** (idempotência provada pelo checkpoint + `DESCRIBE HISTORY`).
# MAGIC 5. **Reconciliação SQL:** compara em tabela SQL os totais da API (`bronze.controle_api`) contra os dados gravados na Bronze (`<fluxo>_raw`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 · Parâmetros (`dbutils.widgets`) e Validação de Segurança

# COMMAND ----------

import json
import os
import re
import time
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "comex_brasil", "Catálogo Unity Catalog")
dbutils.widgets.dropdown("fluxo", "export", ["export", "import"], "Fluxo ComexStat")
dbutils.widgets.text("ano", "2025", "Ano de extração")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "Chamar API antes da carga Bronze?")

CATALOGO = dbutils.widgets.get("catalogo").strip()
FLUXO = dbutils.widgets.get("fluxo").strip().lower()
ANO = int(dbutils.widgets.get("ano").strip())
EXTRAIR = dbutils.widgets.get("extrair").strip().lower() == "sim"

if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", CATALOGO):
    raise ValueError(f"Catálogo inválido: {CATALOGO!r}")
if FLUXO not in ("export", "import"):
    raise ValueError(f"Fluxo inválido: {FLUXO!r}. Use 'export' ou 'import'.")
if not (1997 <= ANO <= datetime.now(timezone.utc).year):
    raise ValueError(f"Ano fora do intervalo oficial ComexStat: {ANO}")

# Caminhos e tabelas derivados automaticamente do parâmetro FLUXO (nunca escolhidos à mão)
API_BASE_URL = "https://api-comexstat.mdic.gov.br/general"
API_UPDATED_URL = f"{API_BASE_URL}/dates/updated"

LANDING_ROOT = f"/Volumes/{CATALOGO}/bronze/landing/comexstat/{FLUXO}"
LANDING_ANO_DIR = f"{LANDING_ROOT}/ano={ANO}"
CONTROLE_DIR = f"/Volumes/{CATALOGO}/bronze/landing/comexstat_controle/{FLUXO}/ano={ANO}"
CHECKPOINT_DIR = f"/Volumes/{CATALOGO}/bronze/checkpoints/comexstat/{FLUXO}"
SCHEMA_DIR = f"{CHECKPOINT_DIR}/_schema"

TABELA_BRONZE = f"{CATALOGO}.bronze.{FLUXO}_raw"
TABELA_CONTROLE = f"{CATALOGO}.bronze.controle_api"

print(f"catalogo={CATALOGO} | fluxo={FLUXO} | ano={ANO} | extrair={EXTRAIR}")
print(f"landing    -> {LANDING_ANO_DIR}")
print(f"checkpoint -> {CHECKPOINT_DIR}")
print(f"tabela     -> {TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Garantir Estrutura Mínima (Idempotente)

# COMMAND ----------

if CATALOGO != "workspace":
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE VOLUME IF NOT EXISTS bronze.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS bronze.checkpoints")

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS bronze.controle_api (
      fluxo            STRING    COMMENT 'Fluxo comercial: export ou import',
      ano              INT       COMMENT 'Ano de competência (AAAA)',
      mes              INT       COMMENT 'Mês de competência (1 a 12)',
      api_registros    BIGINT    COMMENT 'Quantidade exata de registros retornados pela API no mês',
      api_fob_usd      BIGINT    COMMENT 'Soma exata do valor FOB (US$) confirmada pela consulta de controle da API',
      api_peso_kg      BIGINT    COMMENT 'Soma exata do peso líquido (kg) confirmada pela consulta de controle da API',
      api_updated_date DATE      COMMENT 'Data oficial da última revisão da base no MDIC (/general/dates/updated)',
      arquivo_landing  STRING    COMMENT 'Caminho determinístico do arquivo JSON gravado na Landing',
      extraido_em      TIMESTAMP COMMENT 'Timestamp UTC da extração e conferência'
    )
    USING DELTA
    COMMENT 'Tabela de controle da extração API -> Landing para reconciliação exata em SQL'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Cliente HTTP Resiliente e Extração Conferida para a Landing

# COMMAND ----------

SESSION = requests.Session()
SESSION.headers.update(
    {
        "User-Agent": "ComexBrasil-Lakehouse/1.0 (Databricks-Portfolio)",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
)


def chamar_api(method: str, url: str, payload: dict | None = None, max_tentativas: int = 5) -> requests.Response:
    """Executa requisição HTTPS com backoff exponencial para 429/5xx e falha imediata em 4xx."""
    for tentativa in range(max_tentativas):
        try:
            resp = SESSION.request(method=method, url=url, json=payload, timeout=30)
        except requests.RequestException as exc:
            if tentativa < max_tentativas - 1:
                espera = 2**tentativa
                print(f"  [retry {tentativa + 1}] Erro de rede ({exc}); aguardando {espera}s...")
                time.sleep(espera)
                continue
            raise

        if resp.status_code == 200:
            return resp
        if resp.status_code in (429, 500, 502, 503, 504) and tentativa < max_tentativas - 1:
            espera = 2**tentativa
            print(f"  [retry {tentativa + 1}] HTTP {resp.status_code}; aguardando {espera}s...")
            time.sleep(espera)
            continue

        # Erros 4xx (exceto 429) indicam pedido inválido e falham imediatamente
        raise RuntimeError(f"Erro HTTP {resp.status_code} ao chamar {url}: {resp.text[:300]}")

    raise RuntimeError(f"Falha após {max_tentativas} tentativas em {url}")


def extrair_ano_para_landing(fluxo: str, ano: int) -> list[dict]:
    """Extrai os 12 meses, reconcilia cada mês contra o controle da API e grava byte a byte."""
    # 1. Data oficial de atualização da base MDIC
    resp_upd = chamar_api("GET", API_UPDATED_URL)
    upd_json = resp_upd.json()
    api_updated_str = upd_json["data"]["updated"]
    os.makedirs(CONTROLE_DIR, exist_ok=True)
    with open(f"{CONTROLE_DIR}/dates_updated.json", "wb") as f:
        f.write(resp_upd.content)

    # 2. Consulta independente de controle (details=["chapter"]) para validar FOB e KG
    payload_controle = {
        "flow": fluxo,
        "monthDetail": True,
        "period": {"from": f"{ano}-01", "to": f"{ano}-12"},
        "filters": [],
        "details": ["chapter"],
        "metrics": ["metricFOB", "metricKG"],
    }
    resp_ctrl = chamar_api("POST", API_BASE_URL, payload=payload_controle)
    ctrl_rows = resp_ctrl.json().get("data", {}).get("list", [])
    with open(f"{CONTROLE_DIR}/controle_capitulos.json", "wb") as f:
        f.write(resp_ctrl.content)

    controle_por_mes: dict[str, tuple[int, int]] = {}
    for row in ctrl_rows:
        ms = str(row["monthNumber"]).zfill(2)
        fob_acc, kg_acc = controle_por_mes.get(ms, (0, 0))
        controle_por_mes[ms] = (fob_acc + int(row["metricFOB"]), kg_acc + int(row["metricKG"]))

    print(f"Data oficial da base ComexStat/MDIC: {api_updated_str}")
    print(f"{'Mês':<10} {'Registros':>10} {'FOB (US$)':>18} {'KG':>18} {'Conferência':>12}")
    print("-" * 72)

    registros_controle: list[dict] = []
    falhas: list[str] = []

    for mes in range(1, 13):
        ms = f"{mes:02d}"
        try:
            payload_mes = {
                "flow": fluxo,
                "monthDetail": True,
                "period": {"from": f"{ano}-{ms}", "to": f"{ano}-{ms}"},
                "filters": [],
                "details": ["state", "chapter"],
                "metrics": ["metricFOB", "metricKG"],
            }
            resp = chamar_api("POST", API_BASE_URL, payload=payload_mes)
            body = resp.json()
            if not body.get("success"):
                raise ValueError(f"API retornou success=False no mês {ms}: {body.get('message')}")

            linhas = body.get("data", {}).get("list", [])
            if not linhas:
                raise ValueError(f"Mês {ano}-{ms} retornou 0 registros.")

            fob_mes = sum(int(r["metricFOB"]) for r in linhas)
            kg_mes = sum(int(r["metricKG"]) for r in linhas)
            fob_esp, kg_esp = controle_por_mes[ms]

            if fob_mes != fob_esp or kg_mes != kg_esp:
                raise ValueError(
                    f"Divergência detectada em {ano}-{ms}: "
                    f"FOB({fob_mes} vs {fob_esp}) / KG({kg_mes} vs {kg_esp}). Arquivo NÃO gravado!"
                )

            # Só grava na Landing após aprovação 100% na conferência (byte a byte!)
            pasta_mes = f"{LANDING_ANO_DIR}/mes={ms}"
            os.makedirs(pasta_mes, exist_ok=True)
            caminho_arquivo = f"{pasta_mes}/dados.json"
            with open(caminho_arquivo, "wb") as f:
                f.write(resp.content)

            registros_controle.append(
                {
                    "fluxo": fluxo,
                    "ano": ano,
                    "mes": mes,
                    "api_registros": len(linhas),
                    "api_fob_usd": fob_mes,
                    "api_peso_kg": kg_mes,
                    "api_updated_date": api_updated_str,
                    "arquivo_landing": caminho_arquivo,
                    "extraido_em": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                }
            )
            print(f"{ano}-{ms:<5} {len(linhas):>10,} {fob_mes:>18,} {kg_mes:>18,} {'OK (100%)':>12}")
            time.sleep(0.5)
        except Exception as exc:
            falhas.append(f"{ano}-{ms}: {exc}")
            print(f"ERRO {ano}-{ms}: {exc}")

    if falhas:
        raise RuntimeError("Falhas na extração da Landing (carga parcial bloqueada):\n" + "\n".join(falhas))

    return registros_controle


if EXTRAIR:
    controle_extraido = extrair_ano_para_landing(FLUXO, ANO)
    df_ctrl = (
        spark.createDataFrame(controle_extraido)
        .withColumn("ano", F.col("ano").cast("INT"))
        .withColumn("mes", F.col("mes").cast("INT"))
        .withColumn("api_registros", F.col("api_registros").cast("BIGINT"))
        .withColumn("api_fob_usd", F.col("api_fob_usd").cast("BIGINT"))
        .withColumn("api_peso_kg", F.col("api_peso_kg").cast("BIGINT"))
        .withColumn("api_updated_date", F.to_date("api_updated_date"))
        .withColumn("extraido_em", F.to_timestamp("extraido_em"))
    )
    df_ctrl.createOrReplaceTempView("tmp_controle_api")
    spark.sql(
        """
        MERGE INTO bronze.controle_api AS t
        USING tmp_controle_api AS s
        ON t.fluxo = s.fluxo AND t.ano = s.ano AND t.mes = s.mes
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    print(f"\nControle salvo em {TABELA_CONTROLE} ({len(controle_extraido)} meses conferidos).")
else:
    print("extrair=nao -> pulando chamada HTTP; carregando arquivos já presentes na Landing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Ingestão Incremental Landing → Bronze com Auto Loader (`cloudFiles`)
# MAGIC
# MAGIC - Lê apenas arquivos novos (memória garantida pelo `checkpointLocation` isolado por `fluxo`).
# MAGIC - Preserva o JSON original fielmente (`multiLine=true`, `inferColumnTypes=true`).
# MAGIC - Extrai automaticamente `ano` e `mes` da estrutura de pastas Hive (`ano=2025/mes=01/dados.json`).
# MAGIC - Adiciona colunas de auditoria: `_ingested_at`, `_source_file`, `_fluxo` e `_api_updated_date`.

# COMMAND ----------

# Descobre a data oficial mais recente registrada no controle da API (fallback para data atual UTC)
upd_file = f"{CONTROLE_DIR}/dates_updated.json"
if os.path.exists(upd_file):
    with open(upd_file, encoding="utf-8") as f:
        API_UPDATED_DATE = json.load(f)["data"]["updated"]
else:
    row_upd = spark.sql(
        "SELECT CAST(max(api_updated_date) AS STRING) AS dt FROM bronze.controle_api WHERE fluxo = :fluxo AND ano = :ano",
        args={"fluxo": FLUXO, "ano": ANO},
    ).first()
    API_UPDATED_DATE = row_upd["dt"] if row_upd and row_upd["dt"] else datetime.now(timezone.utc).strftime("%Y-%m-%d")

linhas_antes = spark.table(TABELA_BRONZE).count() if spark.catalog.tableExists(TABELA_BRONZE) else 0

df_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", SCHEMA_DIR)
    .option("cloudFiles.partitionColumns", "ano,mes")
    .load(LANDING_ROOT)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_fluxo", F.lit(FLUXO))
    .withColumn("_api_updated_date", F.to_date(F.lit(API_UPDATED_DATE)))
)

query = (
    df_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TABELA_BRONZE)
)
query.awaitTermination()

linhas_depois = spark.table(TABELA_BRONZE).count()
novas_linhas = linhas_depois - linhas_antes

print(f"\nTabela Bronze: {TABELA_BRONZE}")
print(f"  arquivos novos nesta execução: {novas_linhas}")
print(f"  total de arquivos na Bronze:   {linhas_depois}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 · Conferência SQL: API (`controle_api`) vs Camada Bronze (`<fluxo>_raw`)
# MAGIC
# MAGIC Toda extração precisa provar em SQL que a quantidade de registros, o valor FOB e o peso em kg
# MAGIC na Bronze são **exatamente iguais** aos números confirmados na API.

# COMMAND ----------

spark.table(TABELA_BRONZE).createOrReplaceTempView("vw_bronze_atual")

df_reconciliacao = spark.sql(
    """
    WITH bronze_mensal AS (
      SELECT
        CAST(ano AS INT) AS ano,
        CAST(mes AS INT) AS mes,
        size(data.list) AS bronze_registros,
        aggregate(data.list, CAST(0 AS BIGINT), (acc, x) -> acc + CAST(x.metricFOB AS BIGINT)) AS bronze_fob_usd,
        aggregate(data.list, CAST(0 AS BIGINT), (acc, x) -> acc + CAST(x.metricKG AS BIGINT)) AS bronze_peso_kg
      FROM vw_bronze_atual
      WHERE CAST(ano AS INT) = :ano
    ),
    api_mensal AS (
      SELECT ano, mes, api_registros, api_fob_usd, api_peso_kg
      FROM bronze.controle_api
      WHERE fluxo = :fluxo AND ano = :ano
    )
    SELECT
      COALESCE(a.ano, b.ano) AS ano,
      COALESCE(a.mes, b.mes) AS mes,
      a.api_registros,
      b.bronze_registros,
      a.api_fob_usd,
      b.bronze_fob_usd,
      a.api_peso_kg,
      b.bronze_peso_kg,
      (a.api_registros = b.bronze_registros
       AND a.api_fob_usd = b.bronze_fob_usd
       AND a.api_peso_kg = b.bronze_peso_kg) AS bate
    FROM api_mensal a
    FULL OUTER JOIN bronze_mensal b
      ON a.ano = b.ano AND a.mes = b.mes
    ORDER BY ano, mes
    """,
    args={"fluxo": FLUXO, "ano": ANO},
)

display(df_reconciliacao)

divergencias = df_reconciliacao.filter("bate IS NULL OR bate = false").count()
if divergencias > 0:
    raise AssertionError(f"Reconciliação API -> Bronze falhou em {divergencias} mês(es)!")
print(f"Reconciliação API -> Bronze ({FLUXO} / {ANO}): 100% APROVADA (0 divergências).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 · Auditoria de Idempotência (`DESCRIBE HISTORY`)
# MAGIC
# MAGIC Ao rodar novamente sem arquivos novos na Landing, nenhuma versão nova é criada e
# MAGIC `arquivos novos nesta execução` permanece igual a **0**.

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {TABELA_BRONZE}").select(
        "version", "timestamp", "operation", "operationMetrics"
    )
)
