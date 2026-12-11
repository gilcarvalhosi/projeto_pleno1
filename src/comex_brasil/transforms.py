"""Regras puras de validação, transformação, reconciliação, DQ e formatação BR.

Este módulo concentra lógica determinística e testável do pipeline Comex Brasil
Lakehouse (API ComexStat/MDIC), reutilizável em testes unitários, notebooks
Databricks e geração de relatórios executivos.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any

ALLOWED_FLOWS: tuple[str, ...] = ("export", "import")
IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
PRIMARY_KEY_COLUMNS: tuple[str, ...] = (
    "fluxo",
    "ano",
    "mes",
    "uf_nome",
    "codigo_capitulo",
)

UF_METADATA: dict[str, tuple[str, str]] = {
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


def validate_identifier(name: str, field_name: str = "catalogo") -> str:
    """Valida identificadores SQL/Unity Catalog contra injeção ou caracteres inválidos."""
    cleaned = name.strip()
    if not IDENTIFIER_RE.match(cleaned):
        raise ValueError(
            f"Identificador inválido para '{field_name}': {name!r}. "
            "Use apenas letras, números e underscore, começando por letra ou underscore."
        )
    return cleaned


def validate_flow(flow: str) -> str:
    """Valida o parâmetro de fatia da API ComexStat ('export' ou 'import')."""
    cleaned = flow.strip().lower()
    if cleaned not in ALLOWED_FLOWS:
        raise ValueError(f"Fluxo inválido: {flow!r}. Valores permitidos: {ALLOWED_FLOWS}.")
    return cleaned


def validate_year(year: int | str, max_year: int | None = None) -> int:
    """Valida o ano de extração dentro do histórico oficial do ComexStat (1997 em diante)."""
    try:
        parsed = int(str(year).strip())
    except ValueError as exc:
        raise ValueError(f"Ano inválido: {year!r}.") from exc

    upper_bound = max_year if max_year is not None else date.today().year
    if parsed < 1997 or parsed > upper_bound:
        raise ValueError(f"Ano fora do intervalo permitido (1997..{upper_bound}): {parsed}.")
    return parsed


def build_monthly_payload(flow: str, year: int, month: int) -> dict[str, Any]:
    """Monta o payload JSON para extração mensal detalhada por UF e capítulo NCM."""
    valid_flow = validate_flow(flow)
    if not 1 <= month <= 12:
        raise ValueError(f"Mês inválido: {month}. Esperado entre 1 e 12.")
    period_str = f"{year}-{month:02d}"
    return {
        "flow": valid_flow,
        "monthDetail": True,
        "period": {"from": period_str, "to": period_str},
        "filters": [],
        "details": ["state", "chapter"],
        "metrics": ["metricFOB", "metricKG"],
    }


def build_control_payload(flow: str, year: int) -> dict[str, Any]:
    """Monta payload independente de controle mensal por capítulo NCM para reconciliação."""
    valid_flow = validate_flow(flow)
    return {
        "flow": valid_flow,
        "monthDetail": True,
        "period": {"from": f"{year}-01", "to": f"{year}-12"},
        "filters": [],
        "details": ["chapter"],
        "metrics": ["metricFOB", "metricKG"],
    }


def reconcile_month_payload(
    detail_rows: list[dict[str, Any]],
    control_rows: list[dict[str, Any]],
    month: int,
) -> dict[str, int | bool]:
    """Confere se os dados detalhados batem 100% em FOB e KG com a consulta de controle.

    Evita cargas parciais silenciosas antes de persistir o arquivo na camada Landing.
    """
    if not detail_rows:
        raise ValueError(f"Mês {month:02d}: resposta detalhada vazia da API.")

    month_str = f"{month:02d}"
    expected_rows = [r for r in control_rows if str(r.get("monthNumber", "")).zfill(2) == month_str]
    if not expected_rows:
        raise ValueError(f"Mês {month:02d}: não encontrado na resposta de controle da API.")

    detail_fob = sum(int(r["metricFOB"]) for r in detail_rows)
    detail_kg = sum(int(r["metricKG"]) for r in detail_rows)
    control_fob = sum(int(r["metricFOB"]) for r in expected_rows)
    control_kg = sum(int(r["metricKG"]) for r in expected_rows)

    if detail_fob != control_fob or detail_kg != control_kg:
        raise ValueError(
            f"Falha na reconciliação do mês {month_str}: "
            f"FOB detalhado={detail_fob} vs controle={control_fob}; "
            f"KG detalhado={detail_kg} vs controle={control_kg}."
        )

    return {
        "registros": len(detail_rows),
        "fob_usd": detail_fob,
        "peso_kg": detail_kg,
        "reconciliado": True,
    }


def normalize_record(
    raw_row: dict[str, Any],
    flow: str,
    updated_at: str,
    source_file: str,
    ingested_at: str,
) -> dict[str, Any]:
    """Converte um registro bruto da Bronze para o contrato explícito da camada Silver."""
    valid_flow = validate_flow(flow)
    ano = int(raw_row["year"])
    mes = int(raw_row["monthNumber"])
    uf_nome = str(raw_row["state"]).strip()
    uf_sigla, regiao = UF_METADATA.get(uf_nome, ("ND", "Não Declarada"))
    uf_declarada = uf_nome != "Não Declarada" and uf_sigla != "ND"

    codigo_capitulo = str(raw_row["chapterCode"]).strip().zfill(2)
    descricao_capitulo = str(raw_row["chapter"]).strip()
    valor_fob_usd = int(raw_row["metricFOB"])
    peso_kg = int(raw_row["metricKG"])
    valor_por_kg_usd = round(valor_fob_usd / peso_kg, 4) if peso_kg > 0 else None

    return {
        "fluxo": valid_flow,
        "ano": ano,
        "mes": mes,
        "referencia_mes": f"{ano:04d}-{mes:02d}-01",
        "uf_nome": uf_nome,
        "uf_sigla": uf_sigla,
        "regiao": regiao,
        "uf_declarada": uf_declarada,
        "codigo_capitulo": codigo_capitulo,
        "descricao_capitulo": descricao_capitulo,
        "valor_fob_usd": valor_fob_usd,
        "peso_kg": peso_kg,
        "valor_por_kg_usd": valor_por_kg_usd,
        "dq_peso_zerado": peso_kg == 0 and valor_fob_usd > 0,
        "dq_fob_zerado": valor_fob_usd == 0,
        "atualizado_em": updated_at,
        "_ingested_at": ingested_at,
        "_source_file": source_file,
    }


def record_key(rec: dict[str, Any]) -> tuple[Any, ...]:
    """Extrai a chave primária composta de um registro da Silver."""
    return tuple(rec.get(col) for col in PRIMARY_KEY_COLUMNS)


def deduplicate_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mantém apenas a versão mais recente por chave primária (equivalente a Window row_number=1)."""
    ordered = sorted(
        records,
        key=lambda r: (str(r.get("atualizado_em", "")), str(r.get("_ingested_at", ""))),
        reverse=True,
    )
    seen: set[tuple[Any, ...]] = set()
    deduped: list[dict[str, Any]] = []
    for rec in ordered:
        key = record_key(rec)
        if key not in seen:
            seen.add(key)
            deduped.append(rec)
    return deduped


def merge_silver_records(
    target_records: list[dict[str, Any]],
    source_records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Simula em Python puro o MERGE idempotente da Silver com guarda de versão.

    - WHEN NOT MATCHED -> INSERT
    - WHEN MATCHED AND s.atualizado_em > t.atualizado_em -> UPDATE
    - WHEN MATCHED AND s.atualizado_em <= t.atualizado_em -> sem alteração (0 linhas)
    """
    deduped_source = deduplicate_records(source_records)
    target_map: dict[tuple[Any, ...], dict[str, Any]] = {record_key(r): dict(r) for r in target_records}

    inserted = 0
    updated = 0
    for src in deduped_source:
        key = record_key(src)
        if key not in target_map:
            target_map[key] = dict(src)
            inserted += 1
        elif str(src["atualizado_em"]) > str(target_map[key]["atualizado_em"]):
            target_map[key] = dict(src)
            updated += 1

    stats = {
        "num_affected_rows": inserted + updated,
        "num_inserted_rows": inserted,
        "num_updated_rows": updated,
        "num_deleted_rows": 0,
    }
    return list(target_map.values()), stats


def evaluate_data_quality(
    records: list[dict[str, Any]],
    reference_today: date | None = None,
) -> list[dict[str, Any]]:
    """Avalia todas as 7 regras de Data Quality da camada Silver."""
    today = reference_today or date.today()
    keys = [record_key(r) for r in records]

    null_key_violations = sum(
        1 for r in records if any(r.get(c) is None or str(r.get(c)).strip() == "" for c in PRIMARY_KEY_COLUMNS)
    )
    dup_key_violations = len(keys) - len(set(keys))
    neg_val_violations = sum(
        1 for r in records if (r.get("valor_fob_usd") or 0) < 0 or (r.get("peso_kg") or 0) < 0
    )

    invalid_period_violations = 0
    for r in records:
        mes = r.get("mes")
        ref = r.get("referencia_mes")
        try:
            ref_dt = datetime.strptime(str(ref), "%Y-%m-%d").date()
            if not (1 <= int(mes) <= 12) or ref_dt > today:
                invalid_period_violations += 1
        except (TypeError, ValueError):
            invalid_period_violations += 1

    zero_kg_violations = sum(1 for r in records if r.get("dq_peso_zerado"))
    zero_fob_violations = sum(1 for r in records if r.get("dq_fob_zerado"))
    uf_nd_violations = sum(1 for r in records if not r.get("uf_declarada"))

    return [
        {
            "regra": "DQ01_CHAVE_NULA",
            "severidade": "BLOQUEANTE",
            "violacoes": null_key_violations,
            "acao": "FALHAR_JOB",
            "aprovado": null_key_violations == 0,
        },
        {
            "regra": "DQ02_CHAVE_DUPLICADA",
            "severidade": "BLOQUEANTE",
            "violacoes": dup_key_violations,
            "acao": "FALHAR_JOB",
            "aprovado": dup_key_violations == 0,
        },
        {
            "regra": "DQ03_VALOR_NEGATIVO",
            "severidade": "BLOQUEANTE",
            "violacoes": neg_val_violations,
            "acao": "FALHAR_JOB",
            "aprovado": neg_val_violations == 0,
        },
        {
            "regra": "DQ04_COMPETENCIA_INVALIDA",
            "severidade": "BLOQUEANTE",
            "violacoes": invalid_period_violations,
            "acao": "FALHAR_JOB",
            "aprovado": invalid_period_violations == 0,
        },
        {
            "regra": "DQ05_PESO_ZERADO_COM_FOB",
            "severidade": "INFORMATIVA",
            "violacoes": zero_kg_violations,
            "acao": "MANTER_COM_FLAG_DQ_PESO_ZERADO",
            "aprovado": True,
        },
        {
            "regra": "DQ06_FOB_ZERADO",
            "severidade": "INFORMATIVA",
            "violacoes": zero_fob_violations,
            "acao": "MANTER_COM_FLAG_DQ_FOB_ZERADO",
            "aprovado": True,
        },
        {
            "regra": "DQ07_UF_NAO_DECLARADA",
            "severidade": "INFORMATIVA",
            "violacoes": uf_nd_violations,
            "acao": "MANTER_COM_FLAG_UF_DECLARADA_FALSE",
            "aprovado": True,
        },
    ]


def format_br_int(value: int | float) -> str:
    """Formata inteiro com separador de milhar no padrão brasileiro (ex.: 39.050)."""
    return f"{int(round(value)):,}".replace(",", ".")


def format_br_float(value: float, decimals: int = 2) -> str:
    """Formata decimal no padrão brasileiro (ex.: 1.234,56)."""
    formatted = f"{value:,.{decimals}f}"
    return formatted.replace(",", "_").replace(".", ",").replace("_", ".")


def format_br_usd(value: int | float, decimals: int = 2) -> str:
    """Formata valor monetário FOB em dólares usando pontuação brasileira."""
    sign = "-" if value < 0 else ""
    return f"{sign}US$ {format_br_float(abs(value), decimals)}"


def format_br_usd_compact(value: int | float) -> str:
    """Formata grandes valores FOB em bilhões/milhões no padrão brasileiro."""
    sign = "-" if value < 0 else ""
    abs_val = abs(value)
    if abs_val >= 1_000_000_000:
        return f"{sign}US$ {format_br_float(abs_val / 1_000_000_000, 2)} bi"
    if abs_val >= 1_000_000:
        return f"{sign}US$ {format_br_float(abs_val / 1_000_000, 2)} mi"
    if abs_val >= 1_000:
        return f"{sign}US$ {format_br_float(abs_val / 1_000, 1)} mil"
    return f"{sign}US$ {format_br_float(abs_val, 2)}"


def format_br_pct(value: float, decimals: int = 1) -> str:
    """Formata percentual no padrão brasileiro (ex.: 19,5%)."""
    return f"{format_br_float(value, decimals)}%"


def format_br_date(iso_date: str) -> str:
    """Converte data ISO (YYYY-MM-DD) para padrão brasileiro (dd/MM/yyyy)."""
    dt = datetime.strptime(iso_date[:10], "%Y-%m-%d").date()
    return dt.strftime("%d/%m/%Y")
