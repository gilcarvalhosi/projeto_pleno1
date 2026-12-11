"""Suíte de testes unitários para validação, transformação, MERGE e Data Quality."""

from datetime import date

import pytest

from comex_brasil.transforms import (
    UF_METADATA,
    build_control_payload,
    build_monthly_payload,
    deduplicate_records,
    evaluate_data_quality,
    format_br_date,
    format_br_float,
    format_br_int,
    format_br_pct,
    format_br_usd,
    format_br_usd_compact,
    merge_silver_records,
    normalize_record,
    reconcile_month_payload,
    validate_flow,
    validate_identifier,
    validate_year,
)


def _sample_raw(**overrides: str) -> dict[str, str]:
    base = {
        "year": "2025",
        "monthNumber": "01",
        "state": "São Paulo",
        "chapterCode": "84",
        "chapter": "Máquinas e aparelhos mecânicos",
        "metricFOB": "1000000",
        "metricKG": "50000",
    }
    base.update(overrides)
    return base


class TestSecurityAndInputValidation:
    def test_validate_identifier_accepts_valid_names(self) -> None:
        assert validate_identifier("comex_brasil") == "comex_brasil"
        assert validate_identifier("workspace") == "workspace"

    @pytest.mark.parametrize(
        "bad_name",
        [
            "comex; DROP TABLE users",
            "../etc/passwd",
            "123_invalido",
            "comex-brasil",
            "",
        ],
    )
    def test_validate_identifier_blocks_injection_and_traversal(self, bad_name: str) -> None:
        with pytest.raises(ValueError):
            validate_identifier(bad_name)

    def test_validate_flow(self) -> None:
        assert validate_flow("EXPORT") == "export"
        assert validate_flow(" import ") == "import"
        with pytest.raises(ValueError):
            validate_flow("reexport")

    def test_validate_year(self) -> None:
        assert validate_year("2025", max_year=2026) == 2025
        with pytest.raises(ValueError):
            validate_year("1990", max_year=2026)
        with pytest.raises(ValueError):
            validate_year("2099", max_year=2026)
        with pytest.raises(ValueError):
            validate_year("abc", max_year=2026)


class TestPayloadsAndReconciliation:
    def test_payload_builders(self) -> None:
        p = build_monthly_payload("export", 2025, 5)
        assert p["period"] == {"from": "2025-05", "to": "2025-05"}
        assert p["details"] == ["state", "chapter"]

        ctrl = build_control_payload("import", 2025)
        assert ctrl["period"] == {"from": "2025-01", "to": "2025-12"}
        assert ctrl["details"] == ["chapter"]

    def test_reconcile_month_exact_match(self) -> None:
        details = [_sample_raw(metricFOB="300", metricKG="100"), _sample_raw(state="Paraná", metricFOB="700", metricKG="400")]
        control = [{"monthNumber": "01", "chapterCode": "84", "metricFOB": "1000", "metricKG": "500"}]
        res = reconcile_month_payload(details, control, month=1)
        assert res["reconciliado"] is True
        assert res["registros"] == 2
        assert res["fob_usd"] == 1000
        assert res["peso_kg"] == 500

    def test_reconcile_month_rejects_partial_load(self) -> None:
        details = [_sample_raw(metricFOB="999", metricKG="500")]
        control = [{"monthNumber": "01", "chapterCode": "84", "metricFOB": "1000", "metricKG": "500"}]
        with pytest.raises(ValueError, match="Falha na reconciliação"):
            reconcile_month_payload(details, control, month=1)


class TestNormalizationMergeAndDQ:
    def test_uf_metadata_covers_all_27_states_plus_nao_declarada(self) -> None:
        assert len(UF_METADATA) == 28
        assert UF_METADATA["São Paulo"] == ("SP", "Sudeste")
        assert UF_METADATA["Não Declarada"] == ("ND", "Não Declarada")

    def test_normalize_record_handles_zero_kg_safely(self) -> None:
        rec = normalize_record(
            _sample_raw(state="Não Declarada", metricFOB="5000", metricKG="0"),
            flow="export",
            updated_at="2026-12-04T00:00:00",
            source_file="/Volumes/comex_brasil/bronze/landing/comexstat/export/ano=2025/mes=01/dados.json",
            ingested_at="2026-12-11T10:00:00",
        )
        assert rec["uf_sigla"] == "ND"
        assert rec["uf_declarada"] is False
        assert rec["valor_por_kg_usd"] is None
        assert rec["dq_peso_zerado"] is True
        assert rec["dq_fob_zerado"] is False

    def test_deduplicate_keeps_latest_version(self) -> None:
        old = normalize_record(_sample_raw(metricFOB="100"), "export", "2026-11-01T00:00:00", "f1", "2026-11-02T00:00:00")
        new = normalize_record(_sample_raw(metricFOB="250"), "export", "2026-12-04T00:00:00", "f2", "2026-12-05T00:00:00")
        deduped = deduplicate_records([old, new])
        assert len(deduped) == 1
        assert deduped[0]["valor_fob_usd"] == 250

    def test_merge_idempotency_and_version_guard(self) -> None:
        rec_v1 = normalize_record(_sample_raw(metricFOB="1000"), "export", "2026-12-04T00:00:00", "f1", "2026-12-11T10:00:00")
        # 1o MERGE: insere 1 linha
        silver_1, stats_1 = merge_silver_records([], [rec_v1])
        assert stats_1["num_inserted_rows"] == 1
        assert stats_1["num_affected_rows"] == 1

        # 2o MERGE com mesma versao: 0 linhas afetadas (idempotencia!)
        silver_2, stats_2 = merge_silver_records(silver_1, [rec_v1])
        assert stats_2["num_affected_rows"] == 0
        assert stats_2["num_updated_rows"] == 0

        # MERGE com revisao mais nova: atualiza 1 linha
        rec_v2 = normalize_record(_sample_raw(metricFOB="1500"), "export", "2026-12-10T00:00:00", "f2", "2026-12-11T11:00:00")
        silver_3, stats_3 = merge_silver_records(silver_2, [rec_v2])
        assert stats_3["num_updated_rows"] == 1
        assert silver_3[0]["valor_fob_usd"] == 1500

        # MERGE com versao antiga chegando depois: ignorado (passado nao sobrescreve presente!)
        silver_4, stats_4 = merge_silver_records(silver_3, [rec_v1])
        assert stats_4["num_affected_rows"] == 0
        assert silver_4[0]["valor_fob_usd"] == 1500

    def test_evaluate_data_quality_all_rules(self) -> None:
        records = [
            normalize_record(_sample_raw(metricFOB="5000", metricKG="100"), "export", "2026-12-04T00:00:00", "f1", "t1"),
            normalize_record(_sample_raw(chapterCode="27", metricFOB="500", metricKG="0"), "export", "2026-12-04T00:00:00", "f1", "t1"),
            normalize_record(_sample_raw(chapterCode="99", state="Não Declarada", metricFOB="0", metricKG="10"), "export", "2026-12-04T00:00:00", "f1", "t1"),
        ]
        audit = {row["regra"]: row for row in evaluate_data_quality(records, reference_today=date(2026, 12, 11))}
        assert audit["DQ01_CHAVE_NULA"]["aprovado"] is True
        assert audit["DQ02_CHAVE_DUPLICADA"]["aprovado"] is True
        assert audit["DQ03_VALOR_NEGATIVO"]["aprovado"] is True
        assert audit["DQ04_COMPETENCIA_INVALIDA"]["aprovado"] is True
        assert audit["DQ05_PESO_ZERADO_COM_FOB"]["violacoes"] == 1
        assert audit["DQ06_FOB_ZERADO"]["violacoes"] == 1
        assert audit["DQ07_UF_NAO_DECLARADA"]["violacoes"] == 1


class TestBrazilianFormatting:
    def test_br_formatters(self) -> None:
        assert format_br_int(39050) == "39.050"
        assert format_br_float(12345.678, 2) == "12.345,68"
        assert format_br_usd(348278456.34) == "US$ 348.278.456,34"
        assert format_br_usd(-68070.5) == "-US$ 68.070,50"
        assert format_br_usd_compact(348_278_456_345) == "US$ 348,28 bi"
        assert format_br_pct(19.54, 1) == "19,5%"
        assert format_br_date("2026-12-04") == "04/12/2026"
