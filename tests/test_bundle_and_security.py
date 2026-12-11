"""Testes de integridade do Databricks Asset Bundle e higiene de segurança do repositório."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]

SECRET_PATTERNS = [
    re.compile(r"dapi[0-9a-f]{20,}", re.IGNORECASE),
    re.compile(r"ghp_[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(r"https://adb-[0-9]+\.[0-9]+\.azuredatabricks\.net", re.IGNORECASE),
    re.compile(r"https://dbc-[a-z0-9-]+\.cloud\.databricks\.com", re.IGNORECASE),
]

SCANNED_EXTENSIONS = {".py", ".yml", ".yaml", ".md", ".html", ".json", ".toml", ".txt"}


def test_databricks_bundle_schema_and_tasks() -> None:
    bundle_path = REPO_ROOT / "databricks.yml"
    assert bundle_path.exists(), "databricks.yml deve existir na raiz do repositório."

    config = yaml.safe_load(bundle_path.read_text(encoding="utf-8"))
    assert config["bundle"]["name"] == "comex-brasil-lakehouse"

    job = config["resources"]["jobs"]["pipeline_comex_brasil"]
    assert job["max_concurrent_runs"] == 1

    job_param_names = {p["name"] for p in job["parameters"]}
    assert {"catalogo", "ano", "extrair"}.issubset(job_param_names)

    tasks = {t["task_key"]: t for t in job["tasks"]}
    expected_tasks = {
        "setup_catalogo",
        "bronze_export",
        "bronze_import",
        "silver_export",
        "silver_import",
        "gold_analitico",
    }
    assert set(tasks.keys()) == expected_tasks

    # Todos os caminhos de notebooks no YAML devem existir no repositório
    for task_key, task in tasks.items():
        nb_rel = task["notebook_task"]["notebook_path"]
        assert nb_rel.startswith("./notebooks/"), f"{task_key} deve usar caminho relativo ./notebooks/"
        assert (REPO_ROOT / nb_rel.lstrip("./")).exists(), f"Notebook ausente: {nb_rel}"

    # Bronze roda em paralelo; silver_import depende de bronze_import E silver_export (evita ConcurrentAppendException)
    silver_import_deps = {d["task_key"] for d in tasks["silver_import"]["depends_on"]}
    assert silver_import_deps == {"bronze_import", "silver_export"}

    # Gold depende de silver_import
    gold_deps = {d["task_key"] for d in tasks["gold_analitico"]["depends_on"]}
    assert gold_deps == {"silver_import"}

    # Nenhum host hardcoded nos targets
    for target_name, target_cfg in config["targets"].items():
        workspace_cfg = target_cfg.get("workspace", {})
        assert "host" not in workspace_cfg, f"Target '{target_name}' não deve fixar host no repositório público."


def test_no_hardcoded_secrets_in_tracked_files() -> None:
    findings: list[str] = []
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file():
            continue
        rel_parts = path.relative_to(REPO_ROOT).parts
        if any(
            p in {".git", ".venv", ".databricks", ".bundle", "local", "__pycache__", ".pytest_cache", ".ruff_cache"}
            for p in rel_parts
        ):
            continue
        if path.suffix.lower() not in SCANNED_EXTENSIONS:
            continue
        if path.name == "test_bundle_and_security.py":
            continue

        content = path.read_text(encoding="utf-8", errors="ignore")
        for pattern in SECRET_PATTERNS:
            if pattern.search(content):
                findings.append(f"{path.relative_to(REPO_ROOT)} casou com padrão sensível {pattern.pattern}")

    assert not findings, "Possíveis segredos detectados:\n" + "\n".join(findings)


def test_gitignore_protects_local_and_credentials() -> None:
    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    for required_entry in ("local/", ".env", ".databrickscfg", ".databricks/", "*.pem", "*.key"):
        assert required_entry in gitignore, f"Entrada obrigatória ausente no .gitignore: {required_entry}"


def test_html_reports_exist_and_have_no_external_scripts() -> None:
    expected_reports = [
        "index.html",
        "01_balanca_comercial_mensal.html",
        "02_ranking_estados_uf.html",
        "03_pauta_exportadora_importadora.html",
        "04_valor_agregado_setorial.html",
        "05_sazonalidade_macroregioes.html",
        "06_qualidade_governanca_reconciliacao.html",
    ]
    reports_dir = REPO_ROOT / "reports"
    for name in expected_reports:
        fpath = reports_dir / name
        assert fpath.exists(), f"Relatório obrigatório ausente: {name}"
        html_text = fpath.read_text(encoding="utf-8")
        assert "<!DOCTYPE html>" in html_text
        assert "Gilberto Carvalho" in html_text
        assert "<script src=\"http" not in html_text.lower(), f"Script externo não permitido em {name}"


def test_github_pages_workflow_and_readme_links() -> None:
    pages_wf = REPO_ROOT / ".github" / "workflows" / "pages.yml"
    assert pages_wf.exists(), "Workflow do GitHub Pages (.github/workflows/pages.yml) ausente."

    cfg = yaml.safe_load(pages_wf.read_text(encoding="utf-8"))
    assert cfg["permissions"] == {"contents": "read", "pages": "write", "id-token": "write"}

    steps = cfg["jobs"]["deploy"]["steps"]
    upload_steps = [s for s in steps if str(s.get("uses", "")).startswith("actions/upload-pages-artifact")]
    assert upload_steps and upload_steps[0]["with"]["path"] == "./reports"
    assert (REPO_ROOT / "reports" / ".nojekyll").exists()

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    base_url = "https://gilcarvalhosi.github.io/projeto_pleno1/"
    assert base_url in readme
    for report_name in (
        "01_balanca_comercial_mensal.html",
        "02_ranking_estados_uf.html",
        "03_pauta_exportadora_importadora.html",
        "04_valor_agregado_setorial.html",
        "05_sazonalidade_macroregioes.html",
        "06_qualidade_governanca_reconciliacao.html",
    ):
        assert f"{base_url}{report_name}" in readme, f"Link GitHub Pages ausente no README: {report_name}"
        assert (REPO_ROOT / "reports" / report_name).exists()


