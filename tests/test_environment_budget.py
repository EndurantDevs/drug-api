"""Enforce centralized environment configuration, budget ceilings, and resolver behavior."""

from __future__ import annotations

import ast
import fnmatch
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from click.testing import CliRunner
from dotenv import dotenv_values

from api import control_imports
from db import config
from process import import_status_events, label_publish, live_progress, ndc_product, redis_config

drug_indications = importlib.import_module("process.drug_indications")
label_module = importlib.import_module("process.label")

ROOT = Path(__file__).resolve().parents[1]
BUDGET_PATH = ROOT / "environment-budget.json"


def _load_budget() -> dict:
    return json.loads(BUDGET_PATH.read_text(encoding="utf-8"))


def _iter_scanned_files(budget: dict) -> list[Path]:
    exempt_globs = tuple(budget.get("exempt_paths", ()))
    discovered_files: list[Path] = []
    for entry in budget["source_roots"]:
        candidate = ROOT / entry
        paths = [candidate] if candidate.is_file() else sorted(candidate.rglob("*.py"))
        for path in paths:
            rel_path = path.relative_to(ROOT).as_posix()
            if any(fnmatch.fnmatch(rel_path, pattern) for pattern in exempt_globs):
                continue
            discovered_files.append(path)
    return sorted(set(discovered_files))


def _direct_env_violations(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    rel_path = path.relative_to(ROOT).as_posix()
    findings: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "os":
            imported_names = {alias.name for alias in node.names}
            if imported_names & {"getenv", "environ"}:
                findings.append(f"{rel_path}:{node.lineno}: imports getenv/environ from os")
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "os":
            if node.attr in {"getenv", "environ"}:
                findings.append(f"{rel_path}:{node.lineno}: accesses os.{node.attr}")
    return findings


def _collect_env_arg(arg: ast.expr, lineno: int, literals: set[str], dynamic_findings: list[str]) -> None:
    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
        literals.add(arg.value)
    elif isinstance(arg, ast.JoinedStr):
        dynamic_findings.append(f"db/config.py:{lineno}: dynamic f-string env lookup")


def _config_env_literals_and_fstrings(config_path: Path) -> tuple[set[str], list[str]]:
    tree = ast.parse(config_path.read_text(encoding="utf-8"), filename=str(config_path))
    literals: set[str] = set()
    dynamic_findings: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            _inspect_config_call(node, literals, dynamic_findings)
        elif isinstance(node, ast.Subscript) and isinstance(node.value, ast.Attribute):
            if node.value.attr == "environ":
                _collect_env_arg(node.slice, node.lineno, literals, dynamic_findings)
    return literals, dynamic_findings


def _inspect_config_call(node: ast.Call, literals: set[str], dynamic_findings: list[str]) -> None:
    func = node.func
    if isinstance(func, ast.Attribute) and func.attr == "get":
        if isinstance(func.value, ast.Name) and func.value.id == "env_map" and node.args:
            _collect_env_arg(node.args[0], node.lineno, literals, dynamic_findings)
    elif isinstance(func, ast.Name) and func.id == "_first_non_empty":
        for arg in node.args[1:]:
            _collect_env_arg(arg, node.lineno, literals, dynamic_findings)


def test_no_direct_env_access_outside_centralized_config():
    budget = _load_budget()
    config_rel = budget["config_module"]
    violations: list[str] = []
    for path in _iter_scanned_files(budget):
        if path.relative_to(ROOT).as_posix() == config_rel:
            continue
        violations.extend(_direct_env_violations(path))
    assert violations == []


def test_environment_budget_matches_contract_and_stays_within_ceilings():
    budget = _load_budget()
    contract = config.env_contract()
    contract_canonical = sorted(spec.name for spec in contract if spec.category == "canonical")
    aliases_by_name = {spec.name: spec.canonical_name for spec in contract if spec.category == "alias"}
    contract_internal = sorted(spec.name for spec in contract if spec.category == "internal_runtime_injected")

    assert contract_canonical == sorted(budget["canonical"])
    assert aliases_by_name == budget["aliases"]
    assert contract_internal == sorted(budget["internal_runtime_injected"])
    assert len(contract_canonical) <= budget["ceilings"]["canonical"]
    assert len(aliases_by_name) <= budget["ceilings"]["aliases"]
    assert len(contract_internal) <= budget["ceilings"]["internal_runtime_injected"]

    all_registered = set(contract_canonical) | set(aliases_by_name) | set(contract_internal)
    assert len(all_registered) == len(contract)

    literals, dynamic_findings = _config_env_literals_and_fstrings(ROOT / budget["config_module"])
    assert dynamic_findings == []
    assert literals == all_registered

    serialized = config.env_contract_dicts()
    assert len(serialized) == len(contract)
    assert all(
        {"name", "type", "scope", "default", "category", "sensitive", "canonical_name", "rejects_conflict"}
        <= set(entry)
        for entry in serialized
    )


def test_example_env_and_dockerfile_follow_canonical_contract():
    budget = _load_budget()
    canonical_set = set(budget["canonical"])
    example_values = dotenv_values(ROOT / ".env.example")
    assert set(example_values) <= canonical_set
    assert example_values["HLTHPRT_DB_SCHEMA"] == "rx_data"
    assert example_values["HLTHPRT_SAVE_PER_PACK"] == "100"
    assert example_values["HLTHPRT_MAIN_RX_JSON_URL"] == config.DEFAULT_MAIN_RX_JSON_URL

    dockerfile_text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    for unbaked in ("ENV HLTHPRT_DB_SCHEMA", "ENV HLTHPRT_SAVE_PER_PACK", "ENV HLTHPRT_MAIN_RX_JSON_URL"):
        assert unbaked not in dockerfile_text


@pytest.mark.parametrize(
    ("env_map", "expected"),
    [
        ({}, "rx_data"),
        ({"HLTHPRT_DB_SCHEMA": "custom_rx"}, "custom_rx"),
        ({"DB_SCHEMA": "legacy_rx"}, "legacy_rx"),
        ({"HLTHPRT_DB_SCHEMA": "rx_data", "DB_SCHEMA": "rx_data"}, "rx_data"),
        ({"HLTHPRT_DB_SCHEMA": "  rx_data ", "DB_SCHEMA": "rx_data"}, "rx_data"),
        ({"HLTHPRT_DB_SCHEMA": "", "DB_SCHEMA": "legacy_rx"}, "legacy_rx"),
    ],
)
def test_schema_resolution_supports_canonical_and_matching_alias(env_map, expected):
    assert config.resolve_db_schema(env_map) == expected


@pytest.mark.parametrize(
    ("env_map", "pattern"),
    [
        ({"HLTHPRT_DB_SCHEMA": "rx_data", "DB_SCHEMA": "other_rx"}, "Conflicting schema settings"),
        ({"HLTHPRT_DB_SCHEMA": "bad-schema!"}, "Database schema identifier is invalid"),
        ({"DB_SCHEMA": "123_invalid"}, "Database schema identifier is invalid"),
    ],
)
def test_schema_resolution_rejects_conflicts_and_invalid_identifiers(env_map, pattern):
    with pytest.raises(ValueError, match=pattern):
        config.resolve_db_schema(env_map)


def test_models_bind_table_schema_from_hlthprt_db_schema():
    script = (
        "from db.models import DrugConditionEvidence, Label, Package, Product; "
        "assert Product.__table__.schema == 'custom_rx'; "
        "assert Package.__table__.schema == 'custom_rx'; "
        "assert Label.__table__.schema == 'custom_rx'; "
        "assert DrugConditionEvidence.__table__.schema == 'custom_rx'"
    )
    clean_env_map = {
        key: setting for key, setting in os.environ.items() if key not in {"DB_SCHEMA", "HLTHPRT_DB_SCHEMA"}
    }
    clean_env_map["HLTHPRT_DB_SCHEMA"] = "custom_rx"
    subprocess.run([sys.executable, "-c", script], cwd=ROOT, env=clean_env_map, check=True)


@pytest.mark.parametrize(
    ("env_map", "expected"),
    [
        ({}, 100),
        ({"HLTHPRT_SAVE_PER_PACK": "250"}, 250),
        ({"SAVE_PER_PACK": "150"}, 150),
        ({"HLTHPRT_SAVE_PER_PACK": "100", "SAVE_PER_PACK": "100"}, 100),
        ({"HLTHPRT_SAVE_PER_PACK": "", "SAVE_PER_PACK": "75"}, 75),
    ],
)
def test_save_per_pack_resolution_unifies_canonical_and_alias(env_map, expected):
    assert config.resolve_save_per_pack(env_map) == expected


def test_save_per_pack_rejects_conflicting_values():
    with pytest.raises(ValueError, match="Conflicting batch size settings"):
        config.resolve_save_per_pack({"HLTHPRT_SAVE_PER_PACK": "100", "SAVE_PER_PACK": "150"})


def test_main_rx_json_url_defaults_cleanly_without_key_error():
    assert config.resolve_main_rx_json_url({}) == "https://api.fda.gov/download.json"
    assert config.resolve_main_rx_json_url({"HLTHPRT_MAIN_RX_JSON_URL": "https://example.test/index.json"}) == (
        "https://example.test/index.json"
    )


def test_queue_routing_uses_canonical_hlthprt_vars_and_ignores_retired_aliases():
    retired_only_map = {
        "ARQ_QUEUE_NDC": "arq:queue:retired-ndc",
        "ARQ_QUEUE_LABEL": "arq:queue:retired-label",
    }
    assert config.resolve_ndc_queue_name(retired_only_map) == config.DEFAULT_NDC_QUEUE_NAME
    assert config.resolve_label_queue_name(retired_only_map) == config.DEFAULT_LABEL_QUEUE_NAME

    canonical_map = {
        "HLTHPRT_ARQ_QUEUE_NDC": "arq:queue:custom-ndc",
        "HLTHPRT_ARQ_QUEUE_LABEL": "arq:queue:custom-label",
    }
    queues = config.load_queue_settings(canonical_map)
    assert queues.ndc_queue_name == "arq:queue:custom-ndc"
    assert queues.label_queue_name == "arq:queue:custom-label"


def test_redis_and_live_progress_ignore_retired_ptg_aliases(monkeypatch):
    retired_ptg_map = {
        "HLTHPRT_PTG_LIVE_PROGRESS_TTL_SECONDS": "12",
        "HLTHPRT_PTG_LIVE_PROGRESS_STALE_SECONDS": "5",
    }
    progress_settings = config.load_live_progress_settings(retired_ptg_map)
    assert progress_settings.ttl_seconds == config.DEFAULT_LIVE_PROGRESS_TTL_SECONDS
    assert progress_settings.stale_seconds == config.DEFAULT_LIVE_PROGRESS_STALE_SECONDS

    canonical_progress = config.load_live_progress_settings(
        {
            "HLTHPRT_IMPORT_LIVE_PROGRESS_TTL_SECONDS": "3600",
            "HLTHPRT_IMPORT_LIVE_PROGRESS_STALE_SECONDS": "45",
            "HLTHPRT_IMPORT_LIVE_PROGRESS_HEARTBEAT_SECONDS": "5",
        }
    )
    assert (canonical_progress.ttl_seconds, canonical_progress.stale_seconds, canonical_progress.heartbeat_seconds) == (
        3600,
        45,
        5.0,
    )

    monkeypatch.delenv("HLTHPRT_REDIS_ADDRESS", raising=False)
    monkeypatch.setenv("REDIS_URL", "redis://progress:p@ss@127.0.0.1:6379/2")
    assert redis_config.redis_dsn() == "redis://progress:p%40ss@127.0.0.1:6379/2"
    monkeypatch.setenv("REDIS_URL", "redis://default:p%40ss@127.0.0.1:6379/2")
    assert redis_config.redis_dsn() == "redis://default:p%40ss@127.0.0.1:6379/2"
    monkeypatch.setenv("REDIS_URL", "redis://:p%40ss@127.0.0.1:6379/2")
    assert redis_config.redis_dsn() == "redis://:p%40ss@127.0.0.1:6379/2"
    assert live_progress.IMPORT_LIVE_PROGRESS_TTL_SECONDS == config.load_live_progress_settings().ttl_seconds

    clean_env_map = {
        key: setting
        for key, setting in os.environ.items()
        if key not in {"HLTHPRT_IMPORT_LIVE_PROGRESS_TTL_SECONDS", "HLTHPRT_IMPORT_LIVE_PROGRESS_STALE_SECONDS"}
    }
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from db import config; from process import live_progress; "
            "assert live_progress.IMPORT_LIVE_PROGRESS_TTL_SECONDS == config.DEFAULT_LIVE_PROGRESS_TTL_SECONDS",
        ],
        cwd=ROOT,
        env=clean_env_map,
        check=True,
    )


def test_status_callback_ignores_retired_base_url_and_resolves_token_fallback(monkeypatch):
    monkeypatch.delenv("HLTHPRT_IMPORT_CONTROL_URL", raising=False)
    monkeypatch.setenv("HP_IMPORT_CONTROL_BASE_URL", "https://retired.example.test")
    assert config.load_control_settings().callback_url == ""
    assert import_status_events._timeout_seconds() == import_status_events.STATUS_EVENT_TIMEOUT_SECONDS
    assert import_status_events._throttle_seconds() == import_status_events.STATUS_EVENT_THROTTLE_SECONDS

    monkeypatch.delenv("HLTHPRT_IMPORT_CONTROL_TOKEN", raising=False)
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "shared-token")
    assert import_status_events._auth_headers() == {"Authorization": "Bearer shared-token"}
    monkeypatch.setenv("HLTHPRT_IMPORT_CONTROL_TOKEN", "callback-token")
    assert import_status_events._auth_headers() == {"Authorization": "Bearer callback-token"}


def test_clinical_database_settings_fall_back_to_primary_and_ignore_db_name():
    fallback_settings = config.load_clinical_database_settings(
        {
            "HLTHPRT_DB_HOST": "pg-primary",
            "HLTHPRT_DB_USER": "primary_user",
            "HLTHPRT_DB_PASSWORD": "pw",
            "DB_NAME": "retired_name",
        }
    )
    assert fallback_settings.connection_kwargs() == {
        "host": "pg-primary",
        "port": 5440,
        "user": "primary_user",
        "password": "pw",
        "database": "healthporta",
    }
    assert fallback_settings.schema == "mrf"

    override_settings = config.load_clinical_database_settings(
        {
            "HLTHPRT_CLINICAL_DB_HOST": "pg-clinical",
            "HLTHPRT_CLINICAL_DB_PORT": "5432",
            "HLTHPRT_CLINICAL_DB_USER": "clinical_user",
            "HLTHPRT_CLINICAL_DB_PASSWORD": "cpw",
            "HLTHPRT_CLINICAL_DB_DATABASE": "clinical_db",
            "HLTHPRT_CLINICAL_DB_SCHEMA": "clinical_schema",
        }
    )
    assert override_settings.connection_kwargs() == {
        "host": "pg-clinical",
        "port": 5432,
        "user": "clinical_user",
        "password": "cpw",
        "database": "clinical_db",
    }
    assert override_settings.schema == "clinical_schema"


def test_service_settings_snapshot_and_helpers(monkeypatch):
    snapshot = config.load_service_settings(
        {
            "HLTHPRT_LOG_CFG": "./custom-log.yaml",
            "HLTHPRT_RELEASE": "2026.12",
            "HLTHPRT_ENVIRONMENT": "production",
            "HLTHPRT_DB_ECHO": "true",
            "HLTHPRT_DB_POOL_MIN_SIZE": "2",
            "HLTHPRT_DB_POOL_MAX_SIZE": "12",
            "HLTHPRT_WORKER_LAUNCHER": "kubernetes",
            "HLTHPRT_WORKER_JOB_IMAGE": "ghcr.io/example/drug-api@sha256:" + "a" * 64,
            "HLTHPRT_WORKER_JOB_NAMESPACE": "example-ns",
            "HLTHPRT_WORKER_JOB_BACKOFF_LIMIT": "1",
            "HLTHPRT_WORKER_JOB_TTL_SECONDS": "3600",
            "HLTHPRT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS": "7200",
            "HLTHPRT_WORKER_JOB_ENV_FROM_CONFIGMAP": "cm-a, cm-b",
            "HLTHPRT_WORKER_JOB_ENV_FROM_SECRET": "sec-a",
            "HLTHPRT_LABEL_WORKER_JOB_NAME": "job-1",
            "HLTHPRT_LABEL_WORKER_JOB_UID": "uid-1",
            "KUBERNETES_SERVICE_HOST": "10.0.0.1",
            "KUBERNETES_SERVICE_PORT": "6443",
        }
    )
    assert snapshot.app.log_cfg == "./custom-log.yaml"
    assert snapshot.app.release == "2026.12"
    assert snapshot.app.environment == "production"
    assert snapshot.database.is_echo_enabled is True
    assert (snapshot.database.pool_min_size, snapshot.database.pool_max_size) == (2, 12)
    assert snapshot.workers.job_env_from_configmaps == ("cm-a", "cm-b")
    assert snapshot.workers.job_env_from_secrets == ("sec-a",)
    assert snapshot.label_worker_identity.job_name == "job-1"
    assert snapshot.kubernetes_runtime.service_host == "10.0.0.1"
    assert snapshot.kubernetes_runtime.service_port == "6443"

    monkeypatch.delenv("HLTHPRT_DB_ECHO", raising=False)
    config.enable_db_echo()
    assert config.load_database_settings().is_echo_enabled is True
    assert config.child_process_env()["HLTHPRT_DB_ECHO"] == "True"


@pytest.mark.asyncio
async def test_truncated_test_runs_cannot_publish_live_pointers(monkeypatch):
    assert drug_indications._should_publish_stage(False) is True
    assert drug_indications._should_publish_stage(True) is False
    with pytest.raises(ValueError, match="cannot publish to live tables"):
        drug_indications._should_publish_stage(True, publish_test_mode=True)
    with pytest.raises(ValueError, match="cannot publish to live tables"):
        await drug_indications.import_drug_indications(test_mode=True, publish_test_mode=True)
    with pytest.raises(ValueError, match="must be positive"):
        await drug_indications.import_drug_indications(batch_size=0)

    monkeypatch.setattr(label_publish, "_current_session_or_none", lambda: None)
    with pytest.raises(ValueError, match="cannot publish to live tables"):
        await label_publish.complete_label_publication(Mock(), {"test_mode": True, "import_date": "sample"})


def test_drug_indications_cli_accepts_explicit_test_limit_and_allow_empty(monkeypatch):
    import process

    recorded = AsyncMock()
    monkeypatch.setattr(process, "initiate_drug_indications_import", recorded)
    cli_outcome = CliRunner().invoke(
        process.process_group,
        ["drug-indications", "--test", "--import-id", "smoke1", "--test-limit", "25", "--allow-empty"],
    )
    assert cli_outcome.exit_code == 0, cli_outcome.output
    recorded.assert_awaited_once_with(
        test_mode=True,
        import_id="smoke1",
        test_limit=25,
        allow_empty=True,
    )


def test_ndc_and_label_cli_and_registry_expose_explicit_sample_params(monkeypatch):
    import process

    ndc_runner = AsyncMock()
    label_runner = AsyncMock()
    monkeypatch.setattr(process, "initiate_product_import", ndc_runner)
    monkeypatch.setattr(process, "initiate_label_import", label_runner)
    runner = CliRunner()

    assert runner.invoke(process.process_group, ["ndc"]).exit_code == 0
    ndc_runner.assert_awaited_once_with()
    assert runner.invoke(process.process_group, ["ndc", "--test", "--max-records", "7"]).exit_code == 0
    ndc_runner.assert_awaited_with(test_mode=True, max_records=7)

    assert runner.invoke(process.process_group, ["label"]).exit_code == 0
    label_runner.assert_awaited_once_with()
    assert runner.invoke(process.process_group, ["label", "--test", "--max-records", "9"]).exit_code == 0
    label_runner.assert_awaited_with(test_mode=True, max_records=9)

    assert runner.invoke(process.process_group, ["ndc", "--test", "--max-records", "0"]).exit_code != 0
    assert runner.invoke(process.process_group, ["ndc", "--test", "--max-records", "-5"]).exit_code != 0
    assert runner.invoke(process.process_group, ["label", "--test", "--max-records", "0"]).exit_code != 0
    assert runner.invoke(process.process_group, ["label", "--test", "--max-records", "-5"]).exit_code != 0

    registry_by_name = {entry["name"]: entry for entry in control_imports.importer_registry()}
    indications_param_names = {param["name"] for param in registry_by_name["drug-indications"]["params_schema"]}
    assert {"test", "import_id", "test_limit", "allow_empty"} <= indications_param_names
    assert control_imports._params_schema("unknown") == []


@pytest.mark.asyncio
async def test_enqueue_entrypoints_and_indications_allow_empty_helpers(monkeypatch):
    monkeypatch.delenv("HLTHPRT_CLINICAL_DB_PORT", raising=False)
    producer = Mock(enqueue_job=AsyncMock())
    monkeypatch.setattr(label_module, "create_pool", AsyncMock(return_value=producer))
    monkeypatch.setattr(ndc_product, "create_pool", AsyncMock(return_value=producer))

    await label_module.main(test_mode=True, max_records=11)
    await ndc_product.main(test_mode=True, max_records=13)
    assert producer.enqueue_job.await_args_list[0].args == ("init_label_file", {"test_mode": True, "max_records": 11})
    assert producer.enqueue_job.await_args_list[1].args == ("init_file", {"test_mode": True, "max_records": 13})

    monkeypatch.setattr(drug_indications.asyncpg, "connect", AsyncMock(side_effect=RuntimeError("offline")))
    assert await drug_indications._fetch_clinical_rows(allow_empty=True) == ([], [], None)
    assert await drug_indications._load_official_condition_context(allow_empty=True) == ({}, None)
    assert drug_indications._import_date("smoke-2026") == "smoke2026"
    assert len(drug_indications._import_date(None)) == 8
    assert drug_indications._clinical_connection_kwargs()["port"] == config.DEFAULT_CLINICAL_DB_PORT
    assert config.resolve_db_schema({}) == config.DEFAULT_DB_SCHEMA
    assert config.load_service_settings({}).database.schema == config.DEFAULT_DB_SCHEMA


def test_process_worker_accessors_ignore_empty_kubernetes_job_integers(monkeypatch, tmp_path):
    from api import control_workers

    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "process")
    monkeypatch.setenv("HLTHPRT_WORKER_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HLTHPRT_WORKER_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_BACKOFF_LIMIT", "")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_TTL_SECONDS", "")

    assert control_workers._launcher_mode() == "process"
    assert control_workers._state_dir() == (tmp_path / "state").resolve()
    assert control_workers._log_dir() == (tmp_path / "logs").resolve()
    assert config.resolve_worker_launcher() == "process"


def test_publication_authority_migrations_resolve_hlthprt_db_schema(monkeypatch):
    import importlib.util

    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "custom_rx")

    authority_spec = importlib.util.spec_from_file_location(
        "test_authority_migration", ROOT / "alembic/versions/202609210001_add_result_publication_authority.py"
    )
    assert authority_spec is not None and authority_spec.loader is not None
    authority_migration = importlib.util.module_from_spec(authority_spec)
    authority_spec.loader.exec_module(authority_migration)
    assert authority_migration._schema() == "custom_rx"

    guard_spec = importlib.util.spec_from_file_location(
        "test_guard_migration", ROOT / "alembic/versions/202609230001_guard_label_publication_authority.py"
    )
    assert guard_spec is not None and guard_spec.loader is not None
    guard_migration = importlib.util.module_from_spec(guard_spec)
    guard_spec.loader.exec_module(guard_migration)
    guard_migration.op = Mock(
        get_bind=Mock(return_value=Mock(dialect=Mock(identifier_preparer=Mock(quote_schema=lambda s: f'"{s}"'))))
    )
    assert guard_migration._schema() == '"custom_rx"'

    monkeypatch.setenv("DB_SCHEMA", "other_rx")
    with pytest.raises(ValueError, match="Conflicting schema settings"):
        authority_migration._schema()
    with pytest.raises(ValueError, match="Conflicting schema settings"):
        guard_migration._schema()
