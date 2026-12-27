"""Verify Alembic environment driver binding and migration setup without live services."""

from __future__ import annotations

import runpy
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import sqlalchemy
from alembic.config import Config
from sqlalchemy import pool

import alembic


def _root() -> Path:
    return Path(__file__).resolve().parents[1]


def _make_fake_context(*, offline: bool):
    alembic_config = Config(str(_root() / "alembic.ini"))
    alembic_config.set_section_option("alembic:exclude", "tables", "ignored_table")
    return SimpleNamespace(
        config=alembic_config,
        is_offline_mode=MagicMock(return_value=offline),
        configure=MagicMock(),
        begin_transaction=MagicMock(side_effect=lambda: nullcontext()),
        execute=MagicMock(),
        run_migrations=MagicMock(),
    )


def _clear_database_env(monkeypatch) -> None:
    for key in (
        "HLTHPRT_DB_USER",
        "HLTHPRT_DB_PASSWORD",
        "HLTHPRT_DB_HOST",
        "HLTHPRT_DB_PORT",
        "HLTHPRT_DB_DATABASE",
        "HLTHPRT_DB_SCHEMA",
        "HLTHPRT_ENVIRONMENT",
        "DB_USER",
        "DB_PASSWORD",
        "DB_HOST",
        "DB_PORT",
        "DB_DATABASE",
        "DB_SCHEMA",
        "ENVIRONMENT",
    ):
        monkeypatch.delenv(key, raising=False)


def test_alembic_offline_uses_psycopg2_url(monkeypatch):
    _clear_database_env(monkeypatch)
    monkeypatch.setenv("HLTHPRT_DB_USER", "drug_user")
    monkeypatch.setenv("HLTHPRT_DB_PASSWORD", "secret_pw")
    monkeypatch.setenv("HLTHPRT_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("HLTHPRT_DB_PORT", "5432")
    monkeypatch.setenv("HLTHPRT_DB_DATABASE", "drug_db")

    fake_context = _make_fake_context(offline=True)
    monkeypatch.setattr(alembic, "context", fake_context)

    namespace = runpy.run_path(str(_root() / "alembic/env.py"))

    fake_context.configure.assert_called_once()
    configured = fake_context.configure.call_args.kwargs
    assert configured["url"] == "postgresql+psycopg2://drug_user:secret_pw@127.0.0.1:5432/drug_db"
    assert configured["literal_binds"] is True
    fake_context.run_migrations.assert_called_once_with()

    include_object = namespace["include_object"]
    assert include_object(SimpleNamespace(schema="rx_data"), "ignored_table", "table", False, None) is False
    assert include_object(SimpleNamespace(schema="public"), "other_table", "table", False, None) is False
    assert include_object(SimpleNamespace(schema="rx_data"), "product", "table", False, None) is True


def test_alembic_online_uses_psycopg2_engine(monkeypatch):
    _clear_database_env(monkeypatch)
    monkeypatch.setenv("DB_USER", "postgres")
    monkeypatch.setenv("DB_PASSWORD", "postgres")
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", "5433")
    monkeypatch.setenv("DB_DATABASE", "drug_ci")

    for environment_mode, expected_statements in (
        ("test", ["create schema if not exists rx_data", "SET search_path TO rx_data,public"]),
        ("production", ["SET search_path TO rx_data,public"]),
    ):
        monkeypatch.setenv("ENVIRONMENT", environment_mode)
        fake_context = _make_fake_context(offline=False)
        fake_connection = SimpleNamespace(dialect=SimpleNamespace(default_schema_name=None))
        fake_engine = MagicMock()
        fake_engine.connect.return_value = nullcontext(fake_connection)
        engine_builder = MagicMock(return_value=fake_engine)

        monkeypatch.setattr(alembic, "context", fake_context)
        monkeypatch.setattr(sqlalchemy, "engine_from_config", engine_builder)

        runpy.run_path(str(_root() / "alembic/env.py"))

        engine_builder.assert_called_once_with(
            {
                "sqlalchemy.url": "postgresql+psycopg2://postgres:postgres@127.0.0.1:5433/drug_ci",
                "sqlalchemy.connect_args": {"options": "-c search_path=rx_data,public"},
            },
            prefix="sqlalchemy.",
            poolclass=pool.NullPool,
        )
        assert fake_connection.dialect.default_schema_name == "public"
        assert [call.args[0] for call in fake_context.execute.call_args_list] == expected_statements
        fake_context.run_migrations.assert_called_once_with()


def test_alembic_prefers_hlthprt_db_and_schema(monkeypatch):
    _clear_database_env(monkeypatch)
    monkeypatch.setenv("DB_USER", "legacy_user")
    monkeypatch.setenv("DB_DATABASE", "legacy_db")
    monkeypatch.setenv("HLTHPRT_DB_USER", "canonical_user")
    monkeypatch.setenv("HLTHPRT_DB_PASSWORD", "canonical_pw")
    monkeypatch.setenv("HLTHPRT_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("HLTHPRT_DB_PORT", "5434")
    monkeypatch.setenv("HLTHPRT_DB_DATABASE", "canonical_db")
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "custom_rx")
    monkeypatch.setenv("HLTHPRT_ENVIRONMENT", "test")

    fake_context = _make_fake_context(offline=False)
    fake_connection = SimpleNamespace(dialect=SimpleNamespace(default_schema_name=None))
    fake_engine = MagicMock()
    fake_engine.connect.return_value = nullcontext(fake_connection)
    engine_builder = MagicMock(return_value=fake_engine)

    monkeypatch.setattr(alembic, "context", fake_context)
    monkeypatch.setattr(sqlalchemy, "engine_from_config", engine_builder)

    namespace = runpy.run_path(str(_root() / "alembic/env.py"))

    engine_builder.assert_called_once_with(
        {
            "sqlalchemy.url": "postgresql+psycopg2://canonical_user:canonical_pw@127.0.0.1:5434/canonical_db",
            "sqlalchemy.connect_args": {"options": "-c search_path=custom_rx,public"},
        },
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    assert fake_context.configure.call_args.kwargs["version_table_schema"] == "custom_rx"
    assert [call.args[0] for call in fake_context.execute.call_args_list] == [
        "create schema if not exists custom_rx",
        "SET search_path TO custom_rx,public",
    ]
    include_object = namespace["include_object"]
    assert include_object(SimpleNamespace(schema="custom_rx"), "product", "table", False, None) is True
    assert include_object(SimpleNamespace(schema="rx_data"), "product", "table", False, None) is False


def test_alembic_rejects_conflicting_schema_env(monkeypatch):
    import pytest

    _clear_database_env(monkeypatch)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "rx_data")
    monkeypatch.setenv("DB_SCHEMA", "other_schema")
    fake_context = _make_fake_context(offline=True)
    monkeypatch.setattr(alembic, "context", fake_context)

    with pytest.raises(ValueError, match="Conflicting schema settings"):
        runpy.run_path(str(_root() / "alembic/env.py"))
