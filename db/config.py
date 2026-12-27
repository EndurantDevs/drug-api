"""Centralized typed environment configuration and contract registry."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

DEFAULT_LOG_CFG = "./logging.yaml"
DEFAULT_RELEASE = "dev"
DEFAULT_DB_HOST = "127.0.0.1"
DEFAULT_DB_PORT = 5432
DEFAULT_DB_USER = "postgres"
DEFAULT_DB_PASSWORD = ""
DEFAULT_DB_DATABASE = "postgres"
DEFAULT_DB_SCHEMA = "rx_data"
DEFAULT_DB_POOL_MIN_SIZE = 1
DEFAULT_DB_POOL_MAX_SIZE = 10
DEFAULT_CLINICAL_DB_PORT = 5440
DEFAULT_CLINICAL_DB_DATABASE = "healthporta"
DEFAULT_CLINICAL_DB_SCHEMA = "mrf"
DEFAULT_REDIS_ADDRESS = "redis://127.0.0.1:6379/0"
DEFAULT_NDC_QUEUE_NAME = "arq:queue:drug-api-import-ndc"
DEFAULT_LABEL_QUEUE_NAME = "arq:queue:drug-api-import-label"
DEFAULT_MAIN_RX_JSON_URL = "https://api.fda.gov/download.json"
DEFAULT_SAVE_PER_PACK = 100
DEFAULT_NDC_PUBLICATION_MODE = "direct"
DEFAULT_JOB_TIMEOUT_SECONDS = 86400
DEFAULT_LIVE_PROGRESS_HEARTBEAT_SECONDS = 15.0
DEFAULT_LIVE_PROGRESS_TTL_SECONDS = 2 * 24 * 60 * 60
DEFAULT_LIVE_PROGRESS_STALE_SECONDS = 90
DEFAULT_WORKER_LAUNCHER = "process"
DEFAULT_WORKER_STATE_DIR = "/tmp/healthporta-workers/drug"
DEFAULT_WORKER_LOG_DIR = "/tmp/healthporta-workers/drug/logs"
DEFAULT_WORKER_JOB_IMAGE_PULL_POLICY = "IfNotPresent"
DEFAULT_WORKER_JOB_BACKOFF_LIMIT = 0
DEFAULT_WORKER_JOB_TTL_SECONDS = 86400
DEFAULT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS = 0
DEFAULT_KUBERNETES_SERVICE_PORT = "443"

_SCHEMA_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_TRUTHY_VALUES = frozenset({"1", "true", "on", "yes"})


@dataclass(frozen=True)
class EnvVarSpec:
    """Machine-readable contract descriptor for one process environment variable."""

    name: str
    value_type: str
    scope: tuple[str, ...]
    default: str | int | float | bool | None
    category: str
    is_sensitive: bool = False
    canonical_name: str | None = None
    rejects_conflict: bool = False
    description: str = ""

    def as_dict(self) -> dict[str, Any]:
        """Serialize this environment descriptor into JSON-compatible fields."""
        return {
            "name": self.name,
            "type": self.value_type,
            "scope": list(self.scope),
            "default": self.default,
            "category": self.category,
            "sensitive": self.is_sensitive,
            "canonical_name": self.canonical_name,
            "rejects_conflict": self.rejects_conflict,
            "description": self.description,
        }


@dataclass(frozen=True)
class AppSettings:
    """Process-level logging and deployment identity settings."""

    log_cfg: str
    release: str
    environment: str


@dataclass(frozen=True)
class DatabaseSettings:
    """Primary PostgreSQL connection, pool, and schema settings."""

    host: str
    port: int
    user: str
    password: str
    database: str
    schema: str
    pool_min_size: int
    pool_max_size: int
    is_echo_enabled: bool


@dataclass(frozen=True)
class ClinicalDatabaseSettings:
    """Clinical terminology PostgreSQL connection and schema settings."""

    host: str
    port: int
    user: str
    password: str
    database: str
    schema: str

    def connection_kwargs(self) -> dict[str, Any]:
        """Return asyncpg connection keyword arguments for clinical lookups."""
        return {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "database": self.database,
        }


@dataclass(frozen=True)
class QueueSettings:
    """Redis broker and ARQ queue routing settings."""

    redis_address: str
    ndc_queue_name: str
    label_queue_name: str


@dataclass(frozen=True)
class ControlSettings:
    """Control-API authentication, node identity, and status callback settings."""

    control_api_token: str
    callback_token: str
    callback_url: str
    import_node_id: str | None

    @property
    def effective_callback_token(self) -> str:
        """Return the bearer token used for outbound status event callbacks."""
        return self.callback_token or self.control_api_token


@dataclass(frozen=True)
class LiveProgressSettings:
    """Live progress heartbeat, retention, and staleness settings."""

    heartbeat_seconds: float
    ttl_seconds: int
    stale_seconds: int


@dataclass(frozen=True)
class ImportSettings:
    """FDA source manifest, batching, publication mode, and job timeout settings."""

    main_rx_json_url: str
    save_per_pack: int
    ndc_publication_mode: str
    ndc_job_timeout_seconds: int
    label_job_timeout_seconds: int


@dataclass(frozen=True)
class WorkerSettings:
    """Worker launcher and Kubernetes Job manifest configuration."""

    launcher: str
    state_dir: Path
    log_dir: Path
    job_image: str
    job_namespace: str
    job_image_pull_policy: str
    job_service_account: str
    job_image_pull_secrets: tuple[str, ...]
    job_backoff_limit: int
    job_ttl_seconds: int
    job_active_deadline_seconds: int
    job_env_from_configmaps: tuple[str, ...]
    job_env_from_secrets: tuple[str, ...]
    job_cpu_request: str
    job_memory_request: str
    job_cpu_limit: str
    job_memory_limit: str
    job_pvc_name: str
    job_pvc_mount_path: str


@dataclass(frozen=True)
class LabelWorkerIdentity:
    """Runtime-injected Job identity observed by a Kubernetes Label worker."""

    job_name: str | None
    job_uid: str | None
    worker_image: str | None


@dataclass(frozen=True)
class KubernetesRuntimeSettings:
    """Platform-injected in-cluster Kubernetes API endpoint settings."""

    service_host: str
    service_port: str


@dataclass(frozen=True)
class ServiceSettings:
    """Complete typed settings snapshot for the service process."""

    app: AppSettings
    database: DatabaseSettings
    clinical_database: ClinicalDatabaseSettings
    queues: QueueSettings
    control: ControlSettings
    live_progress: LiveProgressSettings
    imports: ImportSettings
    workers: WorkerSettings
    label_worker_identity: LabelWorkerIdentity
    kubernetes_runtime: KubernetesRuntimeSettings


_ENV_CONTRACT: tuple[EnvVarSpec, ...] = (
    # Application and logging
    EnvVarSpec(
        "HLTHPRT_LOG_CFG",
        "str",
        ("api", "worker"),
        DEFAULT_LOG_CFG,
        "canonical",
        description="YAML logging config path",
    ),
    EnvVarSpec(
        "HLTHPRT_RELEASE",
        "str",
        ("api",),
        DEFAULT_RELEASE,
        "canonical",
        description="Release identifier exposed on status routes",
    ),
    EnvVarSpec(
        "HLTHPRT_ENVIRONMENT",
        "str",
        ("api", "worker", "migration"),
        "",
        "canonical",
        description="Deployment environment name",
    ),
    # Primary database
    EnvVarSpec(
        "HLTHPRT_DB_HOST",
        "str",
        ("api", "worker", "migration"),
        DEFAULT_DB_HOST,
        "canonical",
        description="Primary PostgreSQL host",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_PORT",
        "int",
        ("api", "worker", "migration"),
        DEFAULT_DB_PORT,
        "canonical",
        description="Primary PostgreSQL port",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_USER",
        "str",
        ("api", "worker", "migration"),
        DEFAULT_DB_USER,
        "canonical",
        description="Primary PostgreSQL user",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_PASSWORD",
        "str",
        ("api", "worker", "migration"),
        DEFAULT_DB_PASSWORD,
        "canonical",
        is_sensitive=True,
        description="Primary PostgreSQL password",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_DATABASE",
        "str",
        ("api", "worker", "migration"),
        DEFAULT_DB_DATABASE,
        "canonical",
        description="Primary PostgreSQL database name",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_SCHEMA",
        "str",
        ("api", "worker", "migration"),
        DEFAULT_DB_SCHEMA,
        "canonical",
        description="Primary PostgreSQL schema name",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_POOL_MIN_SIZE",
        "int",
        ("api", "worker"),
        DEFAULT_DB_POOL_MIN_SIZE,
        "canonical",
        description="Minimum async SQLAlchemy pool size",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_POOL_MAX_SIZE",
        "int",
        ("api", "worker"),
        DEFAULT_DB_POOL_MAX_SIZE,
        "canonical",
        description="Maximum async SQLAlchemy pool size",
    ),
    EnvVarSpec(
        "HLTHPRT_DB_ECHO",
        "bool",
        ("api", "worker"),
        False,
        "canonical",
        description="Enable SQLAlchemy SQL echo logging",
    ),
    # Clinical reference database
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_HOST",
        "str",
        ("worker",),
        None,
        "canonical",
        description="Clinical reference PostgreSQL host override",
    ),
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_PORT",
        "int",
        ("worker",),
        DEFAULT_CLINICAL_DB_PORT,
        "canonical",
        description="Clinical reference PostgreSQL port",
    ),
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_USER",
        "str",
        ("worker",),
        None,
        "canonical",
        description="Clinical reference PostgreSQL user override",
    ),
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_PASSWORD",
        "str",
        ("worker",),
        None,
        "canonical",
        is_sensitive=True,
        description="Clinical reference PostgreSQL password override",
    ),
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_DATABASE",
        "str",
        ("worker",),
        None,
        "canonical",
        description="Clinical reference PostgreSQL database override",
    ),
    EnvVarSpec(
        "HLTHPRT_CLINICAL_DB_SCHEMA",
        "str",
        ("worker",),
        DEFAULT_CLINICAL_DB_SCHEMA,
        "canonical",
        description="Clinical reference PostgreSQL schema",
    ),
    # Redis and ARQ queues
    EnvVarSpec(
        "HLTHPRT_REDIS_ADDRESS",
        "str",
        ("api", "worker"),
        DEFAULT_REDIS_ADDRESS,
        "canonical",
        is_sensitive=True,
        description="Redis connection DSN",
    ),
    EnvVarSpec(
        "HLTHPRT_ARQ_QUEUE_NDC",
        "str",
        ("api", "worker"),
        DEFAULT_NDC_QUEUE_NAME,
        "canonical",
        description="ARQ queue name for NDC imports",
    ),
    EnvVarSpec(
        "HLTHPRT_ARQ_QUEUE_LABEL",
        "str",
        ("api", "worker"),
        DEFAULT_LABEL_QUEUE_NAME,
        "canonical",
        description="ARQ queue name for Label imports",
    ),
    # Control plane and live progress
    EnvVarSpec(
        "HLTHPRT_CONTROL_API_TOKEN",
        "str",
        ("api", "worker"),
        "",
        "canonical",
        is_sensitive=True,
        description="Bearer token protecting /control/v1 routes",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_CONTROL_TOKEN",
        "str",
        ("api", "worker"),
        "",
        "canonical",
        is_sensitive=True,
        description="Bearer token for outbound run status callbacks",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_CONTROL_URL",
        "str",
        ("api", "worker"),
        "",
        "canonical",
        description="Optional base URL for outbound run status callbacks",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_NODE_ID",
        "str",
        ("api", "worker"),
        "",
        "canonical",
        description="Logical worker node identifier",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_LIVE_PROGRESS_HEARTBEAT_SECONDS",
        "float",
        ("worker",),
        DEFAULT_LIVE_PROGRESS_HEARTBEAT_SECONDS,
        "canonical",
        description="Interval between live-progress heartbeats",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_LIVE_PROGRESS_TTL_SECONDS",
        "int",
        ("worker",),
        DEFAULT_LIVE_PROGRESS_TTL_SECONDS,
        "canonical",
        description="Redis TTL for live-progress keys",
    ),
    EnvVarSpec(
        "HLTHPRT_IMPORT_LIVE_PROGRESS_STALE_SECONDS",
        "int",
        ("api", "worker"),
        DEFAULT_LIVE_PROGRESS_STALE_SECONDS,
        "canonical",
        description="Maximum age before live progress is treated as stale",
    ),
    # Import execution and publication
    EnvVarSpec(
        "HLTHPRT_MAIN_RX_JSON_URL",
        "str",
        ("worker",),
        DEFAULT_MAIN_RX_JSON_URL,
        "canonical",
        description="OpenFDA download catalog JSON URL",
    ),
    EnvVarSpec(
        "HLTHPRT_SAVE_PER_PACK",
        "int",
        ("worker",),
        DEFAULT_SAVE_PER_PACK,
        "canonical",
        description="Source records buffered per save batch",
    ),
    EnvVarSpec(
        "HLTHPRT_NDC_PUBLICATION_MODE",
        "str",
        ("worker",),
        DEFAULT_NDC_PUBLICATION_MODE,
        "canonical",
        description="NDC publication mode (direct or handoff)",
    ),
    EnvVarSpec(
        "HLTHPRT_NDC_JOB_TIMEOUT_SECONDS",
        "int",
        ("worker",),
        DEFAULT_JOB_TIMEOUT_SECONDS,
        "canonical",
        description="ARQ job timeout for NDC worker",
    ),
    EnvVarSpec(
        "HLTHPRT_LABEL_JOB_TIMEOUT_SECONDS",
        "int",
        ("worker",),
        DEFAULT_JOB_TIMEOUT_SECONDS,
        "canonical",
        description="ARQ job timeout for Label worker",
    ),
    # Worker launcher and Kubernetes Job manifest
    EnvVarSpec(
        "HLTHPRT_WORKER_LAUNCHER",
        "str",
        ("api", "worker"),
        DEFAULT_WORKER_LAUNCHER,
        "canonical",
        description="Worker launch backend (process or kubernetes)",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_STATE_DIR",
        "str",
        ("api",),
        DEFAULT_WORKER_STATE_DIR,
        "canonical",
        description="PID state directory for local process workers",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_LOG_DIR",
        "str",
        ("api",),
        DEFAULT_WORKER_LOG_DIR,
        "canonical",
        description="Log directory for local process workers",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_IMAGE",
        "str",
        ("api", "worker"),
        "",
        "canonical",
        description="Container image used for Kubernetes worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_NAMESPACE",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes namespace override for worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_IMAGE_PULL_POLICY",
        "str",
        ("api",),
        DEFAULT_WORKER_JOB_IMAGE_PULL_POLICY,
        "canonical",
        description="Kubernetes imagePullPolicy for worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_SERVICE_ACCOUNT",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes serviceAccountName for worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_IMAGE_PULL_SECRET",
        "str",
        ("api",),
        "",
        "canonical",
        description="Comma-separated imagePullSecrets for worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_BACKOFF_LIMIT",
        "int",
        ("api",),
        DEFAULT_WORKER_JOB_BACKOFF_LIMIT,
        "canonical",
        description="Kubernetes Job backoffLimit",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_TTL_SECONDS",
        "int",
        ("api",),
        DEFAULT_WORKER_JOB_TTL_SECONDS,
        "canonical",
        description="Kubernetes Job ttlSecondsAfterFinished",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS",
        "int",
        ("api",),
        DEFAULT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS,
        "canonical",
        description="Optional Kubernetes Job activeDeadlineSeconds",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_ENV_FROM_CONFIGMAP",
        "str",
        ("api",),
        "",
        "canonical",
        description="Comma-separated ConfigMap names for worker Job envFrom",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_ENV_FROM_SECRET",
        "str",
        ("api",),
        "",
        "canonical",
        description="Comma-separated Secret names for worker Job envFrom",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_CPU_REQUEST",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes worker container CPU request",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_MEMORY_REQUEST",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes worker container memory request",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_CPU_LIMIT",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes worker container CPU limit",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_MEMORY_LIMIT",
        "str",
        ("api",),
        "",
        "canonical",
        description="Kubernetes worker container memory limit",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_PVC_NAME",
        "str",
        ("api",),
        "",
        "canonical",
        description="Optional PVC claim name for worker Jobs",
    ),
    EnvVarSpec(
        "HLTHPRT_WORKER_JOB_PVC_MOUNT_PATH",
        "str",
        ("api",),
        "",
        "canonical",
        description="Optional PVC mount path for worker Jobs",
    ),
    # Transition aliases
    EnvVarSpec(
        "DB_HOST",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_DB_HOST",
        description="Transition alias for HLTHPRT_DB_HOST",
    ),
    EnvVarSpec(
        "DB_PORT",
        "int",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_DB_PORT",
        description="Transition alias for HLTHPRT_DB_PORT",
    ),
    EnvVarSpec(
        "DB_USER",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_DB_USER",
        description="Transition alias for HLTHPRT_DB_USER",
    ),
    EnvVarSpec(
        "DB_PASSWORD",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        is_sensitive=True,
        canonical_name="HLTHPRT_DB_PASSWORD",
        description="Transition alias for HLTHPRT_DB_PASSWORD",
    ),
    EnvVarSpec(
        "DB_DATABASE",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_DB_DATABASE",
        description="Transition alias for HLTHPRT_DB_DATABASE",
    ),
    EnvVarSpec(
        "DB_SCHEMA",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_DB_SCHEMA",
        rejects_conflict=True,
        description="Transition alias for HLTHPRT_DB_SCHEMA",
    ),
    EnvVarSpec(
        "ENVIRONMENT",
        "str",
        ("api", "worker", "migration"),
        None,
        "alias",
        canonical_name="HLTHPRT_ENVIRONMENT",
        description="Transition alias for HLTHPRT_ENVIRONMENT",
    ),
    EnvVarSpec(
        "REDIS_URL",
        "str",
        ("api", "worker"),
        None,
        "alias",
        is_sensitive=True,
        canonical_name="HLTHPRT_REDIS_ADDRESS",
        description="Transition alias for HLTHPRT_REDIS_ADDRESS",
    ),
    EnvVarSpec(
        "SAVE_PER_PACK",
        "int",
        ("worker",),
        None,
        "alias",
        canonical_name="HLTHPRT_SAVE_PER_PACK",
        rejects_conflict=True,
        description="Transition alias for HLTHPRT_SAVE_PER_PACK",
    ),
    # Internal runtime-injected and platform variables
    EnvVarSpec(
        "HLTHPRT_LABEL_WORKER_JOB_NAME",
        "str",
        ("worker",),
        None,
        "internal_runtime_injected",
        description="Downward-API Kubernetes Job name injected into Label workers",
    ),
    EnvVarSpec(
        "HLTHPRT_LABEL_WORKER_JOB_UID",
        "str",
        ("worker",),
        None,
        "internal_runtime_injected",
        description="Downward-API Kubernetes Job UID injected into Label workers",
    ),
    EnvVarSpec(
        "KUBERNETES_SERVICE_HOST",
        "str",
        ("api",),
        "",
        "internal_runtime_injected",
        description="In-cluster Kubernetes API host injected by Kubernetes",
    ),
    EnvVarSpec(
        "KUBERNETES_SERVICE_PORT",
        "str",
        ("api",),
        DEFAULT_KUBERNETES_SERVICE_PORT,
        "internal_runtime_injected",
        description="In-cluster Kubernetes API port injected by Kubernetes",
    ),
)


def env_contract() -> tuple[EnvVarSpec, ...]:
    """Return the complete ordered environment variable contract."""
    return _ENV_CONTRACT


def env_contract_dicts() -> list[dict[str, Any]]:
    """Return the environment contract serialized as JSON-safe dictionaries."""
    return [spec.as_dict() for spec in _ENV_CONTRACT]


def _env_mapping(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _first_non_empty(env_map: Mapping[str, str], *names: str, default: str = "") -> str:
    for env_name in names:
        raw_setting = env_map.get(env_name)
        if raw_setting:
            return raw_setting
    return default


def _split_csv(raw_setting: str) -> tuple[str, ...]:
    return tuple(entry.strip() for entry in raw_setting.split(",") if entry.strip())


def _is_truthy(raw_setting: str | None, *, default: bool = False) -> bool:
    if raw_setting is None:
        return default
    return raw_setting.strip().lower() in _TRUTHY_VALUES


def resolve_log_cfg(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the logging YAML path from HLTHPRT_LOG_CFG."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_LOG_CFG", default=DEFAULT_LOG_CFG)


def resolve_environment(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the active deployment environment with HLTHPRT_ENVIRONMENT canonical."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_ENVIRONMENT", "ENVIRONMENT", default="")


def resolve_db_schema(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the PostgreSQL schema, rejecting conflicting HLTHPRT_DB_SCHEMA and DB_SCHEMA."""
    env_map = _env_mapping(environ)
    canonical = str(env_map.get("HLTHPRT_DB_SCHEMA") or "").strip()
    alias = str(env_map.get("DB_SCHEMA") or "").strip()
    if canonical and alias and canonical != alias:
        raise ValueError(
            f"Conflicting schema settings: HLTHPRT_DB_SCHEMA={canonical!r} disagrees with DB_SCHEMA={alias!r}"
        )
    resolved = canonical or alias or DEFAULT_DB_SCHEMA
    if not _SCHEMA_IDENTIFIER_RE.fullmatch(resolved) or len(resolved.encode("utf-8")) > 63:
        raise ValueError("Database schema identifier is invalid")
    return resolved


def resolve_save_per_pack(environ: Mapping[str, str] | None = None) -> int:
    """Resolve the batch size, rejecting conflicting HLTHPRT_SAVE_PER_PACK and SAVE_PER_PACK."""
    env_map = _env_mapping(environ)
    canonical_raw = str(env_map.get("HLTHPRT_SAVE_PER_PACK") or "").strip()
    alias_raw = str(env_map.get("SAVE_PER_PACK") or "").strip()
    canonical_val = int(canonical_raw) if canonical_raw else None
    alias_val = int(alias_raw) if alias_raw else None
    if canonical_val is not None and alias_val is not None and canonical_val != alias_val:
        raise ValueError(
            f"Conflicting batch size settings: HLTHPRT_SAVE_PER_PACK={canonical_val} disagrees with "
            f"SAVE_PER_PACK={alias_val}"
        )
    if canonical_val is not None:
        return canonical_val
    if alias_val is not None:
        return alias_val
    return DEFAULT_SAVE_PER_PACK


def resolve_main_rx_json_url(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the OpenFDA download catalog URL with a safe public default."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_MAIN_RX_JSON_URL", default=DEFAULT_MAIN_RX_JSON_URL).strip()


def resolve_redis_address(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the Redis DSN with HLTHPRT_REDIS_ADDRESS canonical and REDIS_URL fallback."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_REDIS_ADDRESS", "REDIS_URL", default=DEFAULT_REDIS_ADDRESS)


def resolve_ndc_queue_name(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the canonical ARQ queue name for NDC imports."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_ARQ_QUEUE_NDC", default=DEFAULT_NDC_QUEUE_NAME)


def resolve_label_queue_name(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the canonical ARQ queue name for Label imports."""
    env_map = _env_mapping(environ)
    return _first_non_empty(env_map, "HLTHPRT_ARQ_QUEUE_LABEL", default=DEFAULT_LABEL_QUEUE_NAME)


def resolve_ndc_publication_mode(environ: Mapping[str, str] | None = None) -> str:
    """Resolve and validate trusted worker NDC publication mode."""
    env_map = _env_mapping(environ)
    mode = env_map.get("HLTHPRT_NDC_PUBLICATION_MODE", DEFAULT_NDC_PUBLICATION_MODE)
    if mode not in {"direct", "handoff"}:
        raise ValueError("HLTHPRT_NDC_PUBLICATION_MODE must be direct or handoff")
    return mode


def resolve_ndc_job_timeout_seconds(environ: Mapping[str, str] | None = None) -> int:
    """Resolve the ARQ timeout in seconds for the NDC worker."""
    env_map = _env_mapping(environ)
    return int(env_map.get("HLTHPRT_NDC_JOB_TIMEOUT_SECONDS", str(DEFAULT_JOB_TIMEOUT_SECONDS)))


def resolve_label_job_timeout_seconds(environ: Mapping[str, str] | None = None) -> int:
    """Resolve and validate the ARQ timeout in seconds for the Label worker."""
    env_map = _env_mapping(environ)
    timeout = int(env_map.get("HLTHPRT_LABEL_JOB_TIMEOUT_SECONDS", str(DEFAULT_JOB_TIMEOUT_SECONDS)))
    if not 1 <= timeout <= 86400:
        raise ValueError("Label job timeout must be between one second and one day")
    return timeout


def load_app_settings(environ: Mapping[str, str] | None = None) -> AppSettings:
    """Load application logging, release, and environment settings."""
    env_map = _env_mapping(environ)
    return AppSettings(
        log_cfg=resolve_log_cfg(env_map),
        release=_first_non_empty(env_map, "HLTHPRT_RELEASE", default=DEFAULT_RELEASE),
        environment=resolve_environment(env_map),
    )


def load_database_settings(environ: Mapping[str, str] | None = None) -> DatabaseSettings:
    """Load primary PostgreSQL settings with unified HLTHPRT_DB_* precedence."""
    env_map = _env_mapping(environ)
    return DatabaseSettings(
        host=_first_non_empty(env_map, "HLTHPRT_DB_HOST", "DB_HOST", default=DEFAULT_DB_HOST),
        port=int(_first_non_empty(env_map, "HLTHPRT_DB_PORT", "DB_PORT", default=str(DEFAULT_DB_PORT))),
        user=_first_non_empty(env_map, "HLTHPRT_DB_USER", "DB_USER", default=DEFAULT_DB_USER),
        password=_first_non_empty(env_map, "HLTHPRT_DB_PASSWORD", "DB_PASSWORD", default=DEFAULT_DB_PASSWORD),
        database=_first_non_empty(env_map, "HLTHPRT_DB_DATABASE", "DB_DATABASE", default=DEFAULT_DB_DATABASE),
        schema=resolve_db_schema(env_map),
        pool_min_size=int(_first_non_empty(env_map, "HLTHPRT_DB_POOL_MIN_SIZE", default=str(DEFAULT_DB_POOL_MIN_SIZE))),
        pool_max_size=int(_first_non_empty(env_map, "HLTHPRT_DB_POOL_MAX_SIZE", default=str(DEFAULT_DB_POOL_MAX_SIZE))),
        is_echo_enabled=_is_truthy(env_map.get("HLTHPRT_DB_ECHO")),
    )


def load_clinical_database_settings(environ: Mapping[str, str] | None = None) -> ClinicalDatabaseSettings:
    """Load clinical terminology PostgreSQL settings with fallback to primary DB."""
    env_map = _env_mapping(environ)
    return ClinicalDatabaseSettings(
        host=_first_non_empty(
            env_map, "HLTHPRT_CLINICAL_DB_HOST", "HLTHPRT_DB_HOST", "DB_HOST", default=DEFAULT_DB_HOST
        ),
        port=int(_first_non_empty(env_map, "HLTHPRT_CLINICAL_DB_PORT", default=str(DEFAULT_CLINICAL_DB_PORT))),
        user=_first_non_empty(
            env_map, "HLTHPRT_CLINICAL_DB_USER", "HLTHPRT_DB_USER", "DB_USER", default=DEFAULT_DB_USER
        ),
        password=_first_non_empty(
            env_map, "HLTHPRT_CLINICAL_DB_PASSWORD", "HLTHPRT_DB_PASSWORD", "DB_PASSWORD", default=DEFAULT_DB_PASSWORD
        ),
        database=_first_non_empty(
            env_map,
            "HLTHPRT_CLINICAL_DB_DATABASE",
            "HLTHPRT_DB_DATABASE",
            "DB_DATABASE",
            default=DEFAULT_CLINICAL_DB_DATABASE,
        ),
        schema=_first_non_empty(env_map, "HLTHPRT_CLINICAL_DB_SCHEMA", default=DEFAULT_CLINICAL_DB_SCHEMA),
    )


def load_queue_settings(environ: Mapping[str, str] | None = None) -> QueueSettings:
    """Load Redis and ARQ queue routing settings."""
    env_map = _env_mapping(environ)
    return QueueSettings(
        redis_address=resolve_redis_address(env_map),
        ndc_queue_name=resolve_ndc_queue_name(env_map),
        label_queue_name=resolve_label_queue_name(env_map),
    )


def load_control_settings(environ: Mapping[str, str] | None = None) -> ControlSettings:
    """Load control-API auth, status callback, and node identity settings."""
    env_map = _env_mapping(environ)
    return ControlSettings(
        control_api_token=str(env_map.get("HLTHPRT_CONTROL_API_TOKEN") or "").strip(),
        callback_token=str(env_map.get("HLTHPRT_IMPORT_CONTROL_TOKEN") or "").strip(),
        callback_url=str(env_map.get("HLTHPRT_IMPORT_CONTROL_URL") or "").strip(),
        import_node_id=env_map.get("HLTHPRT_IMPORT_NODE_ID"),
    )


def load_live_progress_settings(environ: Mapping[str, str] | None = None) -> LiveProgressSettings:
    """Load Redis live-progress heartbeat, TTL, and staleness thresholds."""
    env_map = _env_mapping(environ)
    return LiveProgressSettings(
        heartbeat_seconds=float(
            env_map.get("HLTHPRT_IMPORT_LIVE_PROGRESS_HEARTBEAT_SECONDS", str(DEFAULT_LIVE_PROGRESS_HEARTBEAT_SECONDS))
        ),
        ttl_seconds=int(
            env_map.get("HLTHPRT_IMPORT_LIVE_PROGRESS_TTL_SECONDS", str(DEFAULT_LIVE_PROGRESS_TTL_SECONDS))
        ),
        stale_seconds=int(
            env_map.get("HLTHPRT_IMPORT_LIVE_PROGRESS_STALE_SECONDS", str(DEFAULT_LIVE_PROGRESS_STALE_SECONDS))
        ),
    )


def load_import_settings(environ: Mapping[str, str] | None = None) -> ImportSettings:
    """Load FDA manifest URL, batch size, publication mode, and job timeouts."""
    env_map = _env_mapping(environ)
    return ImportSettings(
        main_rx_json_url=resolve_main_rx_json_url(env_map),
        save_per_pack=resolve_save_per_pack(env_map),
        ndc_publication_mode=resolve_ndc_publication_mode(env_map),
        ndc_job_timeout_seconds=resolve_ndc_job_timeout_seconds(env_map),
        label_job_timeout_seconds=resolve_label_job_timeout_seconds(env_map),
    )


def resolve_worker_launcher(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the worker launch backend without parsing Kubernetes Job settings."""
    env_map = _env_mapping(environ)
    return env_map.get("HLTHPRT_WORKER_LAUNCHER", DEFAULT_WORKER_LAUNCHER).strip().lower()


def resolve_worker_state_dir(environ: Mapping[str, str] | None = None) -> Path:
    """Resolve the PID state directory for local process workers."""
    env_map = _env_mapping(environ)
    return Path(_first_non_empty(env_map, "HLTHPRT_WORKER_STATE_DIR", default=DEFAULT_WORKER_STATE_DIR)).resolve()


def resolve_worker_log_dir(environ: Mapping[str, str] | None = None) -> Path:
    """Resolve the log directory for local process workers."""
    env_map = _env_mapping(environ)
    return Path(_first_non_empty(env_map, "HLTHPRT_WORKER_LOG_DIR", default=DEFAULT_WORKER_LOG_DIR)).resolve()


def resolve_worker_job_image(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the configured Kubernetes worker Job container image."""
    env_map = _env_mapping(environ)
    return env_map.get("HLTHPRT_WORKER_JOB_IMAGE", "").strip()


def resolve_worker_job_namespace(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the optional Kubernetes namespace override for worker Jobs."""
    env_map = _env_mapping(environ)
    return env_map.get("HLTHPRT_WORKER_JOB_NAMESPACE", "").strip()


def load_worker_settings(environ: Mapping[str, str] | None = None) -> WorkerSettings:
    """Load worker launcher and Kubernetes Job manifest settings."""
    env_map = _env_mapping(environ)
    return WorkerSettings(
        launcher=resolve_worker_launcher(env_map),
        state_dir=resolve_worker_state_dir(env_map),
        log_dir=resolve_worker_log_dir(env_map),
        job_image=resolve_worker_job_image(env_map),
        job_namespace=resolve_worker_job_namespace(env_map),
        job_image_pull_policy=env_map.get("HLTHPRT_WORKER_JOB_IMAGE_PULL_POLICY", DEFAULT_WORKER_JOB_IMAGE_PULL_POLICY),
        job_service_account=env_map.get("HLTHPRT_WORKER_JOB_SERVICE_ACCOUNT", "").strip(),
        job_image_pull_secrets=_split_csv(env_map.get("HLTHPRT_WORKER_JOB_IMAGE_PULL_SECRET", "")),
        job_backoff_limit=int(env_map.get("HLTHPRT_WORKER_JOB_BACKOFF_LIMIT", str(DEFAULT_WORKER_JOB_BACKOFF_LIMIT))),
        job_ttl_seconds=int(env_map.get("HLTHPRT_WORKER_JOB_TTL_SECONDS", str(DEFAULT_WORKER_JOB_TTL_SECONDS))),
        job_active_deadline_seconds=int(
            env_map.get("HLTHPRT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS", str(DEFAULT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS))
            or "0"
        ),
        job_env_from_configmaps=_split_csv(env_map.get("HLTHPRT_WORKER_JOB_ENV_FROM_CONFIGMAP", "")),
        job_env_from_secrets=_split_csv(env_map.get("HLTHPRT_WORKER_JOB_ENV_FROM_SECRET", "")),
        job_cpu_request=env_map.get("HLTHPRT_WORKER_JOB_CPU_REQUEST", "").strip(),
        job_memory_request=env_map.get("HLTHPRT_WORKER_JOB_MEMORY_REQUEST", "").strip(),
        job_cpu_limit=env_map.get("HLTHPRT_WORKER_JOB_CPU_LIMIT", "").strip(),
        job_memory_limit=env_map.get("HLTHPRT_WORKER_JOB_MEMORY_LIMIT", "").strip(),
        job_pvc_name=env_map.get("HLTHPRT_WORKER_JOB_PVC_NAME", "").strip(),
        job_pvc_mount_path=env_map.get("HLTHPRT_WORKER_JOB_PVC_MOUNT_PATH", "").strip(),
    )


def load_label_worker_identity(environ: Mapping[str, str] | None = None) -> LabelWorkerIdentity:
    """Load runtime-injected Kubernetes Job identity fields for Label workers."""
    env_map = _env_mapping(environ)
    return LabelWorkerIdentity(
        job_name=env_map.get("HLTHPRT_LABEL_WORKER_JOB_NAME") or None,
        job_uid=env_map.get("HLTHPRT_LABEL_WORKER_JOB_UID") or None,
        worker_image=env_map.get("HLTHPRT_WORKER_JOB_IMAGE") or None,
    )


def load_kubernetes_runtime_settings(environ: Mapping[str, str] | None = None) -> KubernetesRuntimeSettings:
    """Load platform-injected Kubernetes in-cluster API host and port."""
    env_map = _env_mapping(environ)
    return KubernetesRuntimeSettings(
        service_host=env_map.get("KUBERNETES_SERVICE_HOST", "").strip(),
        service_port=env_map.get("KUBERNETES_SERVICE_PORT", DEFAULT_KUBERNETES_SERVICE_PORT).strip(),
    )


def load_service_settings(environ: Mapping[str, str] | None = None) -> ServiceSettings:
    """Load a complete typed snapshot of all registered service settings."""
    env_map = _env_mapping(environ)
    return ServiceSettings(
        app=load_app_settings(env_map),
        database=load_database_settings(env_map),
        clinical_database=load_clinical_database_settings(env_map),
        queues=load_queue_settings(env_map),
        control=load_control_settings(env_map),
        live_progress=load_live_progress_settings(env_map),
        imports=load_import_settings(env_map),
        workers=load_worker_settings(env_map),
        label_worker_identity=load_label_worker_identity(env_map),
        kubernetes_runtime=load_kubernetes_runtime_settings(env_map),
    )


def enable_db_echo() -> None:
    """Enable SQL echo in the process environment for debug server launches."""
    os.environ["HLTHPRT_DB_ECHO"] = "True"


def child_process_env() -> dict[str, str]:
    """Return a copy of the current process environment for local worker subprocesses."""
    return os.environ.copy()
