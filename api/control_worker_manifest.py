"""Kubernetes Job manifest builders for import workers."""

import hashlib
from pathlib import Path
from typing import Any

from db.config import WorkerSettings, load_control_settings, load_worker_settings

_ENGINE_LABEL = "drug"
WORKER_JOB_PYTHON = "/opt/venv/bin/python"
WORKER_JOB_PVC_VOLUME_NAME = "import-workdir"


def worker_job_manifest(
    spec: Any, payload: dict[str, Any], image: str, *, previous_job_uid: str | None = None
) -> dict[str, Any]:
    """Build the Kubernetes Job manifest for one import worker."""
    settings = load_worker_settings()
    job_name = worker_job_name(spec, payload, previous_job_uid=previous_job_uid)
    run_id = str(payload.get("run_id") or "").strip()
    volumes_list = _worker_job_pvc_volumes(settings)
    labels_dict = _worker_job_labels(spec, run_id)
    container_dict = _worker_job_container(spec, payload, image, volumes_list, settings)
    pod_spec_dict = _worker_job_pod_spec(container_dict, volumes_list, settings)
    job_spec_dict = _worker_job_spec(labels_dict, pod_spec_dict, settings)
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "labels": labels_dict,
            "annotations": {
                "healthporta.com/queue": spec.queue,
                "healthporta.com/worker-class": spec.worker_class,
                "healthporta.com/importers": ",".join(spec.importers),
                "healthporta.com/run-id": run_id,
            },
        },
        "spec": job_spec_dict,
    }


def worker_job_name(spec: Any, payload: dict[str, Any], *, previous_job_uid: str | None = None) -> str:
    """Return the deterministic Kubernetes Job name for a worker request."""
    run_id = str(payload.get("run_id") or payload.get("import_id") or "adhoc").strip()
    base = _dns_safe(f"hpw-{_ENGINE_LABEL}-{spec.worker_class}-{spec.role}")
    if previous_job_uid is not None:
        replacement_seed = f"{_ENGINE_LABEL}:{spec.worker_class}:{spec.role}:{run_id}:replacement:{previous_job_uid}"
        suffix = hashlib.sha256(replacement_seed.encode("utf-8")).hexdigest()[:10]
        return f"{base[:52]}-{suffix}"[:63].rstrip("-")
    legacy_seed = f"{_ENGINE_LABEL}:{spec.worker_class}:{spec.role}:{run_id}"
    suffix = hashlib.sha1(legacy_seed.encode("utf-8")).hexdigest()[:10]
    return f"{base[:52]}-{suffix}"[:63].rstrip("-")


def worker_python() -> str:
    """Return the Python executable path used inside Kubernetes worker jobs."""
    return WORKER_JOB_PYTHON


def _worker_job_container(
    spec: Any,
    worker_request: dict[str, Any],
    image: str,
    volumes_list: list[dict[str, Any]],
    settings: WorkerSettings,
) -> dict[str, Any]:
    node_id = load_control_settings().import_node_id or ""
    env_list = [
        {"name": "HLTHPRT_WORKER_LAUNCHER", "value": "process"},
        {"name": "HLTHPRT_IMPORT_NODE_ID", "value": node_id},
    ]
    if spec.worker_class == "process.Labeling":
        env_list.extend(
            [
                {"name": "HLTHPRT_WORKER_JOB_IMAGE", "value": image},
                {
                    "name": "HLTHPRT_LABEL_WORKER_JOB_NAME",
                    "valueFrom": {"fieldRef": {"fieldPath": "metadata.labels['batch.kubernetes.io/job-name']"}},
                },
                {
                    "name": "HLTHPRT_LABEL_WORKER_JOB_UID",
                    "valueFrom": {"fieldRef": {"fieldPath": "metadata.labels['batch.kubernetes.io/controller-uid']"}},
                },
            ]
        )
    import_id = str(worker_request.get("import_id") or "").strip()
    if import_id:
        env_list.append({"name": "HLTHPRT_IMPORT_ID_OVERRIDE", "value": import_id})

    container_dict: dict[str, Any] = {
        "name": "worker",
        "image": image,
        "imagePullPolicy": settings.job_image_pull_policy,
        "workingDir": str(_repo_root()),
        "command": [worker_python(), str(_main_path()), "worker", spec.worker_class, "--burst"],
        "env": env_list,
        "securityContext": _worker_job_container_security_context(),
    }
    env_sources_list = _worker_job_env_from(settings)
    if env_sources_list:
        container_dict["envFrom"] = env_sources_list
    resources_dict = _worker_job_resources(settings)
    if resources_dict:
        container_dict["resources"] = resources_dict
    if volumes_list:
        container_dict["volumeMounts"] = [volume_pair_dict["volumeMount"] for volume_pair_dict in volumes_list]
    return container_dict


def _worker_job_pod_spec(
    container_dict: dict[str, Any],
    volumes_list: list[dict[str, Any]],
    settings: WorkerSettings,
) -> dict[str, Any]:
    pod_spec_dict: dict[str, Any] = {
        "restartPolicy": "Never",
        "automountServiceAccountToken": False,
        "securityContext": _worker_job_pod_security_context(has_pvc=bool(volumes_list)),
        "containers": [container_dict],
    }
    if volumes_list:
        pod_spec_dict["volumes"] = [volume_pair_dict["volume"] for volume_pair_dict in volumes_list]
    if settings.job_service_account:
        pod_spec_dict["serviceAccountName"] = settings.job_service_account
    if settings.job_image_pull_secrets:
        pod_spec_dict["imagePullSecrets"] = [{"name": secret_name} for secret_name in settings.job_image_pull_secrets]
    return pod_spec_dict


def _worker_job_labels(spec: Any, run_id: str) -> dict[str, str]:
    labels_dict = {
        "app.kubernetes.io/name": "healthporta-import-worker",
        "app.kubernetes.io/managed-by": "healthporta-worker-launcher",
        "healthporta.com/engine": _ENGINE_LABEL,
        "healthporta.com/worker-class-hash": _label_hash(spec.worker_class),
        "healthporta.com/role": spec.role,
    }
    if run_id:
        labels_dict["healthporta.com/run-id-hash"] = _label_hash(run_id)
    return labels_dict


def _worker_job_spec(
    labels_dict: dict[str, str], pod_spec_dict: dict[str, Any], settings: WorkerSettings
) -> dict[str, Any]:
    job_spec_dict: dict[str, Any] = {
        "backoffLimit": settings.job_backoff_limit,
        "ttlSecondsAfterFinished": settings.job_ttl_seconds,
        "template": {
            "metadata": {"labels": labels_dict},
            "spec": pod_spec_dict,
        },
    }
    if settings.job_active_deadline_seconds > 0:
        job_spec_dict["activeDeadlineSeconds"] = settings.job_active_deadline_seconds
    return job_spec_dict


def _worker_job_env_from(settings: WorkerSettings) -> list[dict[str, Any]]:
    env_sources_list: list[dict[str, Any]] = []
    for name in settings.job_env_from_configmaps:
        env_sources_list.append({"configMapRef": {"name": name}})
    for name in settings.job_env_from_secrets:
        env_sources_list.append({"secretRef": {"name": name}})
    return env_sources_list


def _worker_job_container_security_context() -> dict[str, Any]:
    return {
        "allowPrivilegeEscalation": False,
        "capabilities": {"drop": ["ALL"]},
    }


def _worker_job_pod_security_context(*, has_pvc: bool) -> dict[str, Any]:
    security_context_dict: dict[str, Any] = {
        "runAsNonRoot": True,
        "runAsUser": 65534,
        "runAsGroup": 65534,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    if has_pvc:
        security_context_dict["fsGroup"] = 65534
        security_context_dict["fsGroupChangePolicy"] = "OnRootMismatch"
    return security_context_dict


def _worker_job_resources(settings: WorkerSettings) -> dict[str, Any]:
    resource_requests_dict = {
        key: value
        for key, value in {
            "cpu": settings.job_cpu_request,
            "memory": settings.job_memory_request,
        }.items()
        if value
    }
    resource_limits_dict = {
        key: value
        for key, value in {
            "cpu": settings.job_cpu_limit,
            "memory": settings.job_memory_limit,
        }.items()
        if value
    }
    resources_dict: dict[str, Any] = {}
    if resource_requests_dict:
        resources_dict["requests"] = resource_requests_dict
    if resource_limits_dict:
        resources_dict["limits"] = resource_limits_dict
    return resources_dict


def _worker_job_pvc_volumes(settings: WorkerSettings) -> list[dict[str, Any]]:
    claim_name = settings.job_pvc_name
    mount_path = settings.job_pvc_mount_path
    if not claim_name or not mount_path:
        return []

    volume_name = WORKER_JOB_PVC_VOLUME_NAME
    return [
        {
            "volume": {
                "name": volume_name,
                "persistentVolumeClaim": {"claimName": claim_name},
            },
            "volumeMount": {
                "name": volume_name,
                "mountPath": mount_path,
            },
        }
    ]


def _label_hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:16]


def _dns_safe(value: str) -> str:
    chars = [char.lower() if char.isalnum() else "-" for char in value]
    return "-".join(part for part in "".join(chars).split("-") if part) or "worker"


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _main_path() -> Path:
    return _repo_root() / "main.py"
