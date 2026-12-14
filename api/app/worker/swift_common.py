from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from openstack.exceptions import ForbiddenException, NotFoundException

logger = logging.getLogger("qonos.worker.swift_object_versioning")

MANIFEST_OBJECT_NAME = "__qonos_snapshot_manifest__"
SNAPSHOT_ROOT_PREFIX = ".qonos/snapshots"
OPERATION_SNAPSHOT = "snapshot"
OPERATION_PRUNE = "prune"
_SUPPORTED_OPERATIONS = frozenset({OPERATION_SNAPSHOT, OPERATION_PRUNE})
_POSITIVE_INT_ERR = "must be a positive integer"


def _parse_operation_value(value: Any, *, field: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"action_parameters.{field} must be a string")
    operation = value.strip().lower()
    if operation not in _SUPPORTED_OPERATIONS:
        allowed = ", ".join(sorted(_SUPPORTED_OPERATIONS))
        raise ValueError(f"action_parameters.{field} must be one of: {allowed}")
    return operation


def _positive_int_param(value: Any, *, field: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"action_parameters.{field} {_POSITIVE_INT_ERR}")
    return value


def parse_prune_thresholds(parameters: Mapping[str, Any]) -> tuple[int | None, int | None]:
    max_versions = _positive_int_param(parameters.get("max_versions"), field="max_versions")
    max_age_days = _positive_int_param(parameters.get("max_age_days"), field="max_age_days")
    if max_versions is None and max_age_days is None:
        raise ValueError(
            "prune requires action_parameters.max_versions and/or action_parameters.max_age_days"
        )
    return max_versions, max_age_days


def resolve_versioning_operation(parameters: Mapping[str, Any]) -> str:
    if "mode" in parameters:
        raise ValueError(
            "action_parameters.mode is not supported; use action_parameters.operation"
        )
    raw = parameters.get("operation")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        raise ValueError(
            "action_parameters.operation is required ('snapshot' or 'prune')"
        )
    return _parse_operation_value(raw, field="operation")


class SwiftOperationError(Exception):
    pass


def map_swift_exception(exc: Exception, *, context: str) -> Exception:
    if isinstance(exc, NotFoundException):
        return ValueError(f"{context}: container or object not found")
    if isinstance(exc, ForbiddenException):
        return PermissionError(f"{context}: permission denied")
    message = str(exc).lower()
    if "quota" in message or "entity too large" in message or "507" in message:
        return SwiftOperationError(f"{context}: quota exceeded")
    if "403" in message or "forbidden" in message or "permission denied" in message:
        return PermissionError(f"{context}: permission denied")
    if "404" in message or "not found" in message:
        return ValueError(f"{context}: container or object not found")
    return exc


def qonos_object_metadata(
    *,
    job_id: str,
    schedule_id: str,
    project_id: str,
    action_type: str,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    metadata = {
        "qonos_managed": "true",
        "qonos_action_type": action_type,
        "qonos_job_id": job_id,
        "qonos_project_id": project_id,
        "qonos_schedule_id": schedule_id,
    }
    if extra:
        metadata.update(extra)
    return metadata


def snapshot_root(*, schedule_id: str, job_id: str) -> str:
    return f"{SNAPSHOT_ROOT_PREFIX}/{schedule_id}/{job_id}"


def snapshot_manifest_name(*, schedule_id: str, job_id: str) -> str:
    return f"{snapshot_root(schedule_id=schedule_id, job_id=job_id)}/{MANIFEST_OBJECT_NAME}"


def extract_object_metadata(metadata: Any) -> dict[str, str]:
    props = metadata if isinstance(metadata, dict) else getattr(metadata, "metadata", {}) or {}
    if not isinstance(props, dict):
        return {}
    nested = props.get("metadata")
    if isinstance(nested, dict):
        props = nested
    result: dict[str, str] = {}
    for key, value in props.items():
        key_str = str(key)
        if key_str.lower().startswith("x-object-meta-"):
            key_str = key_str[len("x-object-meta-") :]
        result[key_str] = str(value)
    return result


def delete_snapshot_tree_best_effort(
    object_store: Any,
    *,
    target_container: str,
    snapshot_root: str,
) -> None:
    prefix = f"{snapshot_root}/"
    for obj in list_container_objects(object_store, target_container, prefix=prefix):
        name = str(getattr(obj, "name", "") or "")
        if not name:
            continue
        try:
            object_store.delete_object(name, container=target_container)
        except Exception:
            continue


def parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def get_container_or_raise(object_store: Any, container_name: str) -> Any:
    try:
        get_metadata = getattr(object_store, "get_container_metadata", None)
        if get_metadata is not None:
            container = get_metadata(container_name)
        else:
            container = object_store.get_container(container_name)
    except Exception as exc:
        raise map_swift_exception(exc, context=f"container '{container_name}'") from exc
    if container is None:
        raise ValueError(f"container '{container_name}' not found")
    return container


def list_container_objects(
    object_store: Any,
    container_name: str,
    *,
    prefix: str | None = None,
    all_versions: bool = False,
) -> list[Any]:
    try:
        query: dict[str, Any] = {}
        if prefix:
            query["prefix"] = prefix
        if all_versions:
            query["versions"] = True
        return list(object_store.objects(container_name, **query))
    except Exception as exc:
        raise map_swift_exception(exc, context=f"listing objects in '{container_name}'") from exc


def _container_metadata_mapping(container: Any) -> dict[str, str]:
    metadata = getattr(container, "metadata", None)
    if not isinstance(metadata, dict):
        return {}
    return {str(key).lower(): str(value) for key, value in metadata.items()}


def _container_head_headers(container: Any) -> dict[str, str]:
    raw = getattr(container, "_last_headers", None)
    if not isinstance(raw, dict):
        return {}
    return {str(key).lower(): str(value) for key, value in raw.items()}


def _is_x_versions_enabled_true(value: Any) -> bool:
    if value is True or value == 1:
        return True
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "on")
    return False


def _x_versions_enabled_from_mapping(mapping: Mapping[str, str]) -> bool:
    for key in ("x-versions-enabled", "versions-enabled"):
        if key in mapping and _is_x_versions_enabled_true(mapping[key]):
            return True
    return False


def object_versioning_enabled_on_container(container: Any) -> bool:
    if _is_x_versions_enabled_true(getattr(container, "versions_enabled", None)):
        return True
    if _x_versions_enabled_from_mapping(_container_metadata_mapping(container)):
        return True
    return _x_versions_enabled_from_mapping(_container_head_headers(container))


def ensure_object_versioning_enabled_for_prune(
    object_store: Any, container_name: str
) -> None:
    container = get_container_or_raise(object_store, container_name)
    if not object_versioning_enabled_on_container(container):
        raise ValueError(f"versioning is not enabled on container '{container_name}'")


@dataclass(frozen=True)
class StoredObjectVersion:
    name: str
    last_modified: datetime
    container: str
    version_id: str | None = None

    def key(self) -> tuple[str, str, str | None]:
        return (self.container, self.name, self.version_id)


def prune_candidates_for_object_versions(
    versions: list[StoredObjectVersion],
    *,
    max_versions: int | None,
    max_age_days: int | None,
    now: datetime,
) -> list[StoredObjectVersion]:
    if not versions:
        return []
    newest_first = sorted(versions, key=lambda item: item.last_modified, reverse=True)
    to_delete: dict[tuple[str, str, str | None], StoredObjectVersion] = {}

    if max_versions is not None:
        keep_historical = max(max_versions - 1, 0)
        for entry in newest_first[keep_historical:]:
            to_delete[entry.key()] = entry

    if max_age_days is not None:
        cutoff = now - timedelta(days=max_age_days)
        for entry in newest_first:
            if entry.last_modified < cutoff:
                to_delete[entry.key()] = entry

    return list(to_delete.values())


def list_stored_object_versions(
    object_store: Any,
    versions_container: str,
    *,
    all_versions: bool = False,
) -> list[StoredObjectVersion]:
    entries: list[StoredObjectVersion] = []
    for obj in list_container_objects(
        object_store, versions_container, all_versions=all_versions
    ):
        name = str(getattr(obj, "name", "") or "")
        if not name or name.endswith("/"):
            continue
        last_modified = parse_timestamp(getattr(obj, "last_modified", None))
        if last_modified is None:
            continue
        version_id = getattr(obj, "version_id", None)
        version_id_str = str(version_id).strip() if version_id is not None and str(version_id).strip() else None
        entries.append(
            StoredObjectVersion(
                name=name,
                last_modified=last_modified,
                container=versions_container,
                version_id=version_id_str,
            )
        )
    return entries


def delete_stored_object_version(object_store: Any, version: StoredObjectVersion) -> None:
    delete_version = getattr(object_store, "delete_object_version", None)
    if version.version_id and callable(delete_version):
        delete_version(version.name, container=version.container, version_id=version.version_id)
        return
    try:
        object_store.delete_object(
            version.name, container=version.container, version_id=version.version_id
        )
    except TypeError:
        object_store.delete_object(version.name, container=version.container)


def prune_container_object_versions(
    object_store: Any,
    container_name: str,
    *,
    max_versions: int | None,
    max_age_days: int | None,
    now: datetime | None = None,
) -> dict[str, int]:
    ensure_object_versioning_enabled_for_prune(object_store, container_name)
    stored_versions = list_stored_object_versions(
        object_store, container_name, all_versions=True
    )
    now_utc = now or datetime.now(timezone.utc)

    by_name: dict[str, list[StoredObjectVersion]] = defaultdict(list)
    for entry in stored_versions:
        by_name[entry.name].append(entry)

    candidates: list[StoredObjectVersion] = []
    for group in by_name.values():
        candidates.extend(
            prune_candidates_for_object_versions(
                group,
                max_versions=max_versions,
                max_age_days=max_age_days,
                now=now_utc,
            )
        )

    deleted = 0
    delete_failed = 0
    for version in candidates:
        try:
            delete_stored_object_version(object_store, version)
            deleted += 1
        except Exception as exc:
            delete_failed += 1
            mapped = map_swift_exception(exc, context=f"deleting version '{version.name}'")
            logger.warning(
                "swift prune decision=delete_version_failed container=%s object=%s error=%s",
                version.container,
                version.name,
                str(mapped),
            )

    return {
        "scanned_objects": len(by_name),
        "scanned_versions": len(stored_versions),
        "delete_candidates": len(candidates),
        "deleted": deleted,
        "delete_failed": delete_failed,
    }