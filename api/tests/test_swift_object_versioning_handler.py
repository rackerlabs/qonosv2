from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from openstack.exceptions import ForbiddenException, NotFoundException

from api.app.worker import swift_object_versioning_handler as swift_handler_mod
from api.app.worker.swift_common import StoredObjectVersion, prune_candidates_for_object_versions
from api.app.worker.swift_object_versioning_handler import SwiftObjectVersioningActionHandler


class _FakeObjectStore:
    def __init__(
        self,
        *,
        containers: dict[str, dict[str, str]] | None = None,
        objects: dict[tuple[str, str], dict[str, object]] | None = None,
        copy_error: Exception | None = None,
        create_container_error: Exception | None = None,
        versions_location_by_container: dict[str, str] | None = None,
        stored_versions: list[dict[str, object]] | None = None,
    ) -> None:
        self.containers = dict(containers or {})
        self._stored = dict(objects or {})
        self.versions_location_by_container = dict(versions_location_by_container or {})
        self._stored_versions = list(stored_versions or [])
        self.copy_error = copy_error
        self.create_container_error = create_container_error
        self.deleted: list[tuple[str, str, str | None]] = []
        self.uploaded: list[tuple[str, str, dict[str, str] | None]] = []
        self.copied: list[tuple[str, str, str, str]] = []

    def get_container(self, name: str):
        if name not in self.containers:
            raise NotFoundException("container not found")
        return SimpleNamespace(name=name)

    def get_container_metadata(self, container):
        name = container if isinstance(container, str) else getattr(container, "name", container)
        if name not in self.containers:
            raise NotFoundException("container not found")
        props = dict(self.containers[name])
        versions_location = self.versions_location_by_container.get(name)
        metadata = {str(key).lower(): str(value) for key, value in props.items()}
        if versions_location:
            props.setdefault("versions_location", versions_location)
            metadata.setdefault("x-versions-location", versions_location)
        last_headers = {}
        enabled = props.get("x-versions-enabled") or props.get("versions-enabled")
        if enabled is not None:
            last_headers["x-versions-enabled"] = str(enabled)
        return SimpleNamespace(
            name=name, metadata=metadata, _last_headers=last_headers, **props
        )

    def create_container(self, *, name: str):
        if self.create_container_error is not None:
            raise self.create_container_error
        self.containers.setdefault(name, {})

    def objects(self, container_name: str, **query):
        prefix = query.get("prefix")
        raw_versions = query.get("versions")
        versions_listing = raw_versions is True or raw_versions == 1 or str(
            raw_versions
        ).lower() in ("true", "1", "yes")
        container_props = self.containers.get(container_name, {})
        versions_enabled = str(container_props.get("x-versions-enabled", "")).lower() in (
            "true",
            "1",
            "yes",
        )

        if versions_listing:
            for row in self._stored_versions:
                if row.get("container") != container_name:
                    continue
                object_name = str(row.get("name") or "")
                if prefix and not object_name.startswith(str(prefix)):
                    continue
                yield SimpleNamespace(
                    name=object_name,
                    last_modified=row.get("last_modified"),
                    version_id=row.get("version_id"),
                )
            return

        for (container, object_name), payload in self._stored.items():
            if container != container_name:
                continue
            if prefix and not str(object_name).startswith(str(prefix)):
                continue
            yield SimpleNamespace(name=object_name, last_modified=payload.get("last_modified"))
        if not versions_enabled:
            for row in self._stored_versions:
                if row.get("container") != container_name:
                    continue
                object_name = str(row.get("name") or "")
                if prefix and not object_name.startswith(str(prefix)):
                    continue
                yield SimpleNamespace(
                    name=object_name,
                    last_modified=row.get("last_modified"),
                    version_id=row.get("version_id"),
                )

    def delete_object(self, name: str, *, container: str, version_id: str | None = None):
        if version_id is not None:
            self.delete_object_version(name, container=container, version_id=version_id)
            return
        key = (container, name)
        if key not in self._stored:
            raise NotFoundException("object not found")
        self.deleted.append((container, name, None))
        del self._stored[key]

    def delete_object_version(self, name: str, *, container: str, version_id: str):
        for index, row in enumerate(self._stored_versions):
            if (
                row.get("container") == container
                and row.get("name") == name
                and row.get("version_id") == version_id
            ):
                self.deleted.append((container, name, version_id))
                del self._stored_versions[index]
                return
        raise NotFoundException("version not found")

    def get_object_metadata(self, name: str, *, container: str):
        key = (container, name)
        if key not in self._stored:
            raise NotFoundException("object not found")
        metadata = self._stored[key].get("metadata") or {}
        return {"metadata": metadata}

    def copy_object(
        self,
        source_name: str,
        *,
        container: str,
        dest_container: str,
        dest_name: str,
        metadata: dict[str, str] | None = None,
    ):
        if self.copy_error is not None:
            raise self.copy_error
        source_key = (container, source_name)
        if source_key not in self._stored:
            raise NotFoundException("source object not found")
        payload = dict(self._stored[source_key])
        payload["metadata"] = dict(metadata or {})
        self._stored[(dest_container, dest_name)] = payload
        self.copied.append((container, source_name, dest_container, dest_name))

    def download_object(self, name: str, *, container: str):
        key = (container, name)
        if key not in self._stored:
            raise NotFoundException("object not found")
        return self._stored[key].get("data", b"")

    def upload_object(
        self,
        *,
        container: str,
        name: str,
        data: bytes,
        metadata: dict[str, str] | None = None,
    ):
        self._stored[(container, name)] = {"data": data, "metadata": dict(metadata or {})}
        self.uploaded.append((container, name, metadata))


class _FakeConn:
    def __init__(self, object_store: _FakeObjectStore) -> None:
        self.object_store = object_store


def _patch_conn(monkeypatch: pytest.MonkeyPatch, object_store: _FakeObjectStore) -> None:
    def _fake_connection(*_args: object, **_kwargs: object) -> _FakeConn:
        return _FakeConn(object_store)

    monkeypatch.setattr(
        swift_handler_mod,
        "build_openstack_connection",
        _fake_connection,
    )


def _job(**overrides) -> SimpleNamespace:
    defaults = {
        "id": str(uuid4()),
        "schedule_id": str(uuid4()),
        "project_id": str(uuid4()),
        "action_type": "swift_object_versioning",
        "action_parameters": {
            "container": "source",
            "operation": "snapshot",
            "target_container": "archive",
            "qonos_trust_id": str(uuid4()),
        },
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


@pytest.mark.parametrize(
    ("params", "match"),
    [
        ({"container": "src", "mode": "snapshot"}, "mode is not supported"),
        ({"container": "src", "target_container": "archive"}, "operation is required"),
        ({"container": "src", "operation": "snapshot"}, "target_container"),
        (
            {"container": "same", "operation": "snapshot", "target_container": "same"},
            "must differ",
        ),
        ({"container": "data", "operation": "prune"}, "max_versions"),
    ],
)
def test_validate_parameters_errors(params: dict[str, object], match: str) -> None:
    handler = SwiftObjectVersioningActionHandler()
    with pytest.raises(ValueError, match=match):
        handler.validate_parameters(params)


def test_validate_prune_accepts_thresholds() -> None:
    SwiftObjectVersioningActionHandler().validate_parameters(
        {"container": "data", "operation": "prune", "max_versions": 3, "max_age_days": 30}
    )


@pytest.mark.anyio
async def test_snapshot_copies_objects_and_writes_manifest(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    schedule_id = str(uuid4())
    job_id = str(uuid4())
    object_store = _FakeObjectStore(
        containers={"source": {}, "archive": {}},
        objects={
            ("source", "docs/readme.txt"): {"data": b"hello"},
            ("source", "docs/notes.txt"): {"data": b"notes"},
            ("source", "skip/other.txt"): {"data": b"skip"},
        },
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        id=job_id,
        schedule_id=schedule_id,
        action_parameters={
            "container": "source",
            "operation": "snapshot",
            "target_container": "archive",
            "object_prefix": "docs/",
            "qonos_trust_id": str(uuid4()),
        },
    )

    result = await handler.execute(job)

    assert result["operation"] == "snapshot"
    assert result["objects_copied"] == 2
    assert result["copy_failed"] == 0
    manifest_key = ("archive", f".qonos/snapshots/{schedule_id}/{job_id}/__qonos_snapshot_manifest__")
    assert manifest_key in object_store._stored
    manifest_meta = object_store._stored[manifest_key]["metadata"]
    assert manifest_meta["qonos_objects_copied"] == "2"
    assert manifest_meta["qonos_managed"] == "true"
    assert manifest_meta["qonos_snapshot_root"] == f".qonos/snapshots/{schedule_id}/{job_id}"
    assert "qonos_versioning_mode" not in manifest_meta
    for (container, name), payload in object_store._stored.items():
        if container != "archive" or name.endswith("__qonos_snapshot_manifest__"):
            continue
        assert payload.get("metadata") == {}


@pytest.mark.anyio
async def test_snapshot_container_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore()
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "missing",
            "operation": "snapshot",
            "target_container": "archive",
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(ValueError, match="not found"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_snapshot_permission_denied(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()

    class _DeniedStore(_FakeObjectStore):
        def get_container_metadata(self, name: str):
            raise ForbiddenException("forbidden")

    _patch_conn(monkeypatch, _DeniedStore())
    job = _job()

    with pytest.raises(PermissionError, match="permission denied"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_snapshot_creates_target_container(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"source": {}},
        objects={("source", "file.txt"): {"data": b"data"}},
    )
    _patch_conn(monkeypatch, object_store)
    job = _job()

    result = await handler.execute(job)

    assert "archive" in object_store.containers
    assert result["objects_copied"] == 1


@pytest.mark.anyio
async def test_snapshot_reuses_existing_manifest(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    schedule_id = str(uuid4())
    job_id = str(uuid4())
    manifest_name = f".qonos/snapshots/{schedule_id}/{job_id}/__qonos_snapshot_manifest__"
    object_store = _FakeObjectStore(
        containers={"source": {}, "archive": {}},
        objects={
            ("source", "file.txt"): {"data": b"data"},
            ("archive", manifest_name): {
                "data": b"",
                "metadata": {
                    "qonos_job_id": job_id,
                    "qonos_snapshot_root": f".qonos/snapshots/{schedule_id}/{job_id}",
                    "qonos_objects_copied": "1",
                },
            },
        },
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(id=job_id, schedule_id=schedule_id)

    result = await handler.execute(job)

    assert result["reused"] is True
    assert object_store.copied == []


@pytest.mark.anyio
async def test_snapshot_quota_exceeded(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"source": {}},
        objects={("source", "file.txt"): {"data": b"data"}},
        create_container_error=RuntimeError("507 Insufficient Storage: quota exceeded"),
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "source",
            "operation": "snapshot",
            "target_container": "archive",
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(Exception, match="quota exceeded"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_snapshot_requires_trust_context() -> None:
    handler = SwiftObjectVersioningActionHandler()
    job = _job(
        action_parameters={
            "container": "source",
            "operation": "snapshot",
            "target_container": "archive",
        }
    )

    with pytest.raises(RuntimeError, match="Missing delegated trust context"):
        await handler.execute(job)


def _version_row(
    name: str, *, days_ago: int, version_id: str, container: str = "data"
) -> dict[str, object]:
    return {
        "container": container,
        "name": name,
        "version_id": version_id,
        "last_modified": datetime.now(timezone.utc) - timedelta(days=days_ago),
    }


@pytest.mark.anyio
async def test_prune_reads_x_versions_enabled_from_head_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"data": {}},
        stored_versions=[_version_row("doc.txt", days_ago=30, version_id="v1")],
    )
    object_store.get_container_metadata = lambda _c: SimpleNamespace(
        name="data",
        metadata={},
        _last_headers={"x-versions-enabled": "true"},
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_age_days": 7,
            "qonos_trust_id": str(uuid4()),
        }
    )
    result = await handler.execute(job)
    assert result["deleted"] == 1


@pytest.mark.anyio
async def test_prune_deletes_versions_by_count_and_age(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"data": {"x-versions-enabled": "true"}},
        stored_versions=[
            _version_row("doc.txt", days_ago=1, version_id="v3"),
            _version_row("doc.txt", days_ago=4, version_id="v2"),
            _version_row("doc.txt", days_ago=30, version_id="v1"),
        ],
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_versions": 2,
            "max_age_days": 7,
            "qonos_trust_id": str(uuid4()),
        }
    )

    result = await handler.execute(job)

    assert result["operation"] == "prune"
    assert result["deleted"] == 2
    assert result["delete_failed"] == 0
    assert ("data", "doc.txt", "v1") in object_store.deleted
    assert ("data", "doc.txt", "v2") in object_store.deleted


@pytest.mark.anyio
async def test_prune_rejects_legacy_versions_location_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"data": {}, "data_versions": {}},
        versions_location_by_container={"data": "data_versions"},
        stored_versions=[
            _version_row("doc.txt", days_ago=1, version_id="v1", container="data_versions"),
        ],
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_versions": 2,
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(ValueError, match="versioning is not enabled"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_prune_rejects_suspended_versioning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(
        containers={"data": {"x-versions-enabled": "false"}},
        stored_versions=[
            _version_row("doc.txt", days_ago=1, version_id="v2"),
        ],
    )
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_versions": 2,
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(ValueError, match="versioning is not enabled"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_prune_container_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore()
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "missing",
            "operation": "prune",
            "max_versions": 2,
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(ValueError, match="not found"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_prune_versioning_not_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()
    object_store = _FakeObjectStore(containers={"data": {}})
    _patch_conn(monkeypatch, object_store)
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_versions": 2,
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(ValueError, match="versioning is not enabled"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_prune_permission_denied(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()

    class _DeniedStore(_FakeObjectStore):
        def objects(self, container_name: str, **query):
            raise ForbiddenException("forbidden")

    _patch_conn(
        monkeypatch,
        _DeniedStore(containers={"data": {"x-versions-enabled": "true"}}),
    )
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_age_days": 7,
            "qonos_trust_id": str(uuid4()),
        }
    )

    with pytest.raises(PermissionError, match="permission denied"):
        await handler.execute(job)


@pytest.mark.anyio
async def test_prune_quota_exceeded_on_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = SwiftObjectVersioningActionHandler()

    class _QuotaStore(_FakeObjectStore):
        def delete_object_version(self, name: str, *, container: str, version_id: str):
            raise RuntimeError("507 Insufficient Storage: quota exceeded")

    _patch_conn(
        monkeypatch,
        _QuotaStore(
            containers={"data": {"x-versions-enabled": "true"}},
            stored_versions=[_version_row("doc.txt", days_ago=30, version_id="v1")],
        ),
    )
    job = _job(
        action_parameters={
            "container": "data",
            "operation": "prune",
            "max_age_days": 7,
            "qonos_trust_id": str(uuid4()),
        }
    )

    result = await handler.execute(job)

    assert result["delete_candidates"] == 1
    assert result["deleted"] == 0
    assert result["delete_failed"] == 1


def test_prune_candidates_per_object() -> None:
    now = datetime.now(timezone.utc)
    versions = [
        StoredObjectVersion("doc.txt", now - timedelta(days=1), "c", "v3"),
        StoredObjectVersion("doc.txt", now - timedelta(days=5), "c", "v2"),
        StoredObjectVersion("doc.txt", now - timedelta(days=10), "c", "v1"),
    ]
    deleted = prune_candidates_for_object_versions(
        versions, max_versions=2, max_age_days=None, now=now
    )
    assert {v.version_id for v in deleted} == {"v1", "v2"}
