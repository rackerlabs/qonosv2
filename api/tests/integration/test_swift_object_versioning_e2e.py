from __future__ import annotations

from uuid import uuid4

import pytest

from api.app.worker.swift_common import MANIFEST_OBJECT_NAME
from db.src.models import JobStatus as JobStatusModel

from .fakes import SWIFT_ARCHIVE, SWIFT_SOURCE, TRUST_A
from .harness import IntegrationHarness

pytestmark = pytest.mark.integration


def _seed_versioned_source(harness: IntegrationHarness) -> str:
    sim = harness.openstack
    sim.add_swift_container(SWIFT_SOURCE)
    sim.put_swift_object(SWIFT_SOURCE, "docs/readme.txt", data=b"hello")
    sim.put_swift_object(SWIFT_SOURCE, "docs/extra.txt", data=b"extra")
    sim.put_swift_object(SWIFT_SOURCE, "skip/other.txt", data=b"skip")
    return sim.enable_swift_versioning(SWIFT_SOURCE)


async def test_e2e_swift_versioning_enable_and_snapshot(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.add_swift_container(SWIFT_ARCHIVE)

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="snapshot",
        container=SWIFT_SOURCE,
        target_container=SWIFT_ARCHIVE,
        object_prefix="docs/",
        name=f"swift-snapshot-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule)
    assert job.status == JobStatusModel.DONE

    archive_objects = {
        name
        for (container, name) in harness.openstack.swift_objects
        if container == SWIFT_ARCHIVE
    }
    assert any(name.endswith("readme.txt") for name in archive_objects)
    assert any(name.endswith("extra.txt") for name in archive_objects)
    assert not any("skip/other.txt" in name for name in archive_objects)
    assert any(MANIFEST_OBJECT_NAME in name for name in archive_objects)
    assert any(call[1] == TRUST_A for call in harness.openstack.connection_calls)


async def test_e2e_swift_snapshot_retention_enforced(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.add_swift_container(SWIFT_ARCHIVE)

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="snapshot",
        container=SWIFT_SOURCE,
        target_container=SWIFT_ARCHIVE,
        retention_policy={"type": "count", "value": 1},
        name=f"swift-snapshot-retention-{uuid4()}",
    )

    first_job = await harness.run_full_cycle(schedule)
    assert first_job.status == JobStatusModel.DONE

    manifests_after_first = [
        name
        for (container, name) in harness.openstack.swift_objects
        if container == SWIFT_ARCHIVE and name.endswith(f"/{MANIFEST_OBJECT_NAME}")
    ]
    assert len(manifests_after_first) == 1

    await harness.run_another_full_cycle(schedule["id"])

    manifests_after_second = [
        name
        for (container, name) in harness.openstack.swift_objects
        if container == SWIFT_ARCHIVE and name.endswith(f"/{MANIFEST_OBJECT_NAME}")
    ]
    assert len(manifests_after_second) == 1
    assert manifests_after_second[0] != manifests_after_first[0]
    assert harness.openstack.deleted_swift_objects


async def test_e2e_swift_snapshot_retention_age_based(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.add_swift_container(SWIFT_ARCHIVE)

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="snapshot",
        container=SWIFT_SOURCE,
        target_container=SWIFT_ARCHIVE,
        retention_policy={"type": "age", "max_age_days": 7},
        name=f"swift-snapshot-retention-age-{uuid4()}",
    )

    first_job = await harness.run_full_cycle(schedule)
    assert first_job.status == JobStatusModel.DONE

    manifests_after_first = [
        name
        for (container, name) in harness.openstack.swift_objects
        if container == SWIFT_ARCHIVE and name.endswith(f"/{MANIFEST_OBJECT_NAME}")
    ]
    assert len(manifests_after_first) == 1
    old_manifest = manifests_after_first[0]
    harness.openstack.backdate_swift_snapshot_manifest(
        SWIFT_ARCHIVE, old_manifest, age_days=20
    )

    await harness.run_another_full_cycle(schedule["id"])

    manifests_after_second = [
        name
        for (container, name) in harness.openstack.swift_objects
        if container == SWIFT_ARCHIVE and name.endswith(f"/{MANIFEST_OBJECT_NAME}")
    ]
    assert len(manifests_after_second) == 1
    assert manifests_after_second[0] != old_manifest
    assert (SWIFT_ARCHIVE, old_manifest) in harness.openstack.deleted_swift_objects


async def test_e2e_swift_prune_version_retention(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.enable_swift_x_versions_enabled(SWIFT_SOURCE)
    harness.openstack.seed_swift_historical_versions(
        versions_container=SWIFT_SOURCE,
        object_name="docs/readme.txt",
        count=4,
        ages_days=[1, 2, 3, 30],
    )
    before = len(harness.openstack.swift_stored_versions)

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="prune",
        container=SWIFT_SOURCE,
        max_versions=2,
        max_age_days=7,
        name=f"swift-prune-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule)
    assert job.status == JobStatusModel.DONE
    assert harness.openstack.deleted_swift_version_ids
    assert len(harness.openstack.swift_stored_versions) < before
    remaining = harness.openstack.swift_stored_versions_for_object(
        SWIFT_SOURCE, "docs/readme.txt"
    )
    assert len(remaining) == 1


async def test_e2e_swift_prune_versioning_not_enabled(harness: IntegrationHarness) -> None:
    harness.openstack.add_swift_container(SWIFT_SOURCE)
    harness.openstack.put_swift_object(SWIFT_SOURCE, "file.txt")
    harness.worker.cfg.worker_max_retry = 0

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="prune",
        container=SWIFT_SOURCE,
        max_versions=2,
        name=f"swift-prune-no-versioning-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule, expect_done=False)
    assert job.status == JobStatusModel.MAX_RETRIED
    assert "versioning is not enabled" in (job.error_message or "")


async def test_e2e_swift_container_not_found(harness: IntegrationHarness) -> None:
    harness.worker.cfg.worker_max_retry = 0
    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="prune",
        container="missing-container",
        max_versions=2,
        name=f"swift-missing-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule, expect_done=False)
    assert job.status == JobStatusModel.MAX_RETRIED
    assert "not found" in (job.error_message or "").lower()


async def test_e2e_swift_permission_denied(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.enable_swift_x_versions_enabled(SWIFT_SOURCE)
    harness.openstack.swift_forbidden_containers.add(SWIFT_SOURCE)
    harness.worker.cfg.worker_max_retry = 0

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="prune",
        container=SWIFT_SOURCE,
        max_age_days=7,
        name=f"swift-forbidden-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule, expect_done=False)
    assert job.status == JobStatusModel.MAX_RETRIED
    assert "permission denied" in (job.error_message or "").lower()


async def test_e2e_swift_snapshot_quota_exceeded(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.swift_create_container_quota_error = True
    harness.worker.cfg.worker_max_retry = 0

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="snapshot",
        container=SWIFT_SOURCE,
        target_container=SWIFT_ARCHIVE,
        name=f"swift-quota-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule, expect_done=False)
    assert job.status == JobStatusModel.MAX_RETRIED
    assert "quota exceeded" in (job.error_message or "").lower()


async def test_e2e_swift_prune_quota_on_delete_partial(harness: IntegrationHarness) -> None:
    _seed_versioned_source(harness)
    harness.openstack.enable_swift_x_versions_enabled(SWIFT_SOURCE)
    harness.openstack.seed_swift_historical_versions(
        versions_container=SWIFT_SOURCE,
        object_name="docs/readme.txt",
        count=2,
        ages_days=[30, 40],
    )
    harness.openstack.swift_prune_delete_quota_error = True

    profile = await harness.create_execution_profile()
    schedule = await harness.create_swift_schedule(
        execution_profile_id=profile["id"],
        operation="prune",
        container=SWIFT_SOURCE,
        max_age_days=7,
        name=f"swift-prune-quota-{uuid4()}",
    )

    job = await harness.run_full_cycle(schedule)
    assert job.status == JobStatusModel.DONE
    assert len(harness.openstack.swift_stored_versions) == 2
    assert not harness.openstack.deleted_swift_version_ids