import os
from operator import itemgetter
from typing import Dict, List, Optional, Tuple

from dlt.common.typing import TypedDict
from dlt.common.storages import LoadStorage, NormalizeStorage, PackageStorage
from dlt.common.storages.exceptions import LoadPackageNotFound
from dlt.common.storages.load_package import ParsedLoadJobFileName


class TAbortPackageInfo(TypedDict):
    """The single package to be aborted with a record and how its jobs will be processed."""

    load_id: str
    terminal_jobs: List[str]
    """retried or failed-in-flight jobs with terminal errors, will be moved to failed_jobs"""
    transient_jobs: List[str]
    """retried jobs with transient errors, will be moved to failed_jobs"""
    interrupted_jobs: List[str]
    """started jobs without a recorded outcome, will be moved to failed_jobs"""
    committed_jobs: List[str]
    """started jobs already committed to the destination, will be moved to completed_jobs"""


class TAbortPlan(TypedDict):
    """Plan of what a pipeline abort will remove and where the local state rewinds to."""

    package_to_abort: Optional[TAbortPackageInfo]
    """the oldest normalized package (the one being loaded), aborted with a record; None otherwise"""
    packages_to_delete: List[str]
    extracted_packages_to_delete: List[str]
    restore_from_load_id: str
    """oldest package being removed; local state rewinds to its start snapshot"""


def prepare_abort_packages(
    load_storage: LoadStorage,
    normalize_storage: Optional[NormalizeStorage],
    load_id: Optional[str] = None,
) -> Optional[TAbortPlan]:
    """Plans an abort of packages starting at `load_id` (the oldest pending when None), or None
    when nothing is pending. Packages older than `load_id` are left intact; `load_id` and
    everything newer, extracted packages included, are removed and the local state rewinds to
    `load_id`'s start. The oldest pending normalized package (the one being loaded) is the only
    one aborted with a record; its jobs are classified the way the loader will process them."""
    all_normalized: List[str] = []
    if load_storage.is_storage_ready():
        all_normalized = list(load_storage.normalized_packages.list_packages())
    if load_id is not None and load_id not in all_normalized:
        raise LoadPackageNotFound(load_id)

    packages = load_storage.normalized_packages
    package_to_abort: Optional[TAbortPackageInfo] = None
    packages_to_delete: List[str] = []
    target: Optional[str] = None
    if all_normalized:
        target = load_id or all_normalized[0]
        if target == all_normalized[0]:
            package_to_abort = _classify_jobs(packages, target)
            packages_to_delete = all_normalized[1:]
        else:
            # not being loaded, delete without a record together with newer packages
            packages_to_delete = all_normalized[all_normalized.index(target) :]

    all_extracted: List[str] = []
    if normalize_storage and normalize_storage.is_storage_ready():
        all_extracted = list(normalize_storage.extracted_packages.list_packages())
    # keep extracted packages older than the target, like normalized ones
    extracted_packages_to_delete = (
        all_extracted if target is None else [lid for lid in all_extracted if lid >= target]
    )

    # the restore anchor is the oldest package being removed; None means nothing is pending
    restore_from_load_id = target
    if restore_from_load_id is None and extracted_packages_to_delete:
        restore_from_load_id = min(extracted_packages_to_delete)
    if restore_from_load_id is None:
        return None

    return TAbortPlan(
        package_to_abort=package_to_abort,
        packages_to_delete=packages_to_delete,
        extracted_packages_to_delete=extracted_packages_to_delete,
        restore_from_load_id=restore_from_load_id,
    )


def execute_abort_plan(
    load_storage: LoadStorage,
    normalize_storage: Optional[NormalizeStorage],
    plan: TAbortPlan,
) -> None:
    """Deletes the packages the plan marked for deletion together with their restore snapshots."""
    # delete from the newest, a resumed abort still needs the oldest snapshots
    for load_id, packages in reversed(
        _list_packages_to_delete(load_storage, normalize_storage, plan)
    ):
        if packages.can_restore_pipeline_state(load_id):
            # a resumed abort must not restore from a partially deleted snapshot
            restore_path = os.path.join(load_id, PackageStorage.RESTORE_FOLDER)
            packages.storage.atomic_rename(restore_path, restore_path + "_deleted")
        packages.delete_package(load_id)


def _list_packages_to_delete(
    load_storage: LoadStorage,
    normalize_storage: Optional[NormalizeStorage],
    plan: TAbortPlan,
) -> List[Tuple[str, PackageStorage]]:
    """Lists load ids to delete with the storage of each package, earliest first."""
    packages = [
        (load_id, load_storage.normalized_packages) for load_id in plan["packages_to_delete"]
    ]
    if normalize_storage:
        packages += [
            (load_id, normalize_storage.extracted_packages)
            for load_id in plan["extracted_packages_to_delete"]
        ]
    return sorted(packages, key=itemgetter(0))


def load_restore_snapshots(
    load_storage: LoadStorage,
    normalize_storage: Optional[NormalizeStorage],
    plan: TAbortPlan,
) -> Tuple[Optional[str], Dict[str, Optional[str]]]:
    """Loads the state blob from before the oldest package that the plan removes and, by name, the
    schema blobs from before the oldest package that has them. Empty if the oldest package has no
    snapshot."""
    removed_packages = _list_packages_to_delete(load_storage, normalize_storage, plan)
    if package_to_abort := plan["package_to_abort"]:
        # always older than the packages to delete
        removed_packages.insert(0, (package_to_abort["load_id"], load_storage.normalized_packages))

    schema_blobs: Dict[str, Optional[str]] = {}
    oldest_load_id, oldest_packages = removed_packages[0]
    if not oldest_packages.can_restore_pipeline_state(oldest_load_id):
        return None, schema_blobs
    state_blob, _ = oldest_packages.load_pipeline_state(oldest_load_id)
    for load_id, packages in removed_packages:
        if not packages.can_restore_pipeline_state(load_id):
            continue
        if not packages.storage.has_file(_get_schema_path(load_id)):
            continue
        schema_name = packages.schema_name(load_id)
        if schema_name not in schema_blobs:
            # older dlt versions put all pipeline schemas in the snapshot
            _, snapshot_blobs = packages.load_pipeline_state(load_id)
            schema_blobs[schema_name] = snapshot_blobs.get(schema_name)
    return state_blob, schema_blobs


def _get_schema_path(load_id: str) -> str:
    return os.path.join(load_id, PackageStorage.SCHEMA_FILE_NAME)


def _classify_jobs(packages: PackageStorage, load_id: str) -> TAbortPackageInfo:
    job_info = TAbortPackageInfo(
        load_id=load_id,
        terminal_jobs=[],
        transient_jobs=[],
        interrupted_jobs=[],
        committed_jobs=[],
    )
    for job_file, folder in packages.list_retried_new_jobs(load_id):
        job_name = os.path.basename(job_file)
        if folder == "new_jobs":
            exc_type, _ = packages.get_last_job_exception(
                load_id, ParsedLoadJobFileName.parse(job_name)
            )
            job_info["terminal_jobs" if exc_type == "terminal" else "transient_jobs"].append(
                job_file
            )
        elif packages.load_pending_transition(load_id, job_name) is None:
            job_info["interrupted_jobs"].append(job_file)
        else:
            job_info["transient_jobs"].append(job_file)
    # started jobs with recorded outcomes are replayed by abort, not failed
    for job_file in packages.list_started_jobs(load_id):
        pending = packages.load_pending_transition(load_id, os.path.basename(job_file))
        if pending is None:
            continue
        if pending.state == "completed":
            job_info["committed_jobs"].append(job_file)
        elif pending.state == "failed":
            job_info["terminal_jobs"].append(job_file)
    return job_info
