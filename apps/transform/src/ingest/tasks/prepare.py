import shutil
from pathlib import Path
from uuid import uuid4

from ingest.context import TaskResult
from ingest.execution import TaskExecution
from ingest.utils.file import checksum, is_archive

# TO-DO: Add logging for each step (include run_idm step_id, attempt_num)
# TO-DO: Add config validation, dry-run flag


# context_path = Path(f"/Volumes/main/meta/runs/{run_id}/context.json")


def prepare(execution: TaskExecution):
    context = execution.context

    @execution.step("setup_workspace")
    def setup_workspace(base_path: Path) -> TaskResult:
        run_id = context.run_id or str(uuid4())
        run_path = base_path / run_id
        workspace_path = run_path / "workspace"

        directories = [
            workspace_path / "artifacts",
            workspace_path / "extracted",
            workspace_path / "landing",
            run_path / "logs",
        ]

        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)

        return TaskResult(
            values={
                "run_id": run_id,
                "run_path": str(run_path),
                "workspace_path": str(workspace_path),
            }
        )

    @execution.step("custom_preprocess")
    def custom_function():
        from ingest.execution import execute_step_function

        task_ctx = context.get_task(execution.task_id)
        step_config = task_ctx.steps[execution.step_id]

        return execute_step_function(
            context=context,
            step_id=execution.step_id,
            step_config=step_config,
            # builtins=BUILTIN_STEPS,
        )

    @execution.step("auto_archive_files")  # value_key="extracted_files")
    def auto_archive_files(artifact_dir: Path) -> TaskResult:
        import tarfile
        import zipfile

        def iter_members(archive: Path):
            """Yield (relative_path, open_file) for every file in an archive."""
            if zipfile.is_zipfile(archive):
                with zipfile.ZipFile(archive) as zf:
                    for m in zf.infolist():
                        if not m.is_dir():
                            yield Path(m.filename), lambda m=m: zf.open(m)
            elif tarfile.is_tarfile(archive):
                with tarfile.open(archive, "r:*") as tf:
                    for member in tf.getmembers():
                        if member.isfile():
                            source = tf.extractfile(member)
                            if source is not None:
                                yield Path(member.name), lambda s=source: s

        def safe_destination(relative: Path, archive_name: str) -> Path:
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError(f"Unsafe archive path: {relative}")
            return artifact_dir / f"{archive_name}::{relative.name}"

        extracted = []

        for archive in artifact_dir.iterdir():
            if not archive.is_file():
                continue

            for relative, open_file in iter_members(archive):
                destination = safe_destination(relative, archive.name)

                if destination.exists():
                    continue

                temp = destination.with_name(destination.name + ".tmp")
                try:
                    with open_file() as source, temp.open("wb") as target:
                        shutil.copyfileobj(source, target)
                    temp.replace(destination)
                    extracted.append(destination)
                finally:
                    temp.unlink(missing_ok=True)

        # return extracted
        return TaskResult(values={"extracted_files": [str(p) for p in extracted]})

    @execution.step("stage_data_files")  # value_key="extracted_files"
    def stage_data_files(
        artifact_dir: Path,
        landing_dir: Path,
        *,
        mode: str = "copy",
    ) -> TaskResult:  # list[Path]:
        """
        Stage data files for Auto Loader.

        mode:
            copy - keep original files in artifact_dir
            move - remove originals after successful staging
        """
        if mode not in {"copy", "move"}:
            raise ValueError("mode must be 'copy' or 'move'")

        artifact_dir = Path(artifact_dir)
        landing_dir = Path(landing_dir)

        landing_dir.mkdir(parents=True, exist_ok=True)

        staged = []

        for source in sorted(artifact_dir.iterdir()):
            if not source.is_file() or is_archive(source):
                continue

            destination = landing_dir / source.name

            if destination.exists():
                if checksum(source) != checksum(destination):
                    raise FileExistsError(f"Different file already exists at {destination}")
            else:
                temp_path = landing_dir / f".{source.name}.tmp"

                try:
                    shutil.copy2(source, temp_path)
                    temp_path.replace(destination)
                finally:
                    temp_path.unlink(missing_ok=True)

            if mode == "move":
                source.unlink()

            staged.append(destination)

        # return staged
        return TaskResult(values={"staged_files": [str(path) for path in staged]})


# pre_ingestion:
#   steps:
#     setup_workspace:
#       enabled: true
#       retry:
#         max_attempts: 3
#         delay_seconds: 5
#         backoff: 2

#     download_archive:
#       enabled: true
#       function: custom.landing.land_http_zip
#       kwargs:
#         url: https://example.com/data.zip
#         archive_name: data.zip
#         target_path: ${workspace.artifact_path}
#       retry:
#         max_attempts: 3
#         delay_seconds: 10
#         backoff: 2

#     auto_archive:
#       enabled: true
#       retry:
#         max_attempts: 2
#         delay_seconds: 5
#         backoff: 2

#     stage_data_files:
#       enabled: true
#       kwargs:
#         mode: copy
#       retry:
#         max_attempts: 3
#         delay_seconds: 5
#         backoff: 2
