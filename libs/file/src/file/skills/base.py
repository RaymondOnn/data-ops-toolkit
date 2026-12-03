from typing import TYPE_CHECKING, Any, ClassVar

from metaclasses.registry import ClassRegistry

if TYPE_CHECKING:
    from file.clients.base import FileSystemClient


class FileSkill(
    ClassRegistry,
    registry_name="FileSystemSkillRegistry",
    auto_key=True,
    package_paths="file.skills",
):
    """Base registry class for all file system skill mixins.

    Subclasses automatically register under 'FileSystemSkillRegistry' using
    their class name or an explicit `__key__`.
    """

    dependencies: ClassVar[tuple[str, ...]] = ()

    def __init__(self, fs: "FileSystemClient", **kwargs: Any):
        self.fs = fs

    def close(self) -> None:
        """Optional lifecycle cleanup hook."""
