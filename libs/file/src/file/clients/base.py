import logging
import shutil
from abc import ABC, abstractmethod
from collections.abc import Generator
from contextlib import suppress
from pathlib import Path
from typing import Any

import fsspec
from file.utils import extract_archive
from metaclasses.registry import ClassRegistry
from upath import UPath

LOG = logging.getLogger(__name__)


class FileSystemClient(
    ClassRegistry,
    ABC,
    registry_name="FileSystemRegistry",
    auto_key=True,
    package_paths="file.clients",
):
    """Protocol-agnostic filesystem client for local/cloud storage.

    Wraps `fsspec` to provide a consistent interface for local, S3, Azure,
    and other cloud storage providers.
    """

    def __init__(self, url: str, **options: Any):
        self.url = url.rstrip("/")
        self.options = options or {}
        self._fs: fsspec.AbstractFileSystem | None = None

    @classmethod
    def get_client(cls, url: str, **options: Any) -> "FileSystemClient":
        """Instantiate storage client based on URL protocol scheme."""
        scheme = "local"
        if "://" in url:
            scheme = url.split("://", 1)[0].lower()
            if scheme in ("abfs", "az"):
                scheme = "azure"
        return cls.get_or_create(scheme, url=url, **options)

    @property
    @abstractmethod
    def fs(self) -> fsspec.AbstractFileSystem:
        """Underlying fsspec filesystem."""
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Protocol helpers
    # ------------------------------------------------------------------

    def _url_protocol(self) -> str | None:
        """Protocol of `self.url` (e.g. 's3', 'abfs'), or None if local."""
        proto = UPath(self.url).protocol
        return None if proto in (None, "", "file", "local") else proto

    def _is_remote(self) -> bool:
        return self._url_protocol() is not None

    @staticmethod
    def _path_protocol(path: str) -> str | None:
        """Protocol of `path`, or None if it has no `://` scheme."""
        if "://" not in path:
            return None
        return path.split("://", 1)[0]

    @staticmethod
    def _strip_file_protocol(path: str) -> str:
        return path.removeprefix("file://")

    def _fs_for(self, path: str) -> fsspec.AbstractFileSystem:
        """Pick the filesystem responsible for `path`.

        Reuses `self.fs` when the path's protocol matches the client
        (retains `self.options`, e.g. custom endpoint / credentials);
        otherwise builds a fresh one via `url_to_fs` using the protocol's
        standard credential chain.
        """
        proto = self._path_protocol(path)
        if proto is None or proto == self._url_protocol():
            return self.fs
        from fsspec.core import url_to_fs

        return url_to_fs(path)[0]

    # ------------------------------------------------------------------
    # Path resolution
    # ------------------------------------------------------------------

    def resolve(self, path: str | Path) -> str:
        """Resolve `path` to a fully-qualified URL or absolute local path.

        Rules:
          - `file://` URLs are treated as local (prefix stripped).
          - Other `scheme://` URLs are normalized via `UPath`.
          - Absolute local paths are honoured for local clients and
            re-rooted under `self.url` for remote clients.
          - `./`, `../`, `~` resolve against the caller's CWD/HOME.
          - Anything else is treated as relative to `self.url`.
        """
        path_str = self._strip_file_protocol(str(path))

        if "://" in path_str:
            return str(UPath(path_str, **self.options).resolve(strict=False))

        p = Path(path_str).expanduser()

        if path_str.startswith("/"):
            if not self._is_remote():
                return str(p.resolve(strict=False))
            return str((UPath(self.url) / path_str.lstrip("/")).resolve(strict=False))

        if path_str.startswith(("./", "../", "~")):
            return str(p.resolve(strict=False))

        return str((UPath(self.url) / path_str).resolve(strict=False))

    # ------------------------------------------------------------------
    # Basic operations
    # ------------------------------------------------------------------

    def open(self, path: str, mode: str = "rb") -> Any:
        return self.fs.open(self.resolve(path), mode=mode)

    def exists(self, path: str | Path) -> bool:
        return self.fs.exists(self.resolve(path))

    def ls(self, path: str = "", detail: bool = False) -> list[Any]:
        return self.fs.ls(self.resolve(path), detail=detail)

    def rm(self, path: str, recursive: bool = False) -> None:
        self.fs.rm(self.resolve(path), recursive=recursive)

    def close(self) -> None:
        if self._fs is None:
            return
        closer = getattr(self._fs, "close", None)
        if closer is not None:
            with suppress(Exception):
                closer()
        self._fs = None
        LOG.debug("Closed filesystem client: %s", self.url)

    # ------------------------------------------------------------------
    # Transfer (protocol-aware, cross-filesystem)
    # ------------------------------------------------------------------

    def cp(self, src: str, dst: str, recursive: bool = True, **kwargs) -> None:
        """Transfer between any two paths, regardless of protocol or client.

        Routing:
          - local  ↔ local         → shutil (fastest)
          - same remote protocol   → server-side copy on that FS
          - cross remote protocol  → fsspec.generic.rsync
          - remote ↔ local (either) → native get/put on the remote FS

        Uses `self.fs` (retaining `self.options`) when the path's protocol
        matches the client; otherwise falls back to `url_to_fs`, i.e. the
        target protocol's standard credential chain.
        """
        src = self._strip_file_protocol(src)
        dst = self._strip_file_protocol(dst)
        src_proto = self._path_protocol(src)
        dst_proto = self._path_protocol(dst)

        # local ↔ local
        if src_proto is None and dst_proto is None:
            if recursive:
                shutil.copytree(src, dst)
            else:
                shutil.copy2(src, dst)
            return

        # remote ↔ remote
        if src_proto is not None and dst_proto is not None:
            if src_proto == dst_proto:
                self._fs_for(src).cp(src, dst, recursive=recursive)
            else:
                from fsspec.generic import rsync

                rsync(src, dst, recursive=recursive)
            return

        # remote ↔ local
        if src_proto is not None:
            self._fs_for(src).get(src, dst, recursive=recursive)
        else:
            self._fs_for(dst).put(src, dst, recursive=recursive)

    def mv(self, src: str, dst: str, recursive: bool = True, **kwargs) -> None:
        """Move files/directories. Cross-protocol moves are cp + rm."""
        src = self._strip_file_protocol(src)
        dst = self._strip_file_protocol(dst)
        src_proto = self._path_protocol(src)
        dst_proto = self._path_protocol(dst)

        if src_proto != dst_proto:
            self.cp(src, dst, recursive=recursive, **kwargs)
            self.rm(src, recursive=recursive)
            return

        self._fs_for(src).mv(src, dst, recursive=recursive, **kwargs)

    # ------------------------------------------------------------------
    # Globbing
    # ------------------------------------------------------------------

    def glob(
        self,
        path: str | Path,
        pattern: str | None = None,
        recursive: bool = False,
        stream: bool = False,
    ) -> list[str] | Generator[str, None, None]:
        """Find paths matching a pattern, with options for recursion and streaming."""
        search = self._build_glob(self.resolve(path), pattern, recursive)

        def _generator() -> Generator[str, None, None]:
            if "*" not in search:
                if self.fs.exists(search) and self.fs.isfile(search):
                    yield self.fs.unstrip_protocol(search)
                return
            for p in self.fs.glob(search, recursive=recursive):
                if self.fs.isfile(p):
                    yield self.fs.unstrip_protocol(str(p))

        return _generator() if stream else list(_generator())

    @staticmethod
    def _build_glob(base: str, pattern: str | None, recursive: bool) -> str:
        if pattern:
            base = base.rstrip("/")
            leaf = pattern.lstrip("/")
            search = f"{base}/{leaf}" if base and leaf else base or leaf
        else:
            search = base

        if recursive and "/**/" not in search:
            if "/*" in search:
                search = search.replace("/*", "/**/", 1)
            else:
                search = search.rstrip("/") + "/**/*"
        return search

    # ------------------------------------------------------------------
    # Archive classification — canonical source is ArchiveSkill
    # ------------------------------------------------------------------

    def is_archive(self, path: str) -> bool:
        """True if `path` points at a tar-style archive (see ArchiveSkill)."""
        # Lazy import: archive.py imports FileSystemClient at module level.
        from file.skills.archive import ArchiveSkill

        return ArchiveSkill.is_archive(str(path))

    def is_zip(self, path: str) -> bool:
        """True if `path` points at a zip archive (see ArchiveSkill)."""
        from file.skills.archive import ArchiveSkill

        return ArchiveSkill.is_zip(str(path))

    # ------------------------------------------------------------------
    # Batching
    # ------------------------------------------------------------------

    @staticmethod
    def _pack_batches(
        files: list[tuple[str, int]],
        batch_size_bytes: int,
    ) -> list[list[str]]:
        """Greedily pack `(path, size)` pairs into batches near `batch_size_bytes`.

        Files larger than the target get their own batch; otherwise files are
        appended until the next one would overflow, then a new batch is started.
        Input is expected to be sorted largest-first.
        """
        batches: list[list[str]] = []
        batch: list[str] = []
        size = 0
        for f, s in files:
            if s > batch_size_bytes and not batch:
                batches.append([f])
            elif size + s > batch_size_bytes and batch:
                batches.append(batch)
                batch, size = [f], s
            else:
                batch.append(f)
                size += s
        if batch:
            batches.append(batch)
        return batches

    def split_by_size(
        self,
        path: str,
        pattern: str | None = None,
        batch_size_bytes: int = 1 * 1024**3,
    ) -> list[list[str]]:
        """Split files under `path` into batches near `batch_size_bytes`.

        Note: only local archives can be auto-unpacked via `extract_archive`.
        Remote archives must be extracted beforehand.
        """
        temp_dir = None
        try:
            if self.is_archive(path):
                if self._path_protocol(path) is not None:
                    raise ValueError(
                        f"split_by_size cannot unpack remote archives ({path}); "
                        "extract locally first."
                    )
                temp_dir = extract_archive(path)
                path = temp_dir

            files: list[tuple[str, int]] = []
            for f in self.fs.find(path):
                if pattern and not Path(f).match(pattern):
                    continue
                size = self.fs.size(f)
                if not size:  # None or 0 — skip missing or empty files
                    continue
                files.append((f, size))
            files.sort(key=lambda x: x[1], reverse=True)
            return self._pack_batches(files, batch_size_bytes)
        finally:
            if temp_dir:
                shutil.rmtree(temp_dir, ignore_errors=True)

    # ------------------------------------------------------------------
    # Readability probe
    # ------------------------------------------------------------------

    def is_readable(self, path: str) -> bool:
        """Check that `path` exists and is non-empty."""
        path = self.resolve(path)
        if not self.fs.exists(path):
            LOG.error("Missing file: %s", path)
            return False
        size = self.fs.size(path)
        if not size:  # None or 0
            LOG.error("Zero-byte or unreadable file: %s", path)
            return False

        if size > 5 * 1024**3:
            LOG.warning("Large file (>5GB): %s", path)
        return True
