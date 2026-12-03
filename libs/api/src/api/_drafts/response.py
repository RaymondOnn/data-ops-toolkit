import logging

LOG = logging.getLogger(__name__)


# class ResponseHandlerConfig(Struct, kw_only=True):
#     """Configuration DTO for ResponseHandler specifications."""

#     type: ResponseType = ResponseType.JSON
#     class_path: str | None = None
#     kwargs: dict[str, Any] = field(default_factory=dict)


# class ResponseHandler(
#     ABC,
#     ClassRegistry,
#     registry_name="ResponseHandlerRegistry",
#     auto_key=True,
#     instance_cache=False,
# ):
#     @abstractmethod
#     def parse_dataframe(self, response: niquests.Response) -> pl.DataFrame:
#         """Parses a single HTTP response object into a Polars DataFrame."""
#         raise NotImplementedError

#     @abstractmethod
#     def parse_raw_payload(self, raw_payload: Any) -> pl.DataFrame:
#         """Parses raw, in-memory payloads (dict, bytes, or file paths) into a Polars DataFrame.

#         Executed inside Ray consumer workers for CPU-bound processing.
#         """
#         raise NotImplementedError

#     @abstractmethod
#     def handle(
#         self,
#         response: niquests.Response,
#         connector_context: Any = None,
#     ) -> Iterator[pl.DataFrame]:
#         raise NotImplementedError


# class JSONResponseHandler(ResponseHandler):
#     """Handles structured JSON payloads."""

#     def __init__(self, records_spec: str | dict[str, Any] | None = None):
#         selector = records_spec if isinstance(records_spec, str) else None
#         self.parser = APIParser(record_selector=selector)
#         self.records_spec = records_spec

#     def parse_dataframe(self, response: niquests.Response) -> pl.DataFrame:
#         data = response.json()
#         return self.parser.parse_to_dataframe(data)

#     def parse_raw_payload(self, raw_payload: Any) -> pl.DataFrame:
#         """Parses raw JSON dict or list directly into a Polars DataFrame."""
#         if isinstance(raw_payload, dict | list):
#             return self.parser.parse_to_dataframe(raw_payload)
#         raise TypeError(f"Expected dict or list for JSON payload, got {type(raw_payload)}")

#     def handle(
#         self,
#         response: niquests.Response,
#         connector_context: Any = None,
#     ) -> Iterator[pl.DataFrame]:
#         yield self.parse_dataframe(response)


# class FileResponseHandler(ResponseHandler):
#     """Parses HTTP responses or raw binary payloads into Polars DataFrames via disk materialization."""

#     def __init__(
#         self,
#         records_path: str | None = None,
#         download_path: str | None = None,
#         target_file_in_archive: str | None = None,
#     ):
#         self.records_path = records_path
#         self.download_path = download_path
#         self.target_file_in_archive = target_file_in_archive
#         self._parser = APIParser(record_selector=records_path)


#     # -------------------------------------------------------------------------
#     # Helper Utilities
#     # -------------------------------------------------------------------------

#     def _save_file(self, target_path: str, raw_bytes: bytes) -> str:
#         """Saves raw download bytes across local or remote storage via FileSystemClient."""
#         from file.clients.base import FileSystemClient

#         fs = FileSystemClient.get_client(target_path)
#         with fs.open(target_path, "wb") as f:
#             f.write(raw_bytes)

#         LOG.info(f"Materialized payload to: {target_path}")
#         return target_path

#     def _unarchive_disk(self, archive_path: str) -> str:
#         """Extracts archives on disk using ArchiveSession and returns extracted file path."""
#         from file.clients.base import FileSystemClient
#         from file.skills.archive import ArchiveSession

#         fs = FileSystemClient.get_client(archive_path)

#         with ArchiveSession(fs=fs, archive_path=archive_path) as session:
#             contents = session.list_contents()
#             if not contents:
#                 raise ValueError(f"Archive at '{archive_path}' contains no files.")

#             file_names = [str(PurePosixPath(c["filename"])) for c in contents]

#             target = self.target_file_in_archive or file_names[0]
#             if target not in file_names:
#                 raise FileNotFoundError(
#                     f"Target '{target}' not found in archive. Available: {file_names}"
#                 )

#             return session.extract_member(target)


#     # -------------------------------------------------------------------------
#     # Contract Implementations
#     # -------------------------------------------------------------------------

#     def parse_raw_payload(self, raw_payload):
#         if raw_payload is None:
#             return pl.DataFrame()
#         if isinstance(raw_payload, (dict, list)):
#             return self._parser.parse_to_dataframe(raw_payload)
#         if isinstance(raw_payload, bytes):
#             return self._parse_bytes(raw_payload)
#         raise TypeError(f"Unsupported payload type: {type(raw_payload)}")

#     def _parse_bytes(self, raw: bytes) -> pl.DataFrame:
#         if self.download_path:
#             path = self._save_file(self.download_path, raw)
#             return self._parse_disk(path, raw)
#         import tempfile
#         with tempfile.TemporaryDirectory(prefix="api_download_") as tmp:
#             name = f"payload_{self.target_file_in_archive}" if self.target_file_in_archive else "payload.bin"
#             path = self._save_file(str(Path(tmp) / name), raw)
#             return self._parse_disk(path, raw)

#     def _parse_disk(self, saved_path: str, raw: bytes) -> pl.DataFrame:
#         from file.formats.handler import FormatHandler
#         from file.skills.archive import ArchiveSkill
#         is_archive = ArchiveSkill.is_supported(saved_path) or raw.startswith(b"PK\x03\x04")
#         target = self._unarchive_disk(saved_path) if is_archive else saved_path
#         return FormatHandler().to_df(target).collect()

#     def parse_dataframe(self, response: niquests.Response) -> pl.DataFrame:
#         """Parses a single HTTP response object into a Polars DataFrame."""
#         if response.is_json:
#             return self.parse_raw_payload(response.json())
#         return self.parse_raw_payload(response.content)

#     def handle(
#         self,
#         response: niquests.Response,
#         connector_context: Any = None,
#     ) -> Iterator[pl.DataFrame]:
#         """Yields Polars DataFrames from an HTTP Response object."""
#         df = self.parse_dataframe(response)
#         if not df.is_empty():
#             yield df


# class StreamToFileHandler(ResponseHandler):
#     """Streams large binary payloads straight to a target disk path."""

#     def __init__(self, output_path: str, chunk_size: int = 8192):
#         self.output_path = output_path
#         self.chunk_size = chunk_size

#     def parse_dataframe(self, response: niquests.Response) -> pl.DataFrame:
#         return next(self.handle(response))

#     def parse_raw_payload(self, raw_payload: Any) -> pl.DataFrame:
#         raise NotImplementedError(
#             "StreamToFileHandler needs a live HTTP response; use handle() instead."
#         )

#     def handle(
#         self,
#         response: niquests.Response,
#         connector_context: Any = None,
#     ) -> Iterator[pl.DataFrame]:
#         with Path(self.output_path).open("wb") as f:
#             for chunk in response.iter_content(chunk_size=self.chunk_size):
#                 if chunk:
#                     f.write(chunk)

#         yield pl.DataFrame(
#             [
#                 {
#                     "status": "downloaded",
#                     "file_path": self.output_path,
#                     "bytes_written": response.headers.get("Content-Length", 0),
#                 }
#             ]
#         )
