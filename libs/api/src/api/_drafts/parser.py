# import logging
# from enum import StrEnum
# from typing import Any

# import jmespath
# import msgspec
# import polars as pl
# from jmespath.exceptions import JMESPathError

# LOG = logging.getLogger(__name__)

# # -----------------------------------------------------------------------------
# # Extraction Constants & Heuristics
# # -----------------------------------------------------------------------------

# # Standard JSON keys commonly used to wrap record lists across REST APIs
# RECORD_KEY_CANDIDATES: tuple[str, ...] = (
#     "data",
#     "results",
#     "items",
#     "records",
#     "value",
#     "rows",
# )

# # Keys associated with pagination, envelope metadata, or OData control tags to exclude during inference
# METADATA_KEY_EXCLUSIONS: set[str] = {
#     "meta",
#     "pagination",
#     "paging",
#     "info",
#     "page",
# }


# # -----------------------------------------------------------------------------
# # Configuration Models
# # -----------------------------------------------------------------------------


# class RecordPathType(StrEnum):
#     EXPLICIT = "explicit"
#     AUTO = "auto"
#     ROOT = "root"


# class RecordConfig(msgspec.Struct, kw_only=True):
#     """Configuration DTO for data record extraction specifications."""

#     path: str | None = None
#     type: RecordPathType = RecordPathType.AUTO


# # -----------------------------------------------------------------------------
# # Inference Engine
# # -----------------------------------------------------------------------------


# def infer_records_path(response_body: Any) -> str | None:
#     """Infers the JMESPath key targeting the primary record collection (dlt-style).

#     Inference Order:
#     1. Direct list at payload root -> Returns None (root is array).
#     2. Common top-level data array keys from RECORD_KEY_CANDIDATES.
#     3. Structural Inspection: Key containing the largest list in 1st/2nd level dict,
#        skipping metadata keys defined in METADATA_KEY_EXCLUSIONS or starting with '@'.
#     """
#     # 1. Root-level list response
#     if isinstance(response_body, list):
#         return None

#     if not isinstance(response_body, dict):
#         return None

#     # 2. Standard convention key inspection
#     for key in RECORD_KEY_CANDIDATES:
#         val = response_body.get(key)
#         if isinstance(val, list):
#             return key

#     # 3. Structural Inspection: Find key containing the largest list
#     largest_key: str | None = None
#     max_len = -1

#     for k, v in response_body.items():
#         # Exclude metadata envelope keys and control attributes (e.g., @odata tags)
#         if k.startswith("@") or k.lower() in METADATA_KEY_EXCLUSIONS:
#             continue

#         if isinstance(v, list) and len(v) > max_len:
#             max_len = len(v)
#             largest_key = k
#         elif isinstance(v, dict):
#             for sub_k, sub_v in v.items():
#                 if sub_k.startswith("@") or sub_k.lower() in METADATA_KEY_EXCLUSIONS:
#                     continue
#                 if isinstance(sub_v, list) and len(sub_v) > max_len:
#                     max_len = len(sub_v)
#                     largest_key = f"{k}.{sub_k}"

#     return largest_key


# # -----------------------------------------------------------------------------
# # API Parser Implementation
# # -----------------------------------------------------------------------------


# class APIParser:
#     """Parses raw JSON payloads into Polars DataFrames using JMESPath selectors."""

#     def __init__(self, record_selector: str | None = None):
#         self.record_selector = record_selector
#         self.compiled_expr = None

#         if record_selector:
#             try:
#                 self.compiled_expr = jmespath.compile(record_selector)
#             except JMESPathError as err:
#                 LOG.error(f"Failed to compile JMESPath expression '{record_selector}': {err}")
#                 raise

#     def parse_to_dataframe(self, data: Any) -> pl.DataFrame:
#         """Transforms JSON data (dict or list) into a Polars DataFrame.

#         Applies JMESPath evaluation if configured, handles structural edge cases
#         (scalar values, single dicts, missing keys), and returns a clean DataFrame.
#         """
#         if data is None:
#             return pl.DataFrame()

#         target_data = data

#         # 1. Evaluate JMESPath selector
#         if self.compiled_expr is not None:
#             try:
#                 target_data = self.compiled_expr.search(data)
#             except Exception as err:
#                 LOG.warning(
#                     f"JMESPath evaluation failed for selector '{self.record_selector}': {err}"
#                 )
#                 return pl.DataFrame()

#         # 2. Normalize JSON Data Shapes
#         if target_data is None:
#             return pl.DataFrame()

#         # Wrap single dictionary as a list of 1 row
#         if isinstance(target_data, dict):
#             target_data = [target_data]

#         # Handle primitive scalar outputs (e.g., JMESPath returning a single int, str, or bool)
#         if not isinstance(target_data, list):
#             target_data = [{"value": target_data}]

#         # Return empty DataFrame if the list contains no elements
#         if not target_data:
#             return pl.DataFrame()

#         # 3. Construct Polars DataFrame
#         try:
#             return pl.DataFrame(target_data)
#         except Exception as err:
#             LOG.error(f"Failed to construct Polars DataFrame from payload: {err}")
#             raise
