import polars as pl
from database.sql.translate import TypeTranslater
from loguru import logger

from ingestion.extras.quarantine.gate import annotate

from .base import ExtractContext

LOG = logger


def apply_schema_contract(
    df: pl.DataFrame,
    context: ExtractContext,
) -> tuple[pl.DataFrame, list[str]]:
    """Apply null-replacement and soft-casting. Annotate cast failures.

    Returns (annotated, failed_columns). The caller splits via quarantine_apply.
    Failed rows still get the cast applied, so failed columns are null in the
    quarantine frame — the reason string preserves the original value.
    """
    if df.width == 0 or not context.columns:
        return df, []

    # 1. Null replacement (unchanged)
    if context.null_if:
        string_cols = [
            c
            for c, t in zip(df.columns, df.dtypes, strict=False)
            if t in (pl.String, pl.Categorical)
        ]
        if string_cols:
            df = df.with_columns(
                [
                    pl.when(pl.col(c).is_in(context.null_if))
                    .then(None)
                    .otherwise(pl.col(c))
                    .alias(c)
                    for c in string_cols
                ]
            )

    # 2. Annotate per-column cast failures (before casting)
    failed_columns: list[str] = []
    for col in df.columns:
        if col not in context.columns:
            continue
        target = TypeTranslater.db_to_polars(context.src_connection["type"], context.columns[col])
        if df.schema[col] == target:
            continue

        is_failed = pl.col(col).is_not_null() & pl.col(col).cast(target, strict=False).is_null()
        detail = pl.concat_str(
            [
                pl.lit(f"TYPE_CAST_FAILURE_{col.upper()}: value '"),
                pl.col(col).cast(pl.Utf8).fill_null("null"),
                pl.lit(f"' is not a valid {target}"),
            ]
        )
        df = annotate(df, is_failed, detail)
        failed_columns.append(col)

    # 3. Apply casts to all rows (clean rows cast cleanly; failed rows become null)
    cast_exprs = [
        pl.col(c).cast(
            TypeTranslater.db_to_polars(context.src_connection["type"], context.columns[c]),
            strict=False,
        )
        for c in df.columns
        if c in context.columns
    ]
    if cast_exprs:
        df = df.with_columns(cast_exprs)

    return df, failed_columns
