from pathlib import Path

from transform.src.ingest.context import TaskResult


# Rule for all custom functions:
# context is the first parameter, and
# all remaining parameters come from configured keyword arguments.
# Avoid passing the entire step configuration dictionary.
def land_http_zip(
    url: str,
    archive_name: str,
    target_path: str,
):
    import requests

    landing_dir = Path(target_path)
    landing_dir.mkdir(parents=True, exist_ok=True)

    zip_path = landing_dir / archive_name

    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()

        with zip_path.open("wb") as file:
            for chunk in response.iter_content(chunk_size=8192):
                file.write(chunk)

    return TaskResult(values={"archive_path": str(zip_path)})


def parse_instawdb(sql_path: str) -> dict:
    """Extracts column headers and CSV delimiters per table from instawdb.sql."""
    import re
    from pathlib import Path

    # instawdb.sql is typically UTF-16 or UTF-8 with BOM; handle gracefully
    raw_bytes = Path(sql_path).read_bytes()
    text = (
        raw_bytes.decode("utf-16")
        if b"\xff\xfe" in raw_bytes[:4]
        else raw_bytes.decode("utf-8-sig")
    )

    # 1. Extract CREATE TABLE column names
    table_cols = {}
    create_pattern = re.compile(
        r"CREATE TABLE \[(\w+)\]\.\[(\w+)\]\s*\((.*?)\)\s*ON \[PRIMARY\]",
        re.DOTALL | re.IGNORECASE,
    )
    for schema, table, body in create_pattern.findall(text):
        cols = []
        for raw_line in body.splitlines():
            line = raw_line.strip()
            # Match column definitions like [SalesOrderID] [int] IDENTITY(1,1) NOT NULL,
            col_match = re.match(r"^\[(\w+)\]\s+\[", line)
            if col_match and not line.upper().startswith(
                ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK")
            ):
                cols.append(col_match.group(1))
        table_cols[f"{schema}.{table}"] = cols

    # 2. Extract BULK INSERT file mappings and custom delimiters
    configs = {}
    bulk_pattern = re.compile(
        r"BULK INSERT \[(\w+)\]\.\[(\w+)\]\s+FROM\s+'[^']*\\([^'\\]+\.csv)'\s+WITH\s*\((.*?)\);",
        re.DOTALL | re.IGNORECASE,
    )
    for schema, table, csv_file, with_clause in bulk_pattern.findall(text):
        full_name = f"{schema}.{table}"
        field_term = re.search(r"FIELDTERMINATOR\s*=\s*'([^']+)'", with_clause)
        row_term = re.search(r"ROWTERMINATOR\s*=\s*'([^']+)'", with_clause)

        cols = table_cols.get(full_name, [])
        # Build Spark DDL string (all STRING in Bronze prevents corrupt record drops)
        spark_ddl = ", ".join([f"{c} STRING" for c in cols])

        configs[full_name] = {
            "csv_file": csv_file,
            "delimiter": field_term.group(1) if field_term else "\t",
            "lineSep": (
                row_term.group(1).replace("\\n", "\n").replace("\\r", "\r") if row_term else "\n"
            ),
            "schema_ddl": spark_ddl,
        }
    return configs
