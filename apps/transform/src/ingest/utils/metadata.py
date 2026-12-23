def get_run_id() -> str:
    import os
    from uuid import uuid4

    run_id = os.getenv("DATABRICKS_RUN_ID")

    if run_id:
        return run_id

    return str(uuid4())
