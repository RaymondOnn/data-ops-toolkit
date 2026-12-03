# Decision: Thin Entry Point.
# Registration of commands and sub-apps is encapsulated in ingestion.cli.
# This file serves only as the bootstrapping layer for the Typer application.
from utils.exceptions import install_exception_hooks

from ingestion.cli import app

if __name__ == "__main__":
    install_exception_hooks()
    app()
