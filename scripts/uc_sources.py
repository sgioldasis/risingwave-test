"""The demo's UC source tables: the FQNs and their abfss locations, read
straight from UC (which owns them) with the sync's service principal.

Extracted from the retired Delta-federation setup (2026-12-12): the demo's
StarRocks read path is the databricks_uc catalog — UniForm's Iceberg REST over
UC — so the HMS shim and the delta_federation catalog it served are gone.
"""

from __future__ import annotations

import os

SYNC_LABELS = ("avro", "cdf", "orders", "delta", "company")
SOURCES = [f"de_dev.sr_poc_vented_test2.reverse_etl_{label}_source" for label in SYNC_LABELS]
DEFAULT_SOURCE_FQN = "de_dev.sr_poc_vented_test2.reverse_etl_delta_source"
SOURCE_TABLE = "reverse_etl_delta_source"


def load_env(path: str = ".env") -> dict[str, str]:
    """The repo's .env (KEY=value) into a dict, with the literal quotes the
    values carry stripped. Existing process env wins, like the demo assets."""
    env: dict[str, str] = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            os.environ.setdefault(key, value.strip("'\""))
            env[key] = os.environ[key]
    return env


def _workspace_client():
    """A WorkspaceClient as the sync's service principal (the same auth the
    demo container uses — the wheel's helpers reading the canonical secrets,
    with the wheel's alias names derived from them, as definitions.py does)."""
    from kaizen_dagster_jobotron.components.jobotron.source.authentication import (
        open_workspace_client,
        read_credentials,
    )

    # The wheel's aliases (see orchestration/definitions.py): derive from the
    # canonical secrets.
    for _alias, _canonical in (
        ("MULTI_WORKSPACE_ARM_TENANT_ID", "DATABRICKS_AZURE_TENANT_ID"),
        ("MULTI_WORKSPACE_ARM_CLIENT_ID", "DATABRICKS_AZURE_CLIENT_ID"),
        ("MULTI_WORKSPACE_ARM_CLIENT_SECRET", "DATABRICKS_AZURE_CLIENT_SECRET"),
    ):
        if _canonical in os.environ:
            os.environ.setdefault(_alias, os.environ[_canonical])

    return open_workspace_client(os.environ["DBT_DATABRICKS_HOST"], read_credentials(os.environ))


def table_location(client, fqn: str = DEFAULT_SOURCE_FQN) -> str:
    """A source table's abfss location, straight from UC (which owns it)."""
    location = client.tables.get(fqn).storage_location or ""
    if not location.startswith("abfss://"):
        raise RuntimeError(f"{fqn}: no abfss storage_location ({location!r})")
    return location
