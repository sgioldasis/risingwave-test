"""Lean Dagster code location for the reverse-ETL-only demo startup.

The full location remains available as ``orchestration.definitions`` when the
Jobotron panel or the rest of the stack is requested. Keeping this entry point
separate avoids importing dbt, Jobotron, casino, and dashboard definitions into
every reverse-ETL run worker.
"""

import os
from pathlib import Path

import yaml
from dagster import Definitions, build_defs_for_component

from .assets.reverse_etl_consumer import (
    reverse_etl_consumer_job,
    reverse_etl_delta_consumer_report,
    reverse_etl_delta_json_jdbc_sink,
    reverse_etl_delta_postgres_target,
)
from .assets.reverse_etl_drt import drt_resource
from .assets.reverse_etl_notebook_job import reverse_etl_notebook_sync_job
from .components.reverse_etl_cdf_demo import ReverseEtlCdfDemo
from .components.reverse_etl_drt_sync import ReverseEtlDrtSync

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Match orchestration.definitions: run workers need the demo's Kafka and storage
# environment, which is not all forwarded explicitly by Docker Compose.
_env_file = PROJECT_ROOT / ".env"
if _env_file.exists():
    import re

    _env_re = re.compile(
        r'^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*[=:]\s*"?(.*?)"?\s*(?:#.*)?\s*$'
    )
    with open(_env_file) as _ef:
        for _line in _ef:
            _line = _line.strip()
            if _line and not _line.startswith("#"):
                _match = _env_re.match(_line)
                if _match and _match.group(1) not in os.environ:
                    os.environ[_match.group(1)] = _match.group(2)


def _component_defs(name: str, component_type) -> Definitions:
    """Build one known YAML component without scanning the Jobotron folders."""
    path = PROJECT_ROOT / "orchestration" / "defs" / name / "defs.yaml"
    document = yaml.safe_load(path.read_text())
    component = component_type.from_attributes_dict(attributes=document["attributes"])
    return build_defs_for_component(component)


defs = Definitions.merge(
    *(
        _component_defs(f"reverse_etl_{sync}", ReverseEtlCdfDemo)
        for sync in ("avro", "cdf", "orders", "delta", "company")
    ),
    *(
        _component_defs(f"reverse_etl_{sync}_drt", ReverseEtlDrtSync)
        for sync in ("cdf", "orders", "company")
    ),
    Definitions(
        assets=[
            reverse_etl_delta_postgres_target,
            reverse_etl_delta_json_jdbc_sink,
            reverse_etl_delta_consumer_report,
        ],
        jobs=[reverse_etl_consumer_job, reverse_etl_notebook_sync_job],
        resources={"drt": drt_resource},
    ),
)
