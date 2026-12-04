"""Create empty raw tables for pipelines that have not loaded anything yet.

dbt reads every raw source on each build, so a table that does not exist yet (for example
corporate actions before the first inbox file) would fail the whole build. Running

    python -m extractors.raw_tables

first makes sure they exist. The dbt_build DAG and the CI workflow both do this.
"""

from __future__ import annotations

import logging
import sys

from extractors import corporate_actions, financial_results
from extractors.common.warehouse import ensure_table

TABLES = [
    (financial_results.RAW_TABLE, financial_results.RAW_SCHEMA, ["symbol"]),
    (corporate_actions.RAW_TABLE, corporate_actions.RAW_SCHEMA, ["symbol"]),
]


def ensure_all() -> None:
    for table, schema, cluster in TABLES:
        ensure_table(table, schema, cluster)
        logging.getLogger(__name__).info("raw.%s ready", table)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ensure_all()
    sys.exit(0)
