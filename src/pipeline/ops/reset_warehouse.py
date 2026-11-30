"""Empty the pipeline's warehouse tables (realtime.*, ops.*) before a fresh demo publish.
TRUNCATE (not DROP) keeps the schemas, tables and the read-only role's grants intact."""

from __future__ import annotations

import psycopg

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse


def main() -> None:
    url = Config().warehouse_url
    Warehouse(url).ensure_schema()
    with psycopg.connect(url) as con:
        tables = con.execute(
            "SELECT schemaname || '.' || tablename FROM pg_tables WHERE schemaname IN ('realtime', 'ops')"
        ).fetchall()
        if tables:
            con.execute("TRUNCATE " + ", ".join(t[0] for t in tables))
        con.commit()
    print(f"truncated {len(tables)} tables")


if __name__ == "__main__":
    main()
