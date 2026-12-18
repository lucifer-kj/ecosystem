import json
import os
import sys
import tempfile
import duckdb


def is_allowed_source(src: str) -> bool:
    if src.startswith(("http://", "https://")):
        return True
    real = os.path.realpath(src)
    return any(real.startswith(p) for p in ("/var/lib/ecosystem/", "/tmp/", "/opt/ecosystem/"))


def load_relation(con: duckdb.DuckDBPyConnection, source: str) -> None:
    lower = source.lower().split("?", 1)[0]
    if lower.endswith(".parquet"):
        rel = con.read_parquet(source)
    elif lower.endswith(".json") or lower.endswith(".ndjson") or lower.endswith(".jsonl"):
        rel = con.read_json(source)
    else:
        rel = con.read_csv(source)
    rel.create_view("data")


def main() -> None:
    raw = sys.stdin.read()
    job = json.loads(raw)
    trace_id = job.get("trace_id", "")
    source = (job.get("source") or "").strip()
    sql = (job.get("sql") or "").strip()
    inline_data = job.get("inline_data")

    tmp_path = None
    try:
        if inline_data and not source:
            fd, tmp_path = tempfile.mkstemp(suffix=".json", dir="/tmp")
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(inline_data, f)
            source = tmp_path

        if not source:
            print(json.dumps({"status": "error", "error": "source or inline_data is required"}))
            sys.exit(1)

        if not is_allowed_source(source):
            print(json.dumps({"status": "error", "error": f"source path not in allowed dirs: {source}"}))
            sys.exit(1)

        con = duckdb.connect(database=":memory:")
        load_relation(con, source)

        row_count = con.execute("SELECT COUNT(*) FROM data").fetchone()[0]
        schema_rows = con.execute("DESCRIBE data").fetchall()
        schema = [{"column": r[0], "type": r[1]} for r in schema_rows]

        if sql:
            cur = con.execute(sql)
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = [dict(zip(cols, [str(v) if v is not None else None for v in row])) for row in cur.fetchmany(25)]
        else:
            cur = con.execute("SELECT * FROM data LIMIT 5")
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = [dict(zip(cols, [str(v) if v is not None else None for v in row])) for row in cur.fetchall()]

        print(json.dumps({
            "status": "done",
            "worker": "worker-data",
            "trace_id": trace_id,
            "source": source,
            "row_count": row_count,
            "schema": schema,
            "rows": rows,
        }))
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)


if __name__ == "__main__":
    main()
