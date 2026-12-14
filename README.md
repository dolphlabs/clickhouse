# clickhouse

A ClickHouse HTTP client for slang. It executes DDL/DML statements, runs
parameterized queries, decodes `JSONEachRow` results into typed structs,
inserts rows in bulk (`insert_json_rows`, `insert_raw`, and buffered `Batch`),
supports gzip request and response compression, parses `X-ClickHouse-Summary`
and server error codes, and fails over across multiple cluster endpoints.

Needs slang 0.3.0 or later.

```
pkg clickhouse git https://github.com/dolphlabs/clickhouse.git tag v0.1.0 dir src/clickhouse
```

```slang
import "clickhouse";
import "proc";
import "time";

gc struct Event {
    id: int,
    kind: str,
    ok: bool,
}

let r = clickhouse.from_env(proc.getenv);
guard let c = r else |e| { panic(e); }

let dl = until_of(time.mono() + 5_000_000_000);
let _ = clickhouse.ping(c, dl);
let _ = clickhouse.exec(c, "CREATE TABLE IF NOT EXISTS events (id Int64, kind String, ok Bool) ENGINE = Memory", dl);

let _ = clickhouse.insert_json_rows(c, "events", [
    Event { id: 1, kind: "click", ok: true },
    Event { id: 2, kind: "view", ok: false },
], dl);

let opts = clickhouse.query_options();
opts.params["min_id"] = "1";
let qr: result[[Event], str] = clickhouse.query_json_rows_with(
    c,
    "SELECT id, kind, ok FROM events WHERE id >= {min_id:Int64} ORDER BY id",
    opts,
    dl,
);
```

## Configuration

- `clickhouse.connect(url)` parses `http://`, `https://`, `clickhouse://` (mapped to `http://`), and `clickhouses://` (mapped to `https://`):
  `clickhouses://user:pass@host:8443/analytics?compress=1&max_execution_time=30`.
- `clickhouse.from_env(proc.getenv)` reads `CLICKHOUSE_URL`, or falls back to
  `CLICKHOUSE_HOST` (`localhost`), `CLICKHOUSE_PORT` (`8123`), `CLICKHOUSE_TLS`,
  `CLICKHOUSE_DATABASE` (`default`), `CLICKHOUSE_USER` (`default`),
  `CLICKHOUSE_PASSWORD`, and `CLICKHOUSE_COMPRESS`.
- `clickhouse.new_client(cfg)` accepts a `Config` with multiple `endpoints` for
  round-robin / failover, custom `settings`, `use_gzip`, `max_response_bytes`
  (default 64 MiB), and `ca_path`.

## Security & reliability

- **Credentials in headers, never in URLs.** `username`, `password`, and
  `database` are sent via `X-ClickHouse-User`, `X-ClickHouse-Key`, and
  `X-ClickHouse-Database` headers so secrets do not appear in access logs.
- **Server-side parameters.** `opts.params["name"] = value` sends
  `param_name=value` to ClickHouse's `{name:Type}` parameter binding.
- **Identifier validation.** `insert_raw`, `insert_json_rows`, and `new_batch`
  validate table and format identifiers (`check_ident`).
- **Bounded decompression.** Gzipped responses are decompressed with
  `max_response_bytes` (64 MiB default) to protect against decompression bombs.
- **Structured errors.** Errors include HTTP status, ClickHouse exception code,
  and query ID: `clickhouse: HTTP 404 (code 60) [query_id=...]: ...`.

`make test` runs unit and in-process mock-server tests. `make live` runs the
client against `clickhouse/clickhouse-server` in Docker. MIT licence.
