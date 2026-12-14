// Bulk inserts (raw format, typed JSONEachRow, buffered Batch) and
// ClickHouse TabSeparated escaping/parsing helpers.

import "builder";
import "httpc";
import "json";
import "strings";

pub gc struct Batch {
    table: str,
    max_rows: int,
    rows: int,
    buf: builder.Str,
}

// Insert pre-formatted bytes (JSONEachRow, TabSeparated, CSV, RowBinary, etc.)
// into `table` using `POST /?query=INSERT+INTO+<table>+FORMAT+<format>`.
pub fn insert_raw_with(
    c: Client,
    table: str,
    format: str,
    data: bytes,
    opts: QueryOptions,
    deadline: until,
) -> result[Summary, str] {
    guard let _t = check_ident(table) else |e| { return err(e); }
    guard let _f = check_ident(format) else |e| { return err(e); }
    guard let _o = check_options(opts) else |e| { return err(e); }

    let use_gzip = opts.use_gzip ?? c.config.use_gzip;
    let qp = merge_query_params(c, opts, use_gzip);
    qp["query"] = "INSERT INTO " + table + " FORMAT " + format;

    // Do not set X-ClickHouse-Format on INSERT since FORMAT is in the query.
    let hdrs: map[str]str = {};
    if len(opts.database) > 0 {
        hdrs["X-ClickHouse-Database"] = opts.database;
    }
    if len(opts.query_id) > 0 {
        hdrs["X-ClickHouse-Query-Id"] = opts.query_id;
    }
    hdrs["Content-Type"] = "application/octet-stream";

    guard let resp = do_request(c, "POST", "/", qp, hdrs, data, use_gzip, false, deadline) else |e| {
        return err(e);
    }
    let qid = httpc.header(resp, "x-clickhouse-query-id") ?? opts.query_id;
    if resp.status < 200 || resp.status >= 300 {
        let se = parse_error(
            resp.status,
            httpc.header(resp, "x-clickhouse-exception-code") ?? "",
            qid,
            to_str(resp.body),
        );
        return err(format_error(se));
    }
    return ok(parse_summary(httpc.header(resp, "x-clickhouse-summary") ?? ""));
}

pub fn insert_raw(
    c: Client,
    table: str,
    format: str,
    data: bytes,
    deadline: until,
) -> result[Summary, str] {
    return insert_raw_with(c, table, format, data, query_options(), deadline);
}

// Encode a list of structs as NDJSON and insert with FORMAT JSONEachRow.
pub fn insert_json_rows_with[T](
    c: Client,
    table: str,
    rows: [T],
    opts: QueryOptions,
    deadline: until,
) -> result[Summary, str] {
    guard let _t = check_ident(table) else |e| { return err(e); }
    if len(rows) == 0 {
        return ok(empty_summary());
    }
    let b = builder.new_str();
    for row in rows {
        b.write_line(json.encode(row));
    }
    return insert_raw_with(c, table, "JSONEachRow", to_bytes(b.finish()), opts, deadline);
}

pub fn insert_json_rows[T](
    c: Client,
    table: str,
    rows: [T],
    deadline: until,
) -> result[Summary, str] {
    return insert_json_rows_with(c, table, rows, query_options(), deadline);
}

pub fn new_batch(table: str, max_rows: int) -> result[Batch, str] {
    guard let _t = check_ident(table) else |e| { return err(e); }
    let limit = max_rows;
    if limit <= 0 {
        limit = 1000;
    }
    return ok(Batch {
        table: table,
        max_rows: limit,
        rows: 0,
        buf: builder.new_str(),
    });
}

pub fn batch_add[T](b: Batch, row: T) {
    b.buf.write_line(json.encode(row));
    b.rows += 1;
}

pub fn batch_add_json(b: Batch, json_line: str) {
    b.buf.write_line(json_line);
    b.rows += 1;
}

pub fn batch_len(b: Batch) -> int {
    return b.rows;
}

pub fn batch_should_flush(b: Batch) -> bool {
    return b.rows >= b.max_rows;
}

pub fn batch_reset(b: Batch) {
    b.buf.reset();
    b.rows = 0;
}

pub fn batch_flush_with(c: Client, b: Batch, opts: QueryOptions, deadline: until) -> result[Summary, str] {
    if b.rows == 0 {
        return ok(empty_summary());
    }
    let payload = to_bytes(b.buf.finish());
    guard let sum = insert_raw_with(c, b.table, "JSONEachRow", payload, opts, deadline) else |e| {
        return err(e);
    }
    batch_reset(b);
    return ok(sum);
}

pub fn batch_flush(c: Client, b: Batch, deadline: until) -> result[Summary, str] {
    return batch_flush_with(c, b, query_options(), deadline);
}

// Escape a string for ClickHouse TabSeparated format.
pub fn tsv_escape(s: str) -> str {
    let b = builder.new_bytes();
    let bs = to_bytes(s);
    for ch in bs {
        let v = ch as int;
        if v == 92 {
            b.write_str("\\\\");
        } else if v == 9 {
            b.write_str("\\t");
        } else if v == 10 {
            b.write_str("\\n");
        } else if v == 13 {
            b.write_str("\\r");
        } else if v == 0 {
            b.write_str("\\0");
        } else {
            b.write_byte(v);
        }
    }
    return to_str(b.finish());
}

// Unescape a ClickHouse TabSeparated field.
pub fn tsv_unescape(s: str) -> str {
    if !strings.contains(s, "\\") {
        return s;
    }
    let b = builder.new_bytes();
    let bs = to_bytes(s);
    let i = 0;
    let n = len(bs);
    while i < n {
        let v = bs[i] as int;
        if v == 92 && i + 1 < n {
            let nxt = bs[i + 1] as int;
            if nxt == 92 {
                b.write_byte(92);
                i += 2;
                continue;
            } else if nxt == 116 { // \t
                b.write_byte(9);
                i += 2;
                continue;
            } else if nxt == 110 { // \n
                b.write_byte(10);
                i += 2;
                continue;
            } else if nxt == 114 { // \r
                b.write_byte(13);
                i += 2;
                continue;
            } else if nxt == 48 { // \0
                b.write_byte(0);
                i += 2;
                continue;
            } else if nxt == 78 { // \N (NULL)
                // Keep literal \N? Caller can check raw or unescaped; emit empty?
                // Preserve as-is for unknown escapes, except \N -> empty.
                i += 2;
                continue;
            }
        }
        b.write_byte(v);
        i += 1;
    }
    return to_str(b.finish());
}

// Split a TabSeparated row into unescaped column strings.
pub fn parse_tsv_row(line: str) -> [str] {
    let raw_cols = strings.split(line, "\t");
    let out: [str] = [];
    for col in raw_cols {
        push(out, tsv_unescape(col));
    }
    return out;
}
