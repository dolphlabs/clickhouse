// ClickHouse query execution: ping, exec, raw queries, typed JSONEachRow
// decoding, scalar queries, parameterized queries, and server version.

import "httpc";
import "json";
import "strings";

pub gc struct QueryOptions {
    query_id: str,
    database: str,
    format: str,
    params: map[str]str,
    settings: map[str]str,
    session_id: str,
    use_gzip: opt[bool],
}

pub gc struct QueryResult {
    body: bytes,
    query_id: str,
    summary: Summary,
    status: int,
}

pub fn query_options() -> QueryOptions {
    let empty_params: map[str]str = {};
    let empty_settings: map[str]str = {};
    return QueryOptions {
        query_id: "",
        database: "",
        format: "",
        params: empty_params,
        settings: empty_settings,
        session_id: "",
        use_gzip: none,
    };
}

fn check_options(opts: QueryOptions) -> result[bool, str] {
    if has_crlf(opts.query_id) || has_crlf(opts.database) || has_crlf(opts.format) || has_crlf(opts.session_id) {
        return err("clickhouse: query option contains CR or LF");
    }
    for k, v in opts.params {
        if len(k) == 0 || has_crlf(k) {
            return err("clickhouse: invalid parameter name");
        }
        let _ = v;
    }
    for k, v in opts.settings {
        if len(k) == 0 || has_crlf(k) || has_crlf(v) {
            return err("clickhouse: invalid setting");
        }
    }
    return ok(true);
}

fn merge_query_params(c: Client, opts: QueryOptions, use_gzip: bool) -> map[str]str {
    let qp: map[str]str = {};
    for k, v in c.config.settings {
        qp[k] = v;
    }
    for k, v in opts.settings {
        qp[k] = v;
    }
    if use_gzip {
        qp["enable_http_compression"] = "1";
    }
    if len(opts.session_id) > 0 {
        qp["session_id"] = opts.session_id;
    }
    for k, v in opts.params {
        qp["param_" + k] = v;
    }
    return qp;
}

fn build_headers(opts: QueryOptions) -> map[str]str {
    let hdrs: map[str]str = {};
    if len(opts.database) > 0 {
        hdrs["X-ClickHouse-Database"] = opts.database;
    }
    if len(opts.format) > 0 {
        hdrs["X-ClickHouse-Format"] = opts.format;
    }
    if len(opts.query_id) > 0 {
        hdrs["X-ClickHouse-Query-Id"] = opts.query_id;
    }
    return hdrs;
}

pub fn ping(c: Client, deadline: until) -> result[bool, str] {
    let qp: map[str]str = {};
    let hdrs: map[str]str = {};
    guard let resp = do_request(c, "GET", "/ping", qp, hdrs, b"", false, true, deadline) else |e| {
        return err(e);
    }
    if resp.status != 200 {
        let se = parse_error(
            resp.status,
            httpc.header(resp, "x-clickhouse-exception-code") ?? "",
            httpc.header(resp, "x-clickhouse-query-id") ?? "",
            to_str(resp.body),
        );
        return err(format_error(se));
    }
    let body = strings.trim(to_str(resp.body));
    return ok(body == "Ok.");
}

// Run a SQL query (POST / with SQL in body) and return the raw response.
pub fn query_raw(c: Client, sql: str, opts: QueryOptions, deadline: until) -> result[QueryResult, str] {
    if len(strings.trim(sql)) == 0 {
        return err("clickhouse: SQL query cannot be empty");
    }
    guard let _ok = check_options(opts) else |e| { return err(e); }
    let use_gzip = opts.use_gzip ?? c.config.use_gzip;
    let qp = merge_query_params(c, opts, use_gzip);
    let hdrs = build_headers(opts);
    hdrs["Content-Type"] = "text/plain; charset=utf-8";

    guard let resp = do_request(c, "POST", "/", qp, hdrs, to_bytes(sql), use_gzip, false, deadline) else |e| {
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
    let summary = parse_summary(httpc.header(resp, "x-clickhouse-summary") ?? "");
    return ok(QueryResult {
        body: resp.body,
        query_id: qid,
        summary: summary,
        status: resp.status,
    });
}

// Execute a DDL or mutation statement (CREATE, DROP, ALTER, TRUNCATE, INSERT).
pub fn exec_with(c: Client, sql: str, opts: QueryOptions, deadline: until) -> result[Summary, str] {
    guard let res = query_raw(c, sql, opts, deadline) else |e| { return err(e); }
    return ok(res.summary);
}

pub fn exec(c: Client, sql: str, deadline: until) -> result[Summary, str] {
    return exec_with(c, sql, query_options(), deadline);
}

// Split a line-oriented response (JSONEachRow, TabSeparated, CSV) into
// non-empty lines, stripping trailing \r if present.
pub fn split_lines(raw: str) -> [str] {
    let out: [str] = [];
    if len(raw) == 0 {
        return out;
    }
    let parts = strings.split(raw, "\n");
    for line in parts {
        let l = line;
        if strings.has_suffix(l, "\r") {
            l = strings.slice(l, 0, len(l) - 1);
        }
        if len(l) > 0 {
            push(out, l);
        }
    }
    return out;
}

pub fn query_lines(c: Client, sql: str, opts: QueryOptions, deadline: until) -> result[[str], str] {
    guard let res = query_raw(c, sql, opts, deadline) else |e| { return err(e); }
    return ok(split_lines(to_str(res.body)));
}

// Query with FORMAT JSONEachRow and decode each NDJSON line into T.
// Sets output_format_json_quote_64bit_integers=0 by default so Int64/UInt64
// columns decode directly into slang `int` fields (unless overridden).
pub fn query_json_rows_with[T](c: Client, sql: str, opts: QueryOptions, deadline: until) -> result[[T], str] {
    let merged_settings: map[str]str = {};
    if !has(c.config.settings, "output_format_json_quote_64bit_integers") {
        merged_settings["output_format_json_quote_64bit_integers"] = "0";
    }
    for k, v in opts.settings {
        merged_settings[k] = v;
    }
    let run_opts = QueryOptions {
        query_id: opts.query_id,
        database: opts.database,
        format: "JSONEachRow",
        params: opts.params,
        settings: merged_settings,
        session_id: opts.session_id,
        use_gzip: opts.use_gzip,
    };
    guard let lines = query_lines(c, sql, run_opts, deadline) else |e| {
        return err(e);
    }
    let rows: [T] = [];
    for i, line in lines {
        let dec: result[T, str] = json.decode(line);
        guard let item = dec else |e| {
            return err("clickhouse: decode row " + to_str(i) + ": " + e);
        }
        push(rows, item);
    }
    return ok(rows);
}

pub fn query_json_rows[T](c: Client, sql: str, deadline: until) -> result[[T], str] {
    return query_json_rows_with(c, sql, query_options(), deadline);
}

// Query a single scalar value (using TabSeparated) and return it trimmed.
pub fn query_scalar_with(c: Client, sql: str, opts: QueryOptions, deadline: until) -> result[str, str] {
    let run_opts = QueryOptions {
        query_id: opts.query_id,
        database: opts.database,
        format: "TabSeparated",
        params: opts.params,
        settings: opts.settings,
        session_id: opts.session_id,
        use_gzip: opts.use_gzip,
    };
    guard let res = query_raw(c, sql, run_opts, deadline) else |e| { return err(e); }
    return ok(strings.trim(to_str(res.body)));
}

pub fn query_scalar(c: Client, sql: str, deadline: until) -> result[str, str] {
    return query_scalar_with(c, sql, query_options(), deadline);
}

pub fn server_version(c: Client, deadline: until) -> result[str, str] {
    return query_scalar(c, "SELECT version()", deadline);
}
