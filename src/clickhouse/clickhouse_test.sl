import "compress";
import "http";
import "net";
import "strings";
import "time";

gc struct EventRow {
    id: int,
    kind: str,
    ok: bool,
}

fn test_parse_url_and_config() {
    let r = parse_url("clickhouses://alice:s%40cret@ch.example.com:8443/analytics?compress=1&max_execution_time=30");
    guard let cfg = r else |e| { panic(e); }
    assert(len(cfg.endpoints) == 1 && cfg.endpoints[0] == "https://ch.example.com:8443");
    assert(cfg.database == "analytics");
    assert(cfg.username == "alice");
    assert(cfg.password == "s@cret");
    assert(cfg.use_gzip == true);
    assert(has(cfg.settings, "max_execution_time") && cfg.settings["max_execution_time"] == "30");

    let r2 = parse_url("http://localhost:8123/");
    guard let cfg2 = r2 else |e| { panic(e); }
    assert(cfg2.endpoints[0] == "http://localhost:8123");
    assert(cfg2.database == "default");
    assert(cfg2.username == "default");
    assert(cfg2.password == "");

    // Invalid URLs rejected.
    let bads = ["", "ftp://localhost:8123", "http://", "localhost:8123"];
    for b in bads {
        let br = parse_url(b);
        if let _c = br {
            panic("accepted bad url: " + b);
        }
    }
}

fn fake_env(key: str) -> opt[str] {
    if key == "CLICKHOUSE_HOST" { return some("127.0.0.1"); }
    if key == "CLICKHOUSE_PORT" { return some("9123"); }
    if key == "CLICKHOUSE_DATABASE" { return some("metrics"); }
    if key == "CLICKHOUSE_USER" { return some("writer"); }
    if key == "CLICKHOUSE_PASSWORD" { return some("pw"); }
    if key == "CLICKHOUSE_COMPRESS" { return some("true"); }
    return none;
}

fn test_from_env() {
    let r = from_env(fake_env);
    guard let c = r else |e| { panic(e); }
    assert(c.config.endpoints[0] == "http://127.0.0.1:9123");
    assert(c.config.database == "metrics");
    assert(c.config.username == "writer");
    assert(c.config.password == "pw");
    assert(c.config.use_gzip == true);
}

fn test_check_ident() {
    assert(check_ident("events") ?? false);
    assert(check_ident("analytics.user_events_2026") ?? false);
    assert(check_ident("_internal") ?? false);

    let bads = [
        "",
        "123abc",
        "a.b.c",
        "events; DROP TABLE x",
        "db..table",
        "events FORMAT JSON",
        "bad-name",
    ];
    for b in bads {
        assert(!(check_ident(b) ?? false), "should reject: " + b);
    }
}

fn test_summary_and_errors() {
    let s = parse_summary("{\"read_rows\":\"120\",\"read_bytes\":\"4096\",\"written_rows\":\"5\",\"written_bytes\":\"256\",\"total_rows_to_read\":\"120\",\"result_rows\":\"5\",\"result_bytes\":\"256\",\"elapsed_ns\":\"900000\"}");
    assert(s.read_rows == 120 && s.read_bytes == 4096 && s.written_rows == 5 && s.elapsed_ns == 900000);

    let empty = parse_summary("");
    assert(empty.read_rows == 0 && empty.written_rows == 0);

    let se = parse_error(404, "60", "q-123", "Code: 60. DB::Exception: Table default.missing does not exist.");
    assert(se.status == 404 && se.code == 60 && se.query_id == "q-123");
    let fmt = format_error(se);
    assert(strings.contains(fmt, "HTTP 404 (code 60) [query_id=q-123]"), fmt);

    let se2 = parse_error(400, "", "", "Code: 62. Syntax error");
    assert(se2.code == 62);
}

fn test_tsv_helpers() {
    let orig = "hello\tworld\nline2\\end\r";
    let esc = tsv_escape(orig);
    assert(esc == "hello\\tworld\\nline2\\\\end\\r", esc);
    assert(tsv_unescape(esc) == orig);

    let cols = parse_tsv_row("42\ta\\tb\t\\N\tok");
    assert(len(cols) == 4 && cols[0] == "42" && cols[1] == "a\tb" && cols[2] == "" && cols[3] == "ok");

    let lines = split_lines("a\r\nb\n\nc\n");
    assert(len(lines) == 3 && lines[0] == "a" && lines[1] == "b" && lines[2] == "c");
}

// --- In-process mock ClickHouse HTTP server ---

gc struct MockState {
    lock: mutex,
    last_method: str,
    last_path: str,
    last_user: str,
    last_key: str,
    last_db: str,
    last_format: str,
    last_query_id: str,
    last_body: str,
    last_was_gzip: bool,
    inserted_rows: [str],
    requests: int,
}

fn new_mock_state() -> MockState {
    let rows: [str] = [];
    return MockState {
        lock: make_mutex(),
        last_method: "",
        last_path: "",
        last_user: "",
        last_key: "",
        last_db: "",
        last_format: "",
        last_query_id: "",
        last_body: "",
        last_was_gzip: false,
        inserted_rows: rows,
        requests: 0,
    };
}

fn read_http_req(fd: i32) -> opt[http.Request] {
    let dl = until_of(time.mono() + 5_000_000_000);
    let buf = b"";
    for _i in 0..64 {
        let rr = net.recv_until(fd, 65536, dl);
        guard let chunk = rr else { return none; }
        if len(chunk) == 0 {
            return none;
        }
        buf = buf + chunk;
        let pr = http.parse(buf);
        if let req = pr {
            return some(req);
        }
    }
    return none;
}

fn send_http_resp(fd: i32, status: int, status_text: str, headers: [str], body: bytes) {
    let out = "HTTP/1.1 " + to_str(status) + " " + status_text + "\r\n";
    for h in headers {
        out = out + h + "\r\n";
    }
    out = out + "Content-Length: " + to_str(len(body)) + "\r\nConnection: close\r\n\r\n";
    let _ = net.send(fd, to_bytes(out) + body);
}

fn handle_mock_conn(fd: i32, st: MockState) {
    defer net.close(fd);
    guard let req = read_http_req(fd) else { return; }

    let ce = strings.to_lower(http.header_or(req, "content-encoding", ""));
    let was_gzip = (ce == "gzip");
    let body_bytes = req.body;
    if was_gzip && len(body_bytes) > 0 {
        body_bytes = compress.gunzip(body_bytes, 1048576) ?? b"";
    }
    let body_str = to_str(body_bytes);

    let user = http.header_or(req, "x-clickhouse-user", "");
    let key = http.header_or(req, "x-clickhouse-key", "");
    let db = http.header_or(req, "x-clickhouse-database", "");
    let fmt = http.header_or(req, "x-clickhouse-format", "");
    let qid = http.header_or(req, "x-clickhouse-query-id", "");
    let accept_enc = strings.to_lower(http.header_or(req, "accept-encoding", ""));

    mutex_lock(st.lock);
    st.requests += 1;
    st.last_method = req.method;
    st.last_path = req.path;
    st.last_user = user;
    st.last_key = key;
    st.last_db = db;
    st.last_format = fmt;
    st.last_query_id = qid;
    st.last_body = body_str;
    st.last_was_gzip = was_gzip;
    mutex_unlock(st.lock);

    if req.path == "/ping" {
        send_http_resp(fd, 200, "OK", ["Content-Type: text/plain"], b"Ok.\n");
        return;
    }

    if strings.contains(req.path, "INSERT") {
        let lines = split_lines(body_str);
        mutex_lock(st.lock);
        for l in lines {
            push(st.inserted_rows, l);
        }
        mutex_unlock(st.lock);
        let sum = "{\"written_rows\":\"" + to_str(len(lines)) + "\",\"written_bytes\":\"" + to_str(len(body_bytes)) + "\"}";
        send_http_resp(fd, 200, "OK", [
            "X-ClickHouse-Summary: " + sum,
            "X-ClickHouse-Query-Id: q-ins",
        ], b"");
        return;
    }

    if strings.contains(body_str, "FAIL_TABLE") {
        send_http_resp(fd, 404, "Not Found", [
            "X-ClickHouse-Exception-Code: 60",
            "X-ClickHouse-Query-Id: q-err",
        ], b"Code: 60. DB::Exception: Table default.missing does not exist.\n");
        return;
    }

    if body_str == "SELECT version()" {
        send_http_resp(fd, 200, "OK", ["X-ClickHouse-Query-Id: q-ver"], b"24.8.1.1\n");
        return;
    }

    if strings.has_prefix(body_str, "CREATE TABLE") {
        send_http_resp(fd, 200, "OK", [
            "X-ClickHouse-Summary: {\"elapsed_ns\":\"12345\"}",
            "X-ClickHouse-Query-Id: q-ddl",
        ], b"");
        return;
    }

    // Default SELECT returning JSONEachRow.
    let resp_body = to_bytes("{\"id\":1,\"kind\":\"click\",\"ok\":true}\n{\"id\":2,\"kind\":\"view\",\"ok\":false}\n");
    let hdrs = [
        "X-ClickHouse-Summary: {\"read_rows\":\"2\",\"result_rows\":\"2\",\"elapsed_ns\":\"50000\"}",
        "X-ClickHouse-Query-Id: q-sel",
    ];
    if strings.contains(accept_enc, "gzip") {
        let gz = compress.gzip(resp_body) ?? resp_body;
        push(hdrs, "Content-Encoding: gzip");
        send_http_resp(fd, 200, "OK", hdrs, gz);
        return;
    }
    send_http_resp(fd, 200, "OK", hdrs, resp_body);
}

fn serve_mock(lfd: i32, st: MockState, max_conns: int) {
    for _i in 0..max_conns {
        let ar = net.accept(lfd);
        guard let cfd = ar else { return; }
        handle_mock_conn(cfd, st);
    }
}

fn test_mock_server_end_to_end() {
    let lr = net.listen(0);
    guard let lfd = lr else |e| { panic("listen: " + e); }
    defer net.close(lfd);
    let pr = net.port(lfd);
    guard let port = pr else |e| { panic("port: " + e); }

    let st = new_mock_state();
    spawn serve_mock(lfd, st, 20);

    let url = "http://admin:secret@127.0.0.1:" + to_str(port) + "/appdb";
    guard let c = connect(url) else |e| { panic(e); }
    defer close(c);
    let dl = until_of(time.mono() + 5_000_000_000);

    // 1. Ping.
    guard let alive = ping(c, dl) else |e| { panic(e); }
    assert(alive == true);

    // 2. Server version.
    guard let ver = server_version(c, dl) else |e| { panic(e); }
    assert(ver == "24.8.1.1", ver);
    assert(st.last_user == "admin" && st.last_key == "secret" && st.last_db == "appdb");

    // 3. Exec DDL.
    guard let ddl_sum = exec(c, "CREATE TABLE events (id Int64) ENGINE = Memory", dl) else |e| { panic(e); }
    assert(ddl_sum.elapsed_ns == 12345);

    // 4. Typed JSONEachRow query with params & query_id.
    let opts = query_options();
    opts.query_id = "trace-42";
    opts.params["min_id"] = "1";
    opts.settings["max_execution_time"] = "10";
    let qr: result[[EventRow], str] = query_json_rows_with(c, "SELECT id, kind, ok FROM events WHERE id >= {min_id:Int64}", opts, dl);
    guard let rows = qr else |e| { panic(e); }
    assert(len(rows) == 2);
    assert(rows[0].id == 1 && rows[0].kind == "click" && rows[0].ok == true);
    assert(rows[1].id == 2 && rows[1].kind == "view" && rows[1].ok == false);
    assert(st.last_format == "JSONEachRow");
    assert(st.last_query_id == "trace-42");
    assert(strings.contains(st.last_path, "param_min_id=1"), st.last_path);
    assert(strings.contains(st.last_path, "max_execution_time=10"), st.last_path);
    assert(strings.contains(st.last_path, "output_format_json_quote_64bit_integers=0"), st.last_path);

    // 5. Bulk insert JSON rows.
    let ins_rows = [
        EventRow { id: 10, kind: "buy", ok: true },
        EventRow { id: 11, kind: "refund", ok: false },
    ];
    guard let isum = insert_json_rows(c, "appdb.events", ins_rows, dl) else |e| { panic(e); }
    assert(isum.written_rows == 2);
    assert(len(st.inserted_rows) == 2);

    // 6. Batch helper.
    guard let batch = new_batch("events", 2) else |e| { panic(e); }
    batch_add(batch, EventRow { id: 20, kind: "a", ok: true });
    assert(batch_len(batch) == 1 && !batch_should_flush(batch));
    batch_add(batch, EventRow { id: 21, kind: "b", ok: false });
    assert(batch_len(batch) == 2 && batch_should_flush(batch));
    guard let bsum = batch_flush(c, batch, dl) else |e| { panic(e); }
    assert(bsum.written_rows == 2);
    assert(batch_len(batch) == 0);

    // 7. Gzip request + gzip response end-to-end.
    let gz_opts = query_options();
    gz_opts.use_gzip = some(true);
    let gz_r: result[[EventRow], str] = query_json_rows_with(c, "SELECT id, kind, ok FROM events", gz_opts, dl);
    guard let gz_rows = gz_r else |e| { panic(e); }
    assert(len(gz_rows) == 2 && st.last_was_gzip == true);
    assert(strings.contains(st.last_path, "enable_http_compression=1"), st.last_path);

    // 8. Server error handling.
    let err_r = exec(c, "SELECT * FROM FAIL_TABLE", dl);
    if let _s = err_r {
        panic("expected error for FAIL_TABLE");
    } else |e| {
        assert(strings.contains(e, "HTTP 404 (code 60)"), e);
        assert(strings.contains(e, "q-err"), e);
    }

    // 9. Multi-node failover on ping (first node dead, second node live).
    let cfg = default_config("http://127.0.0.1:1");
    cfg.endpoints = ["http://127.0.0.1:1", "http://127.0.0.1:" + to_str(port)];
    guard let fc = new_client(cfg) else |e| { panic(e); }
    defer close(fc);
    guard let ok_failover = ping(fc, dl) else |e| { panic("failover ping failed: " + e); }
    assert(ok_failover == true);

    // 10. Batch flush failure preserves buffered rows for retry.
    let dead_cfg = default_config("http://127.0.0.1:1");
    guard let dead_c = new_client(dead_cfg) else |e| { panic(e); }
    defer close(dead_c);
    guard let retry_batch = new_batch("events", 10) else |e| { panic(e); }
    batch_add(retry_batch, EventRow { id: 99, kind: "retry", ok: true });
    let fail_flush = batch_flush(dead_c, retry_batch, dl);
    if let _s = fail_flush {
        panic("expected batch_flush against dead node to fail");
    }
    assert(batch_len(retry_batch) == 1);
    // Now flush against live client.
    guard let ok_flush = batch_flush(c, retry_batch, dl) else |e| { panic(e); }
    assert(ok_flush.written_rows == 1 && batch_len(retry_batch) == 0);
}

fn test_security_rejections() {
    let bad_cfg = default_config("http://localhost:8123");
    bad_cfg.username = "admin\r\nX-Injected: 1";
    if let _c = new_client(bad_cfg) {
        panic("expected CRLF username to be rejected");
    }
    let bad_opts = query_options();
    bad_opts.query_id = "id\nnewline";
    if let _o = check_options(bad_opts) {
        panic("expected CRLF query_id to be rejected");
    }
}
