// ClickHouse server error parsing and X-ClickHouse-Summary decoding.

import "json";
import "strings";

pub gc struct ServerError {
    status: int,
    code: int,
    message: str,
    query_id: str,
}

pub gc struct Summary {
    read_rows: int,
    read_bytes: int,
    written_rows: int,
    written_bytes: int,
    total_rows_to_read: int,
    result_rows: int,
    result_bytes: int,
    elapsed_ns: int,
}

// Wire shape of X-ClickHouse-Summary (ClickHouse encodes counts as JSON strings).
gc struct WireSummary {
    read_rows: opt[str],
    read_bytes: opt[str],
    written_rows: opt[str],
    written_bytes: opt[str],
    total_rows_to_read: opt[str],
    result_rows: opt[str],
    result_bytes: opt[str],
    elapsed_ns: opt[str],
}

pub fn empty_summary() -> Summary {
    return Summary {
        read_rows: 0,
        read_bytes: 0,
        written_rows: 0,
        written_bytes: 0,
        total_rows_to_read: 0,
        result_rows: 0,
        result_bytes: 0,
        elapsed_ns: 0,
    };
}

fn opt_int(v: opt[str]) -> int {
    guard let s = v else { return 0; }
    return to_int(strings.trim(s)) ?? 0;
}

pub fn parse_summary(raw: str) -> Summary {
    let trimmed = strings.trim(raw);
    if len(trimmed) == 0 {
        return empty_summary();
    }
    let r: result[WireSummary, str] = json.decode(trimmed);
    guard let w = r else { return empty_summary(); }
    return Summary {
        read_rows: opt_int(w.read_rows),
        read_bytes: opt_int(w.read_bytes),
        written_rows: opt_int(w.written_rows),
        written_bytes: opt_int(w.written_bytes),
        total_rows_to_read: opt_int(w.total_rows_to_read),
        result_rows: opt_int(w.result_rows),
        result_bytes: opt_int(w.result_bytes),
        elapsed_ns: opt_int(w.elapsed_ns),
    };
}

// Extract "Code: 60." prefix from ClickHouse error body when the header is absent.
fn parse_code_from_body(body: str) -> int {
    let idx = strings.find(body, "Code: ");
    if idx < 0 {
        return 0;
    }
    let start = idx + 6;
    let end = start;
    let bs = to_bytes(body);
    while end < len(bs) {
        let ch = bs[end] as int;
        if ch < 48 || ch > 57 {
            break;
        }
        end += 1;
    }
    if end == start {
        return 0;
    }
    return to_int(strings.slice(body, start, end)) ?? 0;
}

pub fn parse_error(status: int, code_hdr: str, query_id: str, body: str) -> ServerError {
    let msg = strings.trim(body);
    let code = to_int(strings.trim(code_hdr)) ?? 0;
    if code == 0 {
        code = parse_code_from_body(msg);
    }
    if len(msg) > 512 {
        msg = strings.slice(msg, 0, 512) + "...";
    }
    return ServerError {
        status: status,
        code: code,
        message: msg,
        query_id: query_id,
    };
}

pub fn format_error(e: ServerError) -> str {
    let out = "clickhouse: HTTP " + to_str(e.status);
    if e.code != 0 {
        out = out + " (code " + to_str(e.code) + ")";
    }
    if len(e.query_id) > 0 {
        out = out + " [query_id=" + e.query_id + "]";
    }
    if len(e.message) > 0 {
        out = out + ": " + e.message;
    }
    return out;
}
