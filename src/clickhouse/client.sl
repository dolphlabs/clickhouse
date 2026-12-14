// ClickHouse HTTP client: configuration, URL parsing, multi-node failover,
// authentication headers, and gzip request/response compression.
//
//     import "clickhouse";
//     import "time";
//
//     let r = clickhouse.connect("http://default:@localhost:8123/default");
//     guard let c = r else |e| { panic(e); }
//     let dl = until_of(time.mono() + 5_000_000_000);
//     let ver = clickhouse.server_version(c, dl);

import "builder";
import "compress";
import "encoding";
import "httpc";
import "strings";

pub let DEFAULT_MAX_RESPONSE_BYTES = 67108864; // 64 MiB

pub gc struct Config {
    endpoints: [str],
    database: str,
    username: str,
    password: str,
    use_gzip: bool,
    max_response_bytes: int,
    settings: map[str]str,
    ca_path: str,
}

pub gc struct Client {
    config: Config,
    http: httpc.Client,
    lock: mutex,
    next_node: int,
}

pub fn default_config(endpoint: str) -> Config {
    let empty_settings: map[str]str = {};
    return Config {
        endpoints: [endpoint],
        database: "default",
        username: "default",
        password: "",
        use_gzip: false,
        max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        settings: empty_settings,
        ca_path: "",
    };
}

fn has_crlf(s: str) -> bool {
    for b in to_bytes(s) {
        if b == 10 || b == 13 {
            return true;
        }
    }
    return false;
}

fn normalize_endpoint(raw: str) -> result[str, str] {
    let u = strings.trim(raw);
    while strings.has_suffix(u, "/") {
        u = strings.slice(u, 0, len(u) - 1);
    }
    if len(u) == 0 {
        return err("clickhouse: endpoint cannot be empty");
    }
    if has_crlf(u) {
        return err("clickhouse: endpoint contains CR or LF");
    }
    if !strings.has_prefix(u, "http://") && !strings.has_prefix(u, "https://") {
        return err("clickhouse: endpoint must start with http:// or https://");
    }
    return ok(u);
}

// Validate a ClickHouse SQL identifier (database, table, or db.table).
pub fn check_ident(name: str) -> result[bool, str] {
    if len(name) == 0 || len(name) > 256 {
        return err("clickhouse: identifier must be 1 to 256 bytes");
    }
    let parts = strings.split(name, ".");
    if len(parts) > 2 {
        return err("clickhouse: identifier may have at most one dot (db.table)");
    }
    for part in parts {
        if len(part) == 0 {
            return err("clickhouse: empty identifier segment");
        }
        let bs = to_bytes(part);
        let first = bs[0] as int;
        let first_ok = (first >= 65 && first <= 90) || (first >= 97 && first <= 122) || first == 95;
        if !first_ok {
            return err("clickhouse: identifier must start with an ASCII letter or '_'");
        }
        for b in bs {
            let v = b as int;
            let ok_ch = (v >= 65 && v <= 90) || (v >= 97 && v <= 122) || (v >= 48 && v <= 57) || v == 95;
            if !ok_ch {
                return err("clickhouse: identifier contains invalid character");
            }
        }
    }
    return ok(true);
}

pub fn new_client(cfg: Config) -> result[Client, str] {
    if len(cfg.endpoints) == 0 {
        return err("clickhouse: at least one endpoint is required");
    }
    let clean_endpoints: [str] = [];
    for ep in cfg.endpoints {
        guard let norm = normalize_endpoint(ep) else |e| { return err(e); }
        push(clean_endpoints, norm);
    }
    if has_crlf(cfg.database) || has_crlf(cfg.username) || has_crlf(cfg.password) {
        return err("clickhouse: database, username, and password cannot contain CR or LF");
    }
    let db = cfg.database;
    if len(db) == 0 {
        db = "default";
    }
    let max_bytes = cfg.max_response_bytes;
    if max_bytes <= 0 {
        max_bytes = DEFAULT_MAX_RESPONSE_BYTES;
    }
    let settings_copy: map[str]str = {};
    for k, v in cfg.settings {
        if has_crlf(k) || has_crlf(v) {
            return err("clickhouse: setting key/value cannot contain CR or LF");
        }
        settings_copy[k] = v;
    }
    let out_cfg = Config {
        endpoints: clean_endpoints,
        database: db,
        username: cfg.username,
        password: cfg.password,
        use_gzip: cfg.use_gzip,
        max_response_bytes: max_bytes,
        settings: settings_copy,
        ca_path: cfg.ca_path,
    };
    return ok(Client {
        config: out_cfg,
        http: httpc.new_client(),
        lock: make_mutex(),
        next_node: 0,
    });
}

// Parse a ClickHouse URL:
//   http(s)://[user[:pass]@]host[:port][/database][?setting=value&...]
//   clickhouse://... (mapped to http://) and clickhouses://... (mapped to https://)
pub fn parse_url(raw_url: str) -> result[Config, str] {
    let s = strings.trim(raw_url);
    if len(s) == 0 {
        return err("clickhouse: URL cannot be empty");
    }
    let scheme = "";
    let rest = "";
    if strings.has_prefix(s, "https://") {
        scheme = "https://";
        rest = strings.slice(s, 8, len(s));
    } else if strings.has_prefix(s, "http://") {
        scheme = "http://";
        rest = strings.slice(s, 7, len(s));
    } else if strings.has_prefix(s, "clickhouses://") {
        scheme = "https://";
        rest = strings.slice(s, 14, len(s));
    } else if strings.has_prefix(s, "clickhouse://") {
        scheme = "http://";
        rest = strings.slice(s, 13, len(s));
    } else {
        return err("clickhouse: URL must start with http://, https://, clickhouse://, or clickhouses://");
    }

    // Split query string.
    let query = "";
    let qidx = strings.find(rest, "?");
    if qidx >= 0 {
        query = strings.slice(rest, qidx + 1, len(rest));
        rest = strings.slice(rest, 0, qidx);
    }

    // Split path (database).
    let database = "default";
    let slash = strings.find(rest, "/");
    if slash >= 0 {
        let p = strings.slice(rest, slash + 1, len(rest));
        rest = strings.slice(rest, 0, slash);
        if len(p) > 0 {
            guard let dec = encoding.url_decode(p) else |e| {
                return err("clickhouse: bad database in URL: " + e);
            }
            database = dec;
        }
    }

    // Split optional userinfo@host.
    let username = "default";
    let password = "";
    let at = strings.rfind(rest, "@");
    if at >= 0 {
        let userinfo = strings.slice(rest, 0, at);
        rest = strings.slice(rest, at + 1, len(rest));
        let colon = strings.find(userinfo, ":");
        if colon >= 0 {
            let u_raw = strings.slice(userinfo, 0, colon);
            let p_raw = strings.slice(userinfo, colon + 1, len(userinfo));
            guard let u_dec = encoding.url_decode(u_raw) else |e| {
                return err("clickhouse: bad username in URL: " + e);
            }
            guard let p_dec = encoding.url_decode(p_raw) else |e| {
                return err("clickhouse: bad password in URL: " + e);
            }
            username = u_dec;
            password = p_dec;
        } else {
            guard let u_dec = encoding.url_decode(userinfo) else |e| {
                return err("clickhouse: bad username in URL: " + e);
            }
            username = u_dec;
        }
    }

    if len(rest) == 0 {
        return err("clickhouse: URL is missing host");
    }

    let cfg = default_config(scheme + rest);
    cfg.database = database;
    cfg.username = username;
    cfg.password = password;

    // Parse query settings; handle compress=1/true and database=...
    if len(query) > 0 {
        let pairs = strings.split(query, "&");
        for pair in pairs {
            if len(pair) == 0 {
                continue;
            }
            let eq = strings.find(pair, "=");
            let k_raw = pair;
            let v_raw = "";
            if eq >= 0 {
                k_raw = strings.slice(pair, 0, eq);
                v_raw = strings.slice(pair, eq + 1, len(pair));
            }
            guard let k = encoding.url_decode(k_raw) else |e| {
                return err("clickhouse: bad query key: " + e);
            }
            guard let v = encoding.url_decode(v_raw) else |e| {
                return err("clickhouse: bad query value: " + e);
            }
            if k == "compress" {
                cfg.use_gzip = (v == "1" || v == "true");
            } else if k == "database" && len(v) > 0 {
                cfg.database = v;
            } else if len(k) > 0 {
                cfg.settings[k] = v;
            }
        }
    }
    return ok(cfg);
}

pub fn connect(url: str) -> result[Client, str] {
    guard let cfg = parse_url(url) else |e| { return err(e); }
    return new_client(cfg);
}

// Build a client from CLICKHOUSE_URL, or CLICKHOUSE_HOST / CLICKHOUSE_PORT /
// CLICKHOUSE_DATABASE / CLICKHOUSE_USER / CLICKHOUSE_PASSWORD.
pub fn from_env(getenv: fn(str) -> opt[str]) -> result[Client, str] {
    let url = getenv("CLICKHOUSE_URL") ?? "";
    if len(url) > 0 {
        return connect(url);
    }
    let host = getenv("CLICKHOUSE_HOST") ?? "localhost";
    let port = getenv("CLICKHOUSE_PORT") ?? "8123";
    let scheme = "http://";
    let tls = getenv("CLICKHOUSE_TLS") ?? "";
    if tls == "1" || tls == "true" {
        scheme = "https://";
    }
    let cfg = default_config(scheme + host + ":" + port);
    cfg.database = getenv("CLICKHOUSE_DATABASE") ?? "default";
    cfg.username = getenv("CLICKHOUSE_USER") ?? "default";
    cfg.password = getenv("CLICKHOUSE_PASSWORD") ?? "";
    let gz = getenv("CLICKHOUSE_COMPRESS") ?? "";
    if gz == "1" || gz == "true" {
        cfg.use_gzip = true;
    }
    return new_client(cfg);
}

pub fn close(c: Client) {
    httpc.close_idle(c.http);
}

fn next_start_index(c: Client) -> int {
    mutex_lock(c.lock);
    defer mutex_unlock(c.lock);
    let idx = c.next_node % len(c.config.endpoints);
    c.next_node = (idx + 1) % len(c.config.endpoints);
    return idx;
}

fn build_query_string(params: map[str]str) -> str {
    let b = builder.new_str();
    let first = true;
    for k, v in params {
        if !first {
            b.write("&");
        }
        first = false;
        b.write(encoding.url_encode(k));
        b.write("=");
        b.write(encoding.url_encode(v));
    }
    return b.finish();
}

// Execute an HTTP request against the cluster, trying failover endpoints on
// transport errors when `retry_failover` is true.
fn do_request(
    c: Client,
    method: str,
    path: str,
    query_params: map[str]str,
    extra_headers: map[str]str,
    body: bytes,
    use_gzip: bool,
    retry_failover: bool,
    deadline: until,
) -> result[httpc.Response, str] {
    let send_body = body;
    if use_gzip && len(body) > 0 {
        guard let gz = compress.gzip(body) else |e| {
            return err("clickhouse: gzip request body: " + e);
        }
        send_body = gz;
    }

    let qs = build_query_string(query_params);
    let n = len(c.config.endpoints);
    let start = next_start_index(c);
    let attempts = 1;
    if retry_failover && n > 1 {
        attempts = n;
    }

    let last_err = "";
    for i in 0..attempts {
        let ep = c.config.endpoints[(start + i) % n];
        let full_url = ep + path;
        if len(qs) > 0 {
            full_url = full_url + "?" + qs;
        }
        let req = httpc.new_request(method, full_url);
        req.body = send_body;
        req.max_redirects = 0;
        if len(c.config.ca_path) > 0 {
            req.ca_path = c.config.ca_path;
        }
        if len(c.config.username) > 0 {
            req.headers["X-ClickHouse-User"] = c.config.username;
        }
        if len(c.config.password) > 0 {
            req.headers["X-ClickHouse-Key"] = c.config.password;
        }
        if len(c.config.database) > 0 {
            req.headers["X-ClickHouse-Database"] = c.config.database;
        }
        if use_gzip {
            req.headers["Accept-Encoding"] = "gzip";
            if len(body) > 0 {
                req.headers["Content-Encoding"] = "gzip";
            }
        }
        for hk, hv in extra_headers {
            req.headers[hk] = hv;
        }

        let resp_r = httpc.client_send(c.http, req, deadline);
        if let resp = resp_r {
            // Decompress gzip response body with bounded limit.
            let ce = strings.to_lower(strings.trim(httpc.header(resp, "content-encoding") ?? ""));
            if ce == "gzip" && len(resp.body) > 0 {
                guard let plain = compress.gunzip(resp.body, c.config.max_response_bytes) else |e| {
                    return err("clickhouse: gunzip response: " + e);
                }
                resp.body = plain;
            }
            return ok(resp);
        } else |e| {
            last_err = e;
        }
    }
    return err("clickhouse: request failed: " + last_err);
}
