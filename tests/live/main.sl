import "clickhouse";
import "proc";
import "time";

gc struct Item {
    id: int,
    name: str,
}

let url = proc.getenv("CLICKHOUSE_URL") ?? "http://default:@localhost:18123/default";
let r = clickhouse.connect(url);
guard let c = r else |e| { panic(e); }

let dl = until_of(time.mono() + 10_000_000_000);

guard let ok_ping = clickhouse.ping(c, dl) else |e| { panic(e); }
println("ping=" + to_str(ok_ping));

guard let _drop = clickhouse.exec(c, "DROP TABLE IF EXISTS live_items", dl) else |e| { panic(e); }
guard let _create = clickhouse.exec(c, "CREATE TABLE live_items (id Int64, name String) ENGINE = Memory", dl) else |e| { panic(e); }

guard let isum = clickhouse.insert_json_rows(c, "live_items", [
    Item { id: 1, name: "alpha" },
    Item { id: 2, name: "beta" },
], dl) else |e| { panic(e); }
println("inserted=" + to_str(isum.written_rows));

let opts = clickhouse.query_options();
opts.params["min_id"] = "2";
let qr: result[[Item], str] = clickhouse.query_json_rows_with(
    c,
    "SELECT id, name FROM live_items WHERE id >= {min_id:Int64} ORDER BY id",
    opts,
    dl,
);
guard let rows = qr else |e| { panic(e); }
println("count=" + to_str(len(rows)));
println("first=" + to_str(rows[0].id) + ":" + rows[0].name);
clickhouse.close(c);
