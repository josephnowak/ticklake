//! The gateway with a real node, over HTTP written by hand.

#![allow(clippy::unwrap_used)]

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::node::Client;
use ticklake::table::{Lookup, TableSpec};
use ticklake::{Serve, open_store, share};
use ticklake_gateway::{Settings, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn http(address: std::net::SocketAddr, method: &str, path: &str, headers: &str, body: &[u8]) -> (u16, String) {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lines_become_rows() {
    let name = format!("ticklake-{:032x}", ticklake_store::Ids::default().next().unwrap());
    let directory = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let client = Client::new(share(open_store(&url).await.unwrap(), &url, None));
    let field = |id, name, kind, needed| Arc::new(NestedField::new(id, name, Type::Primitive(kind), needed));
    let fields = [
        field(1, "symbol", PrimitiveType::Long, true),
        field(2, "time", PrimitiveType::Timestamp, true),
        field(3, "price", PrimitiveType::Decimal { precision: 12, scale: 2 }, false),
        field(4, "ticks", PrimitiveType::Long, false),
        field(5, "venue", PrimitiveType::String, false),
    ];
    let mut spec = TableSpec::new(&["symbol"], &[], Some("time"));
    spec.units.insert("ticks".into(), 64);
    client.create_table("lake.trades", &spec, Schema::builder().with_fields(fields).build().unwrap()).await.unwrap();
    let node = ticklake::serve(share(open_store(&url).await.unwrap(), &url, None), Serve::new("a")).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();

    assert!(serve(client.clone(), Settings::new("0.0.0.0:0")).await.is_err(), "open to everybody without a token");
    let settings = Settings { token: Some("secret".into()), most_bytes: 2_000, ..Settings::new("127.0.0.1:0") };
    let gateway = serve(client.clone(), settings).await.unwrap();
    let (at, key) = (gateway.address, "Authorization: Token secret\r\n");
    assert_eq!(http(at, "GET", "/ping", "", b"").await.0, 204);
    assert_eq!(http(at, "GET", "/nothing", "", b"").await.0, 404);

    let lines = b"trades,symbol=7 price=101.25,ticks=1.5,venue=\"X\" 1000000\nlake.trades,symbol=8 price=3i 2000000\n";
    assert_eq!(http(at, "POST", "/api/v2/write", "", lines).await.0, 401);
    assert_eq!(http(at, "POST", "/api/v2/write?precision=us", key, lines).await, (204, String::new()));
    let mut packed = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    packed.write_all(b"trades,symbol=7 price=5 9").unwrap();
    let gzip = format!("{key}Content-Encoding: gzip\r\n");
    // Some clients pack in parts, and all of them count.
    let mut second = flate2::write::GzEncoder::new(packed.finish().unwrap(), flate2::Compression::fast());
    second.write_all(b"\ntrades,symbol=17 price=6 9").unwrap();
    assert_eq!(http(at, "POST", "/write?precision=s", &gzip, &second.finish().unwrap()).await.0, 204);

    for (line, status, why) in [
        ("trades,symbol=7 price=1.255", 400, "exactly"),
        ("trades,symbol=7 ticks=0.01", 400, "exactly"),
        ("trades,symbol=x price=1", 400, "no integer"),
        ("trades price=1", 400, "part of the key"),
        ("trades,symbol=7 cost=1", 400, "no column"),
        ("trades,symbol=7 venue=3i", 400, "its column is"),
        ("trades,symbol=7 price=1 1500", 400, "finer"),
        ("quotes,symbol=7 price=1", 404, "lake.quotes"),
        ("trades,symbol=9 price=1 1000\ntrades,symbol=9 cost=1", 400, "line 2"),
    ] {
        let (found, body) = http(at, "POST", "/write", key, line.as_bytes()).await;
        assert!(found == status && body.contains(why), "{line}: {found} {body}");
    }
    assert_eq!(http(at, "POST", "/write?precision=h", key, b"").await.0, 400);
    assert_eq!(http(at, "POST", "/write", key, &[b'#'; 3_000]).await.0, 413);

    let rows = client.read("lake.trades", &Lookup::default()).await.unwrap();
    let mut found = Vec::new();
    for rows in &rows {
        let column = |name: &str| rows.column_by_name(name).unwrap();
        let ticks = column("ticks").as_primitive::<Int64Type>();
        for row in 0..rows.num_rows() {
            found.push((
                column("symbol").as_primitive::<Int64Type>().value(row),
                column("time").as_primitive::<TimestampMicrosecondType>().value(row),
                column("price").as_primitive::<Decimal128Type>().value(row),
                ticks.is_valid(row).then(|| ticks.value(row)),
            ));
        }
    }
    found.sort_unstable();
    let packed = [(7, 9_000_000, 500, None), (8, 2_000_000, 300, None), (17, 9_000_000, 600, None)];
    assert_eq!((found[0], &found[1..]), ((7, 1_000_000, 10_125, Some(96)), &packed[..]));
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 4, "a refused body writes nothing");

    assert_eq!(http(at, "GET", "/metrics", "", b"").await.0, 401);
    let (status, page) = http(at, "GET", "/metrics", key, b"").await;
    assert_eq!(status, 200);
    for wanted in [
        "ticklake_node_up{node=\"a\"} 1",
        "ticklake_table_batches{node=\"a\",table=\"lake.trades\"} 2",
        "ticklake_table_unpromoted_segments{table=\"lake.trades\"}",
    ] {
        assert!(page.contains(wanted), "{wanted} is not in\n{page}");
    }
    node.node.stop().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

/// Whatever the client is told, what it sends again counts once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn points_that_come_again_count_once() {
    let name = format!("ticklake-{:032x}", ticklake_store::Ids::default().next().unwrap());
    let directory = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let client = Client::new(share(open_store(&url).await.unwrap(), &url, None));
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    for table in ["lake.a", "lake.b"] {
        let fields = [
            field(1, "symbol", PrimitiveType::Long),
            field(2, "time", PrimitiveType::Timestamp),
            field(3, "price", PrimitiveType::Double),
        ];
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        client.create_table(table, &TableSpec::new(&["symbol"], &[], Some("time")), schema).await.unwrap();
    }
    let start = async || {
        let node = ticklake::serve(share(open_store(&url).await.unwrap(), &url, None), Serve::new("n")).await.unwrap();
        node.ready(Duration::from_secs(60)).await.unwrap();
        node
    };
    let count = async |table: &str| {
        let rows = client.read(table, &Lookup::default()).await.unwrap();
        rows.iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    let node = start().await;
    let settings = Settings { patience: Duration::from_secs(1), ..Settings::new("127.0.0.1:0") };
    let gateway = serve(client.clone(), settings).await.unwrap();
    let write = async |body: &str| http(gateway.address, "POST", "/write", "", body.as_bytes()).await.0;

    // The answer was lost. A body without times is new data each time.
    let both = "a,symbol=1 price=1 1000\nb,symbol=1 price=1 1000\na,symbol=1 price=1 1000";
    assert_eq!((write(both).await, write(both).await), (204, 204));
    assert_eq!((count("lake.a").await, count("lake.b").await), (2, 1), "equal points of one body are two");
    assert_eq!((write("a,symbol=2 price=1").await, write("a,symbol=2 price=1").await), (204, 204));
    assert_eq!(count("lake.a").await, 4);

    // The node dies. The client hears so, and tries again, also in other portions.
    drop(node);
    let lines: Vec<String> =
        (0..20).map(|n| format!("{},symbol=3 price={n} {}", ["a", "b"][n % 2], 5000 + n * 1000)).collect();
    assert_eq!(write(&lines.join("\n")).await, 503);
    assert_eq!(write(&lines.join("\n")).await, 503);
    assert_eq!(write(&lines[..5].join("\n")).await, 503);
    let node = start().await;
    let mut sent = 0;
    for part in [&lines[..5], &lines[5..12], &lines[12..], &lines[..]] {
        let mut tries = 0;
        while write(&part.join("\n")).await != 204 {
            tries += 1;
            assert!(tries < 60);
        }
        sent += 1;
        if sent == 3 {
            assert_eq!((count("lake.a").await, count("lake.b").await), (14, 11));
        }
    }
    node.node.stop().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}
