//! Statements on live and stored rows, next to the same sums by hand, and over Flight.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures_util::TryStreamExt;
use ticklake::core::Error;
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, ProducerSettings};
use ticklake::table::TableSpec;
use ticklake::{Running, Serve, open_store, serve, share};
use ticklake_sql::{Sql, serve_flight};
use tonic::transport::Endpoint;

struct Lake {
    directory: std::path::PathBuf,
    client: Client,
    _node: Running,
}

impl Drop for Lake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

const START: i64 = 1_767_225_600_000_000; // 2026-01-01

fn trades(range: std::ops::Range<i64>) -> RecordBatch {
    let names = ["NDX", "SPX", "VIX"];
    let columns: [(&str, ArrayRef); 4] = [
        ("underlying", Arc::new(StringArray::from_iter_values(range.clone().map(|n| names[(n % 30 % 3) as usize])))),
        ("option_id", Arc::new(Int64Array::from_iter_values(range.clone().map(|n| n % 30)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(range.clone().map(|n| START + n * 1_000_000)))),
        ("price", Arc::new(Float64Array::from_iter_values(range.map(|n| n as f64)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Rows 0 to 2000 in Iceberg, and up to 3000 live.
async fn lake() -> Lake {
    let name = format!("ticklake-{:032x}", ticklake_store::Ids::default().next().unwrap());
    let directory = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let client = Client::new(share(open_store(&url).await.unwrap(), &url, None));
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "underlying", PrimitiveType::String),
        field(2, "option_id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "price", PrimitiveType::Double),
    ];
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let mut spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
    spec.split.keys = Some(5);
    let table = client.create_table("market.trades", &spec, schema).await.unwrap();
    table.write(&trades(0..2000), Default::default()).await.unwrap();
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_secs(3600);
    let node = serve(share(open_store(&url).await.unwrap(), &url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    let mut feed = client.producer("market.trades", "feed", ProducerSettings::default()).await.unwrap();
    feed.write(&trades(2000..3000)).await.unwrap();
    Lake { directory, client, _node: node }
}

fn number(rows: &[RecordBatch]) -> i64 {
    rows.iter().find(|rows| rows.num_rows() > 0).unwrap().column(0).as_primitive::<Int64Type>().value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statements_see_live_and_stored_rows() {
    let lake = lake().await;
    let sql = Sql::new(lake.client.clone());
    let count = async |filter: &str| {
        number(&sql.query(&format!("SELECT count(*) FROM market.trades WHERE {filter}")).await.unwrap().1)
    };
    let wanted = |keep: &dyn Fn(i64) -> bool| (0..3000).filter(|n| keep(*n)).count() as i64;
    for (filter, expected) in [
        ("true", 3000),
        ("option_id = 7", wanted(&|n| n % 30 == 7)),
        ("7 = option_id AND underlying = 'SPX'", wanted(&|n| n % 30 == 7)),
        ("option_id = 7 AND underlying = 'VIX'", 0),
        ("option_id IN (1, 2, 99)", wanted(&|n| n % 30 == 1 || n % 30 == 2)),
        ("option_id = 1 OR option_id = 2", wanted(&|n| n % 30 == 1 || n % 30 == 2)),
        ("option_id = 1 OR price = 2", wanted(&|n| n % 30 == 1 || n == 2)),
        ("option_id <> 1", wanted(&|n| n % 30 != 1)),
        ("option_id = 1.5", 0),
        ("option_id = '7'", wanted(&|n| n % 30 == 7)),
        ("option_id > 28 AND price < 100", wanted(&|n| n % 30 > 28 && n < 100)),
        ("time >= '2026-01-01T00:10:00' AND time < '2026-01-01T00:40:00'", 1800),
        ("time BETWEEN '2026-01-01T00:00:10' AND '2026-01-01T00:00:20'", 11),
        ("time > '2026-01-01T00:00:10.5' AND time <= '2026-01-01T00:00:20'", 10),
        ("'2026-01-01T00:00:10' > time", 10),
        ("time = '2026-01-01T00:45:00'", 1),
        ("date_trunc('minute', time) = '2026-01-01T00:45:00'", 60),
    ] {
        assert_eq!(count(filter).await, expected, "{filter}");
    }
    let (schema, rows) = sql
        .query("SELECT underlying, sum(price) AS total FROM market.trades GROUP BY underlying ORDER BY underlying")
        .await
        .unwrap();
    assert_eq!(schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["underlying", "total"]);
    let totals: Vec<f64> =
        rows.iter().flat_map(|rows| rows.column(1).as_primitive::<Float64Type>().values().to_vec()).collect();
    let by_hand = |rest: i64| (0..3000).filter(|n| n % 3 == rest).sum::<i64>() as f64;
    assert_eq!(totals, [by_hand(0), by_hand(1), by_hand(2)]);
    let join =
        "SELECT count(*) FROM market.trades a JOIN market.trades b USING (option_id, time) WHERE a.option_id = 3";
    assert_eq!(number(&sql.query(join).await.unwrap().1), 100);
    let (schema, none) = sql.query("SELECT price FROM market.trades WHERE option_id = 77").await.unwrap();
    assert_eq!((schema.fields().len(), none.iter().map(RecordBatch::num_rows).sum::<usize>()), (1, 0));

    for refused in [
        "CREATE TABLE x (a INT)",
        "INSERT INTO market.trades VALUES ('a', 1, now(), 1.0)",
        "DROP TABLE market.trades",
        "SET datafusion.execution.batch_size = 1",
        "SELECT * FROM market.none",
        "SELEC 1",
    ] {
        assert!(matches!(sql.query(refused).await, Err(Error::InvalidRequest(_))), "{refused}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flight_clients_can_ask() {
    let lake = lake().await;
    let sql = Sql::new(lake.client.clone());
    assert!(serve_flight(sql.clone(), "0.0.0.0:0", None, None).await.is_err(), "open to everybody without a token");
    let server = serve_flight(sql, "127.0.0.1:0", Some("secret".into()), None).await.unwrap();
    let channel = Endpoint::from_shared(format!("http://{}", server.address)).unwrap().connect().await.unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    assert!(client.execute("SELECT 1".into(), None).await.is_err());
    client.set_token("secret".into());

    let mut take = async |info: arrow_flight::FlightInfo| {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let rows: Vec<RecordBatch> = client.do_get(ticket.clone()).await.unwrap().try_collect().await.unwrap();
        (rows, ticket)
    };
    let mut asking = take_client(&server, "secret").await;
    let statement = "SELECT count(*) FROM market.trades WHERE underlying = 'NDX'";
    let (rows, ticket) = take(asking.execute(statement.into(), None).await.unwrap()).await;
    assert_eq!(number(&rows), 1000);
    assert!(asking.do_get(ticket).await.is_err(), "a result is taken once");
    let mut prepared = asking.prepare(statement.into(), None).await.unwrap();
    for _ in 0..2 {
        assert_eq!(number(&take(prepared.execute().await.unwrap()).await.0), 1000);
    }
    let (catalogs, _) = take(asking.get_catalogs().await.unwrap()).await;
    assert_eq!(catalogs[0].num_rows(), 1);
    let query = arrow_flight::sql::CommandGetTables { include_schema: true, ..Default::default() };
    let (tables, _) = take(asking.get_tables(query).await.unwrap()).await;
    assert_eq!(tables[0].column_by_name("table_name").unwrap().as_string::<i32>().value(0), "trades");
    let (types, _) = take(asking.get_table_types().await.unwrap()).await;
    assert_eq!(types[0].num_rows(), 1);
    assert!(asking.execute("SELECT nothing".into(), None).await.is_err());
}

async fn take_client(
    server: &ticklake_sql::FlightServer,
    token: &str,
) -> FlightSqlServiceClient<tonic::transport::Channel> {
    let channel = Endpoint::from_shared(format!("http://{}", server.address)).unwrap().connect().await.unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_token(token.into());
    client
}
