//! A door for programs that speak HTTP: rows in the line protocol of InfluxDB, and metrics for Prometheus.
//!
//! | Path | |
//! |---|---|
//! | `POST /api/v2/write`, `POST /write` | points; `?precision=ns`, `us`, `ms` or `s` |
//! | `GET /metrics` | the nodes and the tables of the cluster |
//! | `GET /ping`, `GET /health` | whether it is there |
//!
//! A write is confirmed (204) when a node has its rows. After any other answer, or none, the client sends the same points
//! again, and each counts once: see `resent`. A measurement is the name of a table, and one without a dot is in
//! the namespace of the gateway.

mod line;
mod metrics;
mod resent;

use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use ticklake_core::{Clock, Error, Result, SystemClock};
use ticklake_node::{Client, Producer, ProducerSettings};
use ticklake_table::arrow_schema;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};

use resent::{Done, Id, Naming, Owed};

pub use line::{Point, Value, parse_lines, rows_of};
pub use metrics::render;

#[derive(Clone, Debug)]
pub struct Settings {
    pub bind: String,
    /// What a client must send as `Authorization: Token ...`. Needed beyond the loopback interface.
    pub token: Option<String>,
    /// Of measurements without a dot.
    pub namespace: String,
    /// The name of the producer: each gateway needs its own, because a key has one producer.
    pub producer: String,
    pub most_bytes: usize,
    /// How long a request waits for the nodes. Then the client is told to send it again.
    pub patience: Duration,
}

impl Settings {
    pub fn new(bind: &str) -> Self {
        Self {
            bind: bind.into(),
            token: None,
            namespace: "lake".into(),
            producer: "line-protocol".into(),
            most_bytes: 32 << 20,
            patience: Duration::from_secs(25),
        }
    }
}

struct Gateway {
    client: Client,
    settings: Settings,
    /// One for each table that was written.
    feeds: Mutex<BTreeMap<String, Arc<Mutex<Feed>>>>,
    naming: Naming,
    done: std::sync::Mutex<Done>,
}

/// The live rows of one table.
struct Feed {
    producer: Producer,
    owed: Owed,
}

/// A server that runs until it is dropped.
#[derive(Debug)]
pub struct Running {
    pub address: SocketAddr,
    task: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn serve(lake: impl Into<Client>, settings: Settings) -> Result<Running> {
    let client = lake.into();
    let failed = |error: std::io::Error| Error::invalid(format!("{}: {error}", settings.bind));
    let listener = TcpListener::bind(&settings.bind).await.map_err(failed)?;
    let address = listener.local_addr().map_err(failed)?;
    if settings.token.is_none() && !address.ip().is_loopback() {
        return Err(Error::invalid("a gateway that others can reach needs a token"));
    }
    let gateway = Arc::new(Gateway {
        client,
        settings,
        feeds: Mutex::default(),
        naming: Naming::default(),
        done: std::sync::Mutex::default(),
    });
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            while connections.try_join_next().is_some() {}
            let Ok((stream, _)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let gateway = gateway.clone();
            connections.spawn(async move {
                let answer = service_fn(move |request| {
                    let gateway = gateway.clone();
                    async move { Ok::<_, std::convert::Infallible>(gateway.answer(request).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), answer).await;
            });
        }
    });
    Ok(Running { address, task })
}

type Answer = Response<Full<Bytes>>;

fn reply(status: StatusCode, kind: &str, body: impl Into<Bytes>) -> Answer {
    let mut answer = Response::new(Full::new(body.into()));
    *answer.status_mut() = status;
    if let Ok(kind) = kind.parse() {
        answer.headers_mut().insert(hyper::header::CONTENT_TYPE, kind);
    }
    answer
}

fn refuse(status: StatusCode, code: &str, message: &str) -> Answer {
    reply(status, "application/json", serde_json::json!({ "code": code, "message": message }).to_string())
}

/// What the error means for a client: whether to send the same again.
fn refuse_error(error: &Error) -> Answer {
    let message = error.to_string();
    match error {
        Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_) => {
            refuse(StatusCode::SERVICE_UNAVAILABLE, "unavailable", &message)
        }
        Error::NotFound(_) => refuse(StatusCode::NOT_FOUND, "not found", &message),
        Error::Forbidden(_) => refuse(StatusCode::FORBIDDEN, "forbidden", &message),
        Error::Claimed(_) => refuse(StatusCode::CONFLICT, "conflict", &message),
        _ => refuse(StatusCode::BAD_REQUEST, "invalid", &message),
    }
}

impl Gateway {
    async fn answer(self: Arc<Self>, request: Request<Incoming>) -> Answer {
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/health") => {
                reply(StatusCode::OK, "application/json", r#"{"name":"ticklake","status":"pass"}"#)
            }
            (&Method::GET | &Method::HEAD, "/ping") => reply(StatusCode::NO_CONTENT, "text/plain", ""),
            (&Method::GET, "/metrics") if self.knows(&request) => match render(&self.client).await {
                Ok(text) => reply(StatusCode::OK, "text/plain; version=0.0.4", text),
                Err(error) => refuse_error(&error),
            },
            (&Method::POST, "/api/v2/write" | "/write") if self.knows(&request) => match self.write(request).await {
                Ok(()) => reply(StatusCode::NO_CONTENT, "text/plain", ""),
                Err(answer) => *answer,
            },
            (_, "/metrics" | "/api/v2/write" | "/write") if !self.knows(&request) => {
                refuse(StatusCode::UNAUTHORIZED, "unauthorized", "a token is needed")
            }
            _ => refuse(StatusCode::NOT_FOUND, "not found", "there is nothing here"),
        }
    }

    fn knows(&self, request: &Request<Incoming>) -> bool {
        let Some(token) = &self.settings.token else { return true };
        let given = request.headers().get(hyper::header::AUTHORIZATION).and_then(|value| value.to_str().ok());
        let given = given.and_then(|value| value.split_once(' '));
        // Hashes take the same time, wherever they differ.
        let same = |given: &str| ticklake_control::hashed(given) == ticklake_control::hashed(token);
        given.is_some_and(|(kind, given)| {
            (kind.eq_ignore_ascii_case("token") || kind.eq_ignore_ascii_case("bearer")) && same(given)
        })
    }

    async fn write(self: Arc<Self>, request: Request<Incoming>) -> std::result::Result<(), Box<Answer>> {
        let query = request.uri().query().unwrap_or("");
        let precision = query.split('&').find_map(|pair| pair.strip_prefix("precision=")).unwrap_or("ns");
        let unit = match precision {
            "" | "n" | "ns" => 1,
            "u" | "us" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            _ => return Err(Box::new(refuse(StatusCode::BAD_REQUEST, "invalid", "no such precision"))),
        };
        let packed = request.headers().get(hyper::header::CONTENT_ENCODING).map(|value| value.as_bytes().to_vec());
        let large = || Box::new(refuse(StatusCode::PAYLOAD_TOO_LARGE, "request too large", "the body is too large"));
        let body = Limited::new(request.into_body(), self.settings.most_bytes).collect().await;
        let mut body = body.map_err(|_| large())?.to_bytes().to_vec();
        match packed.as_deref() {
            None | Some(b"identity") => {}
            Some(b"gzip") => {
                let mut plain = Vec::new();
                let most = self.settings.most_bytes as u64;
                let read = MultiGzDecoder::new(body.as_slice()).take(most + 1).read_to_end(&mut plain);
                read.map_err(|_| Box::new(refuse(StatusCode::BAD_REQUEST, "invalid", "the body is no gzip")))?;
                if plain.len() as u64 > most {
                    return Err(large());
                }
                body = plain;
            }
            Some(_) => {
                return Err(Box::new(refuse(StatusCode::BAD_REQUEST, "invalid", "the body may be gzip or plain")));
            }
        }
        // On its own, because it must come to an end also if the client gives up meanwhile.
        let work = tokio::spawn(async move { self.take_in(&body, unit).await });
        let written = work.await.unwrap_or_else(|error| Err(Error::Unavailable(error.to_string())));
        written.map_err(|error| Box::new(refuse_error(&error)))
    }

    fn done(&self) -> std::sync::MutexGuard<'_, Done> {
        self.done.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn take_in(&self, body: &[u8], unit: i64) -> Result<()> {
        let id = self.naming.id(&(body, unit));
        if self.done().has(id) {
            return Ok(());
        }
        let points = parse_lines(body, unit)?;
        let mut tables = BTreeMap::<String, Vec<&Point>>::new();
        for point in &points {
            let own = &point.measurement;
            let name = if own.contains('.') { own.clone() } else { format!("{}.{own}", self.settings.namespace) };
            tables.entry(name).or_default().push(point);
        }
        // All of them are checked before any is written.
        let mut batches = Vec::new();
        for (name, points) in tables {
            let table = self.client.table(&name).await?;
            let schema = arrow_schema(&*table.schema().await?)?;
            let rows = rows_of(&points, &table.spec().await?, &schema, SystemClock.now_us())?;
            let ids: Vec<Id> = points.iter().map(|point| self.naming.point(point)).collect();
            batches.push((name, rows, ids));
        }
        let mut taken = Vec::new();
        for (name, rows, ids) in batches {
            let feed = self.feed(&name).await?;
            {
                let mut feed = feed.lock().await;
                // The first try may have come to its end while this one waited.
                if self.done().has(id) {
                    return Ok(());
                }
                feed.take_in(&rows, &ids).await?;
            }
            taken.push((feed, ids));
        }
        // Without a time the same body can mean new points.
        if points.iter().all(|point| point.time.is_some()) {
            self.done().add(id);
        }
        for (feed, ids) in taken {
            feed.lock().await.owed.settle(&ids);
        }
        Ok(())
    }

    async fn feed(&self, table: &str) -> Result<Arc<Mutex<Feed>>> {
        let mut feeds = self.feeds.lock().await;
        if let Some(feed) = feeds.get(table) {
            return Ok(feed.clone());
        }
        let settings = ProducerSettings { patience: self.settings.patience, ..ProducerSettings::default() };
        let producer = self.client.producer(table, &self.settings.producer, settings).await?;
        let feed = Feed { producer, owed: Owed::default() };
        Ok(feeds.entry(table.to_owned()).or_insert(Arc::new(Mutex::new(feed))).clone())
    }
}

impl Feed {
    /// Write the points that were not taken in before, and wait until a node has all. In any case but a refusal they are
    /// owed to the client afterwards.
    async fn take_in(&mut self, rows: &RecordBatch, ids: &[Id]) -> Result<()> {
        self.owed.expire();
        let new: Vec<bool> = ids.iter().map(|id| !self.owed.take(*id)).collect();
        let written = if new.contains(&true) {
            let rows = filter_record_batch(rows, &new.clone().into());
            self.producer.write(&rows.map_err(|error| Error::invalid(error.to_string()))?).await
        } else {
            self.producer.receive().await
        };
        if matches!(written, Err(Error::Claimed(_) | Error::InvalidRequest(_))) {
            // The new ones went nowhere.
            let old: Vec<Id> = ids.iter().zip(&new).filter(|(_, new)| !**new).map(|(id, _)| *id).collect();
            self.owed.add(&old);
        } else {
            self.owed.add(ids);
        }
        written
    }
}
