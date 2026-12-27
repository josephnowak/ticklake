//! Arrow Flight SQL, for ADBC, the JDBC driver and other clients.
//!
//! A statement is planned when a client asks for it, and it runs when the client takes the result. Beyond the loopback
//! interface the server needs a token.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult,
    Any, CommandGetCatalogs, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables,
    CommandPreparedStatementQuery, CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, IpcMessage, SchemaAsIpc,
    Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::SchemaRef;
use datafusion::prelude::DataFrame;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use prost::Message;
use ticklake_core::{Error, Result as OwnResult};
use ticklake_table::arrow_schema;
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use crate::Sql;

/// Results and statements that nobody takes are forgotten after this.
const FORGET: Duration = Duration::from_secs(600);
/// And so many can wait.
const MOST: usize = 1_000;

struct Waiting<T> {
    kept: Mutex<HashMap<String, (Instant, T)>>,
}

impl<T: Clone> Waiting<T> {
    fn new() -> Self {
        Self { kept: Mutex::default() }
    }

    fn keep(&self, value: T) -> Result<String, Status> {
        let handle = ticklake_store::random_id().map_err(status)?;
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.retain(|_, (since, _)| since.elapsed() < FORGET);
        if kept.len() >= MOST {
            return Err(Status::resource_exhausted("too many statements are open"));
        }
        kept.insert(handle.clone(), (Instant::now(), value));
        Ok(handle)
    }

    fn get(&self, handle: &[u8], last: bool) -> Result<T, Status> {
        let handle = String::from_utf8_lossy(handle).into_owned();
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let found = if last { kept.remove(&handle) } else { kept.get(&handle).cloned() };
        found.map(|(_, value)| value).ok_or_else(|| Status::not_found("the statement is not open any more"))
    }
}

#[derive(Clone)]
struct Service {
    sql: Sql,
    token: Option<Arc<str>>,
    /// Each ticket gives its result once.
    results: Arc<Waiting<DataFrame>>,
    prepared: Arc<Waiting<String>>,
    info: Arc<SqlInfoData>,
}

fn status(error: Error) -> Status {
    let message = error.to_string();
    match error {
        Error::InvalidRequest(_) => Status::invalid_argument(message),
        Error::NotFound(_) => Status::not_found(message),
        Error::Forbidden(_) => Status::permission_denied(message),
        Error::Unavailable(_) | Error::Storage(_) => Status::unavailable(message),
        _ => Status::internal(message),
    }
}

type Data = <Service as FlightService>::DoGetStream;

fn send(
    schema: SchemaRef,
    rows: impl Stream<Item = Result<RecordBatch, FlightError>> + Send + 'static,
) -> Response<Data> {
    let data = FlightDataEncoderBuilder::new().with_schema(schema).build(rows).map_err(Status::from);
    Response::new(Box::pin(data))
}

fn send_one(rows: Result<RecordBatch, impl std::fmt::Display>) -> Result<Response<Data>, Status> {
    let rows = rows.map_err(|error| Status::internal(error.to_string()))?;
    Ok(send(rows.schema(), stream::iter([Ok(rows)])))
}

fn info(
    descriptor: FlightDescriptor,
    schema: &SchemaRef,
    ticket: impl ProstMessageExt,
) -> Result<Response<FlightInfo>, Status> {
    let endpoint = FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec()));
    let info = FlightInfo::new().try_with_schema(schema).map_err(|error| Status::internal(error.to_string()))?;
    Ok(Response::new(info.with_endpoint(endpoint).with_descriptor(descriptor)))
}

impl Service {
    fn check<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let Some(token) = &self.token else { return Ok(()) };
        let given = request.metadata().get("authorization").and_then(|value| value.to_str().ok());
        let given =
            given.and_then(|value| value.split_once(' ')).filter(|(kind, _)| kind.eq_ignore_ascii_case("bearer"));
        // Hashes take the same time, wherever they differ.
        let hash = |text: &str| ticklake_control::hashed(text);
        if given.is_some_and(|(_, given)| hash(given) == hash(token)) {
            return Ok(());
        }
        Err(Status::unauthenticated("a bearer token is needed"))
    }

    async fn plan(&self, statement: &str, descriptor: FlightDescriptor) -> Result<Response<FlightInfo>, Status> {
        let frame = self.sql.prepare(statement).await.map_err(status)?;
        let schema = frame.schema().inner().clone();
        let handle = self.results.keep(frame)?;
        info(descriptor, &schema, TicketStatementQuery { statement_handle: handle.into_bytes().into() })
    }
}

#[tonic::async_trait]
impl FlightSqlService for Service {
    type FlightService = Self;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>, Status> {
        self.check(&request)?;
        let answer = HandshakeResponse { protocol_version: 0, payload: Default::default() };
        Ok(Response::new(Box::pin(stream::iter([Ok(answer)]))))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        self.plan(&query.query, request.into_inner()).await
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        let frame = self.results.get(&ticket.statement_handle, true)?;
        let schema = frame.schema().inner().clone();
        let rows = frame.execute_stream().await.map_err(|error| status(crate::failed(error)))?;
        Ok(send(schema, rows.map_err(|error| FlightError::from(status(crate::failed(error))))))
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        self.check(&request)?;
        let frame = self.sql.prepare(&query.query).await.map_err(status)?;
        let options = IpcWriteOptions::default();
        let message = SchemaAsIpc::new(frame.schema().as_arrow(), &options).try_into();
        let IpcMessage(schema) =
            message.map_err(|error: arrow_schema::ArrowError| Status::internal(error.to_string()))?;
        let handle = self.prepared.keep(query.query)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.into_bytes().into(),
            dataset_schema: schema,
            parameter_schema: Default::default(),
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        self.check(&request)?;
        let _ = self.prepared.get(&query.prepared_statement_handle, true);
        Ok(())
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        let statement = self.prepared.get(&query.prepared_statement_handle, false)?;
        self.plan(&statement, request.into_inner()).await
    }

    async fn do_put_prepared_statement_query(
        &self,
        _: CommandPreparedStatementQuery,
        _: Request<PeekableFlightDataStream>,
    ) -> Result<arrow_flight::sql::DoPutPreparedStatementResult, Status> {
        Err(Status::unimplemented("statements have no parameters"))
    }

    // What the tools ask first.

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        info(request.into_inner(), &query.into_builder().schema(), query)
    }

    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        let mut rows = query.into_builder();
        rows.append("ticklake");
        send_one(rows.build())
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        info(request.into_inner(), &query.clone().into_builder().schema(), query)
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        let mut rows = query.into_builder();
        let tables = self.sql.client().tables().await.map_err(status)?;
        let names: std::collections::BTreeSet<&str> = tables.iter().filter_map(|name| name.split('.').next()).collect();
        for name in names {
            rows.append("ticklake", name);
        }
        send_one(rows.build())
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        info(request.into_inner(), &query.clone().into_builder().schema(), query)
    }

    async fn do_get_tables(&self, query: CommandGetTables, request: Request<Ticket>) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        let mut rows = query.into_builder();
        for name in self.sql.client().tables().await.map_err(status)? {
            let Some((namespace, short)) = name.split_once('.') else { continue };
            let table = self.sql.client().table(&name).await.map_err(status)?;
            let schema = arrow_schema(&*table.schema().await.map_err(status)?).map_err(status)?;
            rows.append("ticklake", namespace, short, "TABLE", &schema)
                .map_err(|error| Status::internal(error.to_string()))?;
        }
        send_one(rows.build())
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        info(request.into_inner(), &query.into_builder().schema(), query)
    }

    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        let mut rows = query.into_builder();
        rows.append("TABLE");
        send_one(rows.build())
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        let schema = query.clone().into_builder(&self.info).schema();
        info(request.into_inner(), &schema, query)
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<Data>, Status> {
        self.check(&request)?;
        send_one(query.into_builder(&self.info).build())
    }

    async fn do_get_fallback(&self, _: Request<Ticket>, message: Any) -> Result<Response<Data>, Status> {
        Err(Status::unimplemented(format!("nothing for {}", message.type_url)))
    }

    async fn register_sql_info(&self, _: i32, _: &SqlInfo) {}
}

/// A server that runs until it is dropped.
#[derive(Debug)]
pub struct FlightServer {
    pub address: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FlightServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Serve SQL over Arrow Flight. With a certificate and its key (PEM) the traffic is encrypted.
pub async fn serve_flight(
    sql: Sql,
    bind: &str,
    token: Option<String>,
    certificate: Option<(Vec<u8>, Vec<u8>)>,
) -> OwnResult<FlightServer> {
    let failed = |error: &dyn std::fmt::Display| Error::invalid(format!("flight: {error}"));
    let listener = TcpListener::bind(bind).await.map_err(|error| failed(&error))?;
    let address = listener.local_addr().map_err(|error| failed(&error))?;
    if token.is_none() && !address.ip().is_loopback() {
        return Err(Error::invalid("a server that others can reach needs a token"));
    }
    let mut about = SqlInfoDataBuilder::new();
    about.append(SqlInfo::FlightSqlServerName, "Ticklake");
    about.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    about.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
    about.append(SqlInfo::FlightSqlServerReadOnly, true);
    let service = Service {
        sql,
        token: token.map(Into::into),
        results: Arc::new(Waiting::new()),
        prepared: Arc::new(Waiting::new()),
        info: Arc::new(about.build().map_err(|error| failed(&error))?),
    };
    let mut server = Server::builder();
    if let Some((certificate, key)) = certificate {
        let identity = tonic::transport::Identity::from_pem(certificate, key);
        let tls = tonic::transport::ServerTlsConfig::new().identity(identity);
        server = server.tls_config(tls).map_err(|error| failed(&error))?;
    }
    let router = server.add_service(FlightServiceServer::new(service));
    let incoming = stream::unfold(listener, |listener| async move {
        let accepted = listener.accept().await.map(|(stream, _)| stream);
        Some((accepted, listener))
    });
    let task = tokio::spawn(async move {
        let _ = router.serve_with_incoming(incoming.boxed()).await;
    });
    Ok(FlightServer { address, task })
}
