//! SQL over a lake: every table is `namespace.table`, with the rows that are not in Iceberg yet.
//!
//! DataFusion plans and runs the statements. Filters on the key, the cluster and the time become the lookup of the read, so
//! only the files and the nodes that can have such rows are asked. The files are read straight from the store by the process
//! that runs the statement, and stream through the plan; a node only gives the rows that it has not published yet. What a
//! statement holds in memory is what its sorts, groups and joins need. Each table is captured when the statement starts. Statements only read: DDL, DML and `SET` are refused.

mod flight;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::datasource::TableType;
use datafusion::execution::context::SQLOptions;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};
use ticklake_core::{Component, Error, Result};
use ticklake_node::{Client, Plan};
use ticklake_table::{Selection, TableSpec, Together, arrow_schema, named};

pub use flight::{FlightServer, serve_flight};

fn failed(error: DataFusionError) -> Error {
    match error {
        DataFusionError::External(inner) => match inner.downcast::<Error>() {
            Ok(own) => *own,
            Err(other) => Error::invalid(format!("sql: {other}")),
        },
        DataFusionError::Context(_, inner) => failed(*inner),
        other => Error::invalid(format!("sql: {other}")),
    }
}

/// Runs statements on a lake.
#[derive(Clone, Debug)]
pub struct Sql {
    client: Client,
    runtime: Arc<RuntimeEnv>,
}

impl Sql {
    /// Of a `ticklake::Lake`, or a client of one.
    pub fn new(lake: impl Into<Client>) -> Self {
        Self { client: lake.into(), runtime: Arc::default() }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Give sorts, groups and joins so many bytes of memory. What needs more goes to temporary files.
    pub fn with_memory(mut self, bytes: usize) -> Result<Self> {
        self.runtime = RuntimeEnvBuilder::new().with_memory_limit(bytes, 1.0).build_arc().map_err(failed)?;
        Ok(self)
    }

    async fn context(&self) -> Result<SessionContext> {
        let config =
            SessionConfig::new().with_information_schema(true).with_default_catalog_and_schema("ticklake", "public");
        let context = SessionContext::new_with_config_rt(config, self.runtime.clone());
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let mut schemas = BTreeMap::from([("public".to_owned(), BTreeSet::new())]);
        for name in self.client.tables().await? {
            if let Some((namespace, short)) = name.split_once('.') {
                schemas.entry(namespace.to_owned()).or_default().insert(short.to_owned());
            }
        }
        for (namespace, tables) in schemas {
            let schema = Namespace { client: self.client.clone(), name: namespace.clone(), tables };
            catalog.register_schema(&namespace, Arc::new(schema)).map_err(failed)?;
        }
        context.register_catalog("ticklake", catalog);
        Ok(context)
    }

    /// Plan a statement. Nothing is read until it runs.
    pub async fn prepare(&self, statement: &str) -> Result<DataFrame> {
        let options = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        self.context().await?.sql_with_options(statement, options).await.map_err(failed)
    }

    /// Run a statement, and give its rows as they come.
    pub async fn stream(&self, statement: &str) -> Result<(SchemaRef, BoxStream<'static, Result<RecordBatch>>)> {
        let frame = self.prepare(statement).await?;
        let schema = frame.schema().inner().clone();
        let rows = frame.execute_stream().await.map_err(failed)?;
        Ok((schema, rows.map_err(failed).boxed()))
    }

    /// Run a statement. The schema is there also if it gives no rows.
    pub async fn query(&self, statement: &str) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let frame = self.prepare(statement).await?;
        let schema = frame.schema().inner().clone();
        Ok((schema, frame.collect().await.map_err(failed)?))
    }
}

/// The tables of a namespace. Only those that a statement names are loaded.
#[derive(Debug)]
struct Namespace {
    client: Client,
    name: String,
    tables: BTreeSet<String>,
}

#[async_trait]
impl SchemaProvider for Namespace {
    fn table_names(&self) -> Vec<String> {
        self.tables.iter().cloned().collect()
    }

    async fn table(&self, short: &str) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        if !self.tables.contains(short) {
            return Ok(None);
        }
        let open = async {
            let name = format!("{}.{short}", self.name);
            let table = self.client.table(&name).await?;
            let schema = arrow_schema(&*table.schema().await?)?;
            Ok(LakeTable { schema, spec: table.spec().await?, client: self.client.clone(), name })
        };
        let table = open.await.map_err(external)?;
        Ok(Some(Arc::new(table)))
    }

    fn table_exist(&self, short: &str) -> bool {
        self.tables.contains(short)
    }
}

fn external(error: Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Some chunks of a table, one after another.
#[derive(Debug)]
struct Part {
    plan: Arc<Plan>,
    chunks: Vec<usize>,
    schema: SchemaRef,
}

impl PartitionStream for Part {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (plan, schema) = (self.plan.clone(), self.schema.clone());
        let rows = stream::iter(self.chunks.clone()).flat_map(move |at| plan.stream(&plan.chunks[at], 1));
        let rows = rows.map(move |rows| rows.and_then(|rows| named(&schema, &rows)).map_err(external));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
    }
}

/// A table of the lake.
#[derive(Debug)]
struct LakeTable {
    client: Client,
    name: String,
    spec: TableSpec,
    schema: SchemaRef,
}

#[async_trait]
impl TableProvider for LakeTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Everything helps to read less, and DataFusion filters again what it gets.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let mut selection = Selection::default();
        for filter in filters {
            narrow(filter, &self.spec, &self.schema, &mut selection);
        }
        // Without any column a count still needs the rows.
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let wanted = match projection.map(Vec::as_slice) {
            Some([]) => &[0],
            Some(places) => places,
            None => &all,
        };
        let plan = async {
            let table = self.client.table(&self.name).await?;
            let columns: Vec<&str> = wanted.iter().map(|&at| self.schema.field(at).name().as_str()).collect();
            let lookup = selection.lookup(&self.spec, &*table.schema().await?)?.select(&columns);
            let schema = Arc::new(self.schema.project(wanted).map_err(arrow)?);
            Ok((schema, Arc::new(self.client.plan(&self.name, &lookup, Together::Cells).await?)))
        };
        let (schema, plan) = plan.await.map_err(external)?;
        // The largest first, each to who has the least.
        let mut order: Vec<usize> = (0..plan.chunks.len()).collect();
        order.sort_by_key(|&at| std::cmp::Reverse(plan.chunks[at].stored_rows));
        let count = session.config().target_partitions().clamp(1, order.len().max(1));
        let mut parts = vec![(0, Vec::new()); count];
        for at in order {
            if let Some((rows, chunks)) = parts.iter_mut().min_by_key(|(rows, _)| *rows) {
                *rows += plan.chunks[at].stored_rows + 1;
                chunks.push(at);
            }
        }
        let part = |(_, chunks)| -> Arc<dyn PartitionStream> {
            Arc::new(Part { plan: plan.clone(), chunks, schema: schema.clone() })
        };
        let parts = parts.into_iter().map(part).collect();
        let none = projection.filter(|places| places.is_empty());
        Ok(Arc::new(StreamingTableExec::try_new(schema.clone(), parts, none, None, false, limit)?))
    }
}

fn arrow(error: arrow_schema::ArrowError) -> Error {
    Error::invalid(format!("arrow: {error}"))
}

/// Make a selection smaller by a condition, if it says something about the identity or the time. What it cannot use only
/// means that more is read.
fn narrow(filter: &Expr, spec: &TableSpec, schema: &SchemaRef, selection: &mut Selection) {
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => {
            narrow(left, spec, schema, selection);
            narrow(right, spec, schema, selection);
        }
        Expr::Between(between) if !between.negated => {
            if is_time(&between.expr, spec)
                && let (Some(low), Some(high)) =
                    (time_of(&between.low, spec, schema), time_of(&between.high, spec, schema))
            {
                selection.from = selection.from.max(Some(low));
                until(selection, high.saturating_add(1));
            }
        }
        other => {
            if let Some((name, values)) = values_of(other, spec) {
                let values = match selection.values.remove(&name) {
                    Some(known) => known.intersection(&values).cloned().collect(),
                    None => values,
                };
                selection.values.insert(name, values);
            } else if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = other {
                let (op, bound) = if is_time(left, spec) {
                    (*op, right)
                } else if is_time(right, spec) {
                    let Some(op) = op.swap() else { return };
                    (op, left)
                } else {
                    return;
                };
                let Some(time) = time_of(bound, spec, schema) else { return };
                match op {
                    Operator::Gt => selection.from = selection.from.max(Some(time.saturating_add(1))),
                    Operator::GtEq => selection.from = selection.from.max(Some(time)),
                    Operator::Lt => until(selection, time),
                    Operator::LtEq => until(selection, time.saturating_add(1)),
                    Operator::Eq => {
                        selection.from = selection.from.max(Some(time));
                        until(selection, time.saturating_add(1));
                    }
                    _ => {}
                }
            }
        }
    }
}

fn until(selection: &mut Selection, time: i64) {
    selection.until = Some(selection.until.map_or(time, |known| known.min(time)));
}

fn column_of(expression: &Expr) -> Option<&str> {
    match expression {
        Expr::Column(column) => Some(&column.name),
        // DataFusion casts a column to compare it. Of an integer or of text that changes nothing here.
        Expr::Cast(cast) => column_of(&cast.expr),
        Expr::TryCast(cast) => column_of(&cast.expr),
        Expr::Alias(alias) => column_of(&alias.expr),
        _ => None,
    }
}

fn is_time(expression: &Expr, spec: &TableSpec) -> bool {
    // A cast of the time may round it, and then the bound would be another one.
    matches!(expression, Expr::Column(column) if Some(&column.name) == spec.time.as_ref())
}

fn part_of(expression: &Expr) -> Option<Component> {
    let Expr::Literal(value, _) = expression else { return None };
    if let Some(text) = value.try_as_str().flatten() {
        return Some(text.into());
    }
    match value.cast_to(&DataType::Int64).ok()? {
        // 1.5 is no key, and must not become 1.
        ScalarValue::Int64(Some(number)) if value.data_type().is_integer() => Some(number.into()),
        _ => None,
    }
}

/// The values of a column of the identity that a condition allows.
fn values_of(expression: &Expr, spec: &TableSpec) -> Option<(String, BTreeSet<Component>)> {
    let known = |name: &str| spec.identity().contains(&name).then(|| name.to_owned());
    match expression {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => {
            let (column, value) = if column_of(left).is_some() { (left, right) } else { (right, left) };
            Some((known(column_of(column)?)?, BTreeSet::from([part_of(value)?])))
        }
        Expr::InList(InList { expr, list, negated: false }) => {
            Some((known(column_of(expr)?)?, list.iter().map(part_of).collect::<Option<_>>()?))
        }
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            let ((name, mut values), (other, more)) = (values_of(left, spec)?, values_of(right, spec)?);
            values.extend(more);
            (name == other).then_some((name, values))
        }
        _ => None,
    }
}

/// A literal in the unit of the time column, if nothing of it is lost.
fn time_of(expression: &Expr, spec: &TableSpec, schema: &SchemaRef) -> Option<i64> {
    let Expr::Literal(value, _) = expression else { return None };
    let kind = schema.field_with_name(spec.time.as_deref()?).ok()?.data_type();
    let cast = value.cast_to(kind).ok()?;
    // Finer bounds would be cut.
    if cast.cast_to(&value.data_type()).ok()? != *value {
        return None;
    }
    match (cast, kind) {
        (ScalarValue::Date32(Some(day)), _) => Some(i64::from(day)),
        (ScalarValue::TimestampMicrosecond(Some(time), _), DataType::Timestamp(TimeUnit::Microsecond, _)) => Some(time),
        (ScalarValue::TimestampNanosecond(Some(time), _), DataType::Timestamp(TimeUnit::Nanosecond, _)) => Some(time),
        _ => None,
    }
}
