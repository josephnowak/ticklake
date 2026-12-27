//! The state of a cluster in the text format of Prometheus.

use std::fmt::Write;

use ticklake_core::Result;
use ticklake_node::Client;

struct Page(String);

impl Page {
    fn metric(&mut self, name: &str, help: &str, rows: &[(Vec<(&str, &str)>, f64)]) {
        let kind = if name.ends_with("_total") { "counter" } else { "gauge" };
        // Writing to a string cannot fail.
        let _ = writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (labels, value) in rows {
            let labels: Vec<String> = labels
                .iter()
                .map(|(label, text)| {
                    let text = text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
                    format!("{label}=\"{text}\"")
                })
                .collect();
            let _ = writeln!(self.0, "{name}{{{}}} {value}", labels.join(","));
        }
    }
}

/// Ask every node and the store.
pub async fn render(client: &Client) -> Result<String> {
    let nodes = client.nodes().await?;
    let mut page = Page(String::new());
    let up = nodes.iter().map(|(name, (_, state))| (vec![("node", &**name)], f64::from(u8::from(state.is_some()))));
    page.metric("ticklake_node_up", "Whether the node answers.", &up.collect::<Vec<_>>());
    let states: Vec<_> =
        nodes.iter().filter_map(|(name, (member, state))| Some((&**name, member, state.as_ref()?))).collect();
    let each = |value: &dyn Fn(&ticklake_node::NodeState) -> f64| -> Vec<_> {
        states.iter().map(|(name, _, state)| (vec![("node", *name)], value(state))).collect()
    };
    page.metric(
        "ticklake_node_scheduler",
        "Whether the node is the scheduler.",
        &each(&|state| f64::from(u8::from(state.leads))),
    );
    page.metric("ticklake_node_memory_bytes", "Rows in the memory of the node.", &each(&|state| state.memory as f64));
    page.metric(
        "ticklake_node_store_silence_seconds",
        "Since when the node has not reached the store.",
        &each(&|state| state.cut_off_ms as f64 / 1e3),
    );
    let limits: Vec<_> =
        states.iter().map(|(name, member, _)| (vec![("node", *name)], member.memory_bytes as f64)).collect();
    page.metric("ticklake_node_memory_limit_bytes", "The memory that the node may use for rows.", &limits);

    let tables = |value: &dyn Fn(&ticklake_node::TableState) -> f64| -> Vec<_> {
        let rows = states.iter().flat_map(|(name, _, state)| {
            state.tables.iter().map(|table| (vec![("node", *name), ("table", table.table.as_str())], value(table)))
        });
        rows.collect()
    };
    page.metric(
        "ticklake_table_pending_bytes",
        "Rows that are not in the store yet.",
        &tables(&|table| table.pending_bytes as f64),
    );
    page.metric(
        "ticklake_table_pending_seconds",
        "The age of the oldest row that is not in the store yet.",
        &tables(&|table| table.pending_ms as f64 / 1e3),
    );
    page.metric(
        "ticklake_table_batches",
        "Batches that this life of the node has accepted.",
        &tables(&|table| table.last as f64),
    );
    page.metric(
        "ticklake_table_durable_batches",
        "Of those, the ones in the store.",
        &tables(&|table| table.durable as f64),
    );
    page.metric("ticklake_table_subscribers", "Places of subscribers.", &tables(&|table| table.watches as f64));
    let work = |value: &dyn Fn(&ticklake_node::WorkState) -> Option<f64>| -> Vec<_> {
        let rows = states.iter().flat_map(|(name, _, state)| {
            state.work.iter().filter_map(|work| {
                Some((vec![("node", *name), ("work", &*work.work), ("table", &*work.table)], value(work)?))
            })
        });
        rows.collect()
    };
    page.metric(
        "ticklake_node_failures_total",
        "Tries that failed of what the node does by itself. Some fail while a cluster changes.",
        &work(&|work| Some(work.failures as f64)),
    );
    page.metric(
        "ticklake_node_failing_seconds",
        "For how long it has failed without a success. 0 if it works. Alert on this.",
        &work(&|work| Some(work.failing_ms as f64 / 1e3)),
    );
    page.metric(
        "ticklake_node_worked_seconds",
        "How long ago it worked.",
        &work(&|work| work.worked_ms.map(|ms| ms as f64 / 1e3)),
    );
    let mut waiting = Vec::new();
    for table in client.tables().await? {
        waiting.push((table.clone(), client.unpromoted(&table).await?));
    }
    let rows: Vec<_> = waiting.iter().map(|(table, count)| (vec![("table", table.as_str())], *count as f64)).collect();
    page.metric("ticklake_table_unpromoted_segments", "Segments in the store that Iceberg does not have yet.", &rows);
    Ok(page.0)
}
