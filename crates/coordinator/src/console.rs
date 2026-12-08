//! The JSON API behind the web console.
//!
//! `POST /api/query` with `{"sql": "..."}` runs the query like `POST /query`, but answers
//! with JSON a browser can read directly:
//!
//! - the result: column names, SQL types and rows, every value as text (`null` for NULL).
//!   At most [`MAX_ROWS`] rows are sent; `row_count` is the full count;
//! - the plan: the logical plan before and after the rewrite rules, the rules that fired,
//!   the stages of the distributed plan as trees of operators with the tasks each stage
//!   ran, and the plan as text;
//! - how long the query took.
//!
//! `EXPLAIN` answers with the plan alone. A failed query, or a request that is not such
//! JSON, answers with an error status and `{"error": "..."}`.
//!
//! `GET /api/tables` lists the tables queries can read, with their row counts and columns,
//! for the console's schema browser. `GET /api/examples` lists the TPC-H test queries in
//! `queries/`, for its Examples menu. `GET /api/cluster` checks every worker, for its
//! Cluster card.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Instant;

use adapters::Catalog;
use arrow::array::Array;
use arrow::error::ArrowError;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use axum::extract::rejection::JsonRejection;
use axum::extract::{Json, State};
use axum::response::{IntoResponse, Response};
use common::{LogicalPlan, PhysicalPlan};
use optimizer::hep::Firing;
use serde::Serialize;

use crate::error::{CoordinatorError, Result};
use crate::schedule::{
    Coordinator, ExplainedStage, Explanation, QueryResult, StageReport, WorkerStatus,
};
use crate::server::{QueryRequest, error_status};

/// The most rows sent to the browser for one query.
pub const MAX_ROWS: usize = 1000;

// ---- POST /api/query ------------------------------------------------------------------------

pub async fn query(
    State(coordinator): State<Arc<Coordinator>>,
    request: std::result::Result<Json<QueryRequest>, JsonRejection>,
) -> Response {
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let body = ErrorReply {
                error: rejection.body_text(),
            };
            return (rejection.status(), Json(body)).into_response();
        }
    };
    let start = Instant::now();
    let result = coordinator.query(&request.sql).await;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let reply = result.and_then(|result| match result {
        QueryResult::Rows(output, explanation) => Ok(ConsoleReply::Rows {
            table: table(&output.ipc)?,
            plan: PlanView::new(explanation, &output.stages),
            elapsed_ms,
        }),
        QueryResult::Explain(explanation) => Ok(ConsoleReply::Explain {
            plan: PlanView::new(explanation, &[]),
            elapsed_ms,
        }),
    });
    match reply {
        Ok(reply) => Json(reply).into_response(),
        Err(e) => {
            let body = ErrorReply {
                error: e.to_string(),
            };
            (error_status(&e), Json(body)).into_response()
        }
    }
}

/// A successful answer, tagged `"kind": "rows"` or `"kind": "explain"`.
#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ConsoleReply {
    Rows {
        #[serde(flatten)]
        table: Table,
        plan: PlanView,
        elapsed_ms: f64,
    },
    Explain {
        plan: PlanView,
        elapsed_ms: f64,
    },
}

/// The body of a failed query's answer.
#[derive(Debug, Serialize)]
pub struct ErrorReply {
    pub error: String,
}

// ---- The result as text ---------------------------------------------------------------------

/// A query result as text, ready to show.
#[derive(Debug, PartialEq, Serialize)]
pub struct Table {
    pub columns: Vec<String>,
    /// Each column's SQL type, such as `BIGINT` or `VARCHAR`.
    pub types: Vec<String>,
    /// The first [`MAX_ROWS`] rows; `None` is NULL.
    pub rows: Vec<Vec<Option<String>>>,
    /// How many rows the query returned, including those not sent.
    pub row_count: usize,
}

/// Reads a query result, an Arrow IPC stream, into text.
fn table(ipc: &[u8]) -> Result<Table> {
    let unreadable = |e: ArrowError| CoordinatorError::Result(e.to_string());
    let reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(unreadable)?;
    let schema = reader.schema();
    let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
    let types = schema
        .fields()
        .iter()
        .map(|f| match common::DataType::from_arrow(f.data_type()) {
            Ok(data_type) => data_type.to_string(),
            Err(_) => f.data_type().to_string(),
        })
        .collect();
    let mut rows = Vec::new();
    let mut row_count = 0;
    for batch in reader {
        let batch = batch.map_err(unreadable)?;
        row_count += batch.num_rows();
        let room = MAX_ROWS - rows.len();
        if room > 0 {
            let shown = batch.slice(0, room.min(batch.num_rows()));
            rows.extend(format_rows(&shown).map_err(unreadable)?);
        }
    }
    Ok(Table {
        columns,
        types,
        rows,
        row_count,
    })
}

fn format_rows(batch: &RecordBatch) -> Result<Vec<Vec<Option<String>>>, ArrowError> {
    let options = FormatOptions::default();
    let formatters = batch
        .columns()
        .iter()
        .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()?;
    let rows = (0..batch.num_rows())
        .map(|row| {
            batch
                .columns()
                .iter()
                .zip(&formatters)
                .map(|(column, formatter)| {
                    (!column.is_null(row)).then(|| formatter.value(row).to_string())
                })
                .collect()
        })
        .collect();
    Ok(rows)
}

// ---- The plan -------------------------------------------------------------------------------

/// How a query is planned, for drawing.
#[derive(Debug, PartialEq, Serialize)]
pub struct PlanView {
    /// The logical plan straight from the SQL.
    pub logical: PlanNode,
    /// The rewrite rules that fired, phase by phase.
    pub rules: Vec<RulePhase>,
    /// The logical plan after the rewrite rules.
    pub optimized: PlanNode,
    /// Which planner made the distributed plan.
    pub planner: String,
    /// The stages in the order they run; the last is the root.
    pub stages: Vec<StageView>,
    /// The plan as `EXPLAIN` prints it.
    pub text: String,
}

impl PlanView {
    /// The plan of `explanation`, with the tasks each stage ran if it was run.
    pub fn new(explanation: Explanation, runs: &[StageReport]) -> Self {
        let stages = explanation
            .stages
            .into_iter()
            .map(|stage| {
                let ran = runs
                    .iter()
                    .find(|run| run.stage == stage.id)
                    .map(|run| {
                        run.tasks
                            .iter()
                            .map(|(worker, partition, rows)| TaskRun {
                                worker: worker.clone(),
                                partition: *partition,
                                rows: *rows,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                StageView {
                    ran,
                    ..StageView::from(stage)
                }
            })
            .collect();
        PlanView {
            logical: logical_node(&explanation.logical),
            rules: rule_phases(&explanation.optimized.fired),
            optimized: logical_node(&explanation.optimized.plan),
            planner: explanation.planner,
            stages,
            text: explanation.text,
        }
    }
}

/// One stage of an explained plan, for drawing.
#[derive(Debug, PartialEq, Serialize)]
pub struct StageView {
    pub id: usize,
    pub tasks: String,
    /// The distribution the stage's output is exchanged with, such as `hash[$0]`; `None`
    /// for the root stage, whose output is the query result.
    pub output: Option<String>,
    pub plan: PlanNode,
    /// The tasks the stage ran; empty for `EXPLAIN`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ran: Vec<TaskRun>,
}

impl From<ExplainedStage> for StageView {
    fn from(stage: ExplainedStage) -> Self {
        StageView {
            id: stage.id,
            tasks: stage.tasks,
            output: stage.output.map(|d| d.to_string()),
            plan: plan_node(&stage.plan),
            ran: Vec::new(),
        }
    }
}

/// One task of a stage that ran.
#[derive(Debug, PartialEq, Serialize)]
pub struct TaskRun {
    /// The worker's URL.
    pub worker: String,
    /// The partition of the stage's table that the task read, if it read one.
    pub partition: Option<usize>,
    /// How many rows the task produced.
    pub rows: usize,
}

/// An operator in a stage's plan.
#[derive(Debug, PartialEq, Serialize)]
pub struct PlanNode {
    /// The operator, such as `HashJoin`.
    pub name: String,
    /// Its arguments as EXPLAIN prints them, one per item, such as `keys=[$0 = $9]`.
    pub details: Vec<String>,
    /// For a `StageInput`, the stage it reads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage: Option<usize>,
    pub children: Vec<PlanNode>,
}

/// A physical plan as a tree of nodes, each split from its EXPLAIN line `Name(arg, arg)`.
fn plan_node(plan: &PhysicalPlan) -> PlanNode {
    let stage = match plan {
        PhysicalPlan::StageInput { stage, .. } => Some(*stage),
        _ => None,
    };
    let children = plan.inputs().into_iter().map(plan_node).collect();
    node(&plan.describe(), stage, children)
}

/// A logical plan as a tree of nodes, like [`plan_node`].
fn logical_node(plan: &LogicalPlan) -> PlanNode {
    let children = plan.inputs().into_iter().map(logical_node).collect();
    node(&plan.describe(), None, children)
}

fn node(line: &str, stage: Option<usize>, children: Vec<PlanNode>) -> PlanNode {
    let (name, args) = match line.split_once('(') {
        Some((name, rest)) => (name, rest.strip_suffix(')').unwrap_or(rest)),
        None => (line, ""),
    };
    PlanNode {
        name: name.to_string(),
        details: split_arguments(args),
        stage,
        children,
    }
}

/// Splits `a=[x, y], b=[f(z)]` at the commas outside brackets: `a=[x, y]` and `b=[f(z)]`.
fn split_arguments(args: &str) -> Vec<String> {
    let mut items = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (i, c) in args.char_indices() {
        match c {
            '[' | '(' => depth += 1,
            ']' | ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                items.push(args[start..i].trim().to_string());
                start = i + 1;
            }
            _ => {}
        }
    }
    let last = args[start..].trim();
    if !last.is_empty() {
        items.push(last.to_string());
    }
    items
}

/// The rules that fired in one run of a rewrite phase, in order of first firing.
#[derive(Debug, PartialEq, Serialize)]
pub struct RulePhase {
    pub phase: String,
    pub rules: Vec<RuleCount>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct RuleCount {
    pub rule: String,
    /// How many times the rule rewrote the plan in this phase.
    pub count: usize,
}

/// Groups rule firings by phase, counting each rule's firings.
fn rule_phases(fired: &[Firing]) -> Vec<RulePhase> {
    let mut phases: Vec<RulePhase> = Vec::new();
    for firing in fired {
        if phases.last().is_none_or(|last| last.phase != firing.phase) {
            phases.push(RulePhase {
                phase: firing.phase.to_string(),
                rules: Vec::new(),
            });
        }
        let rules = &mut phases.last_mut().expect("just pushed").rules;
        match rules.iter_mut().find(|r| r.rule == firing.rule) {
            Some(count) => count.count += 1,
            None => rules.push(RuleCount {
                rule: firing.rule.to_string(),
                count: 1,
            }),
        }
    }
    phases
}

// ---- GET /api/tables ------------------------------------------------------------------------

/// One table in the schema browser.
#[derive(Debug, PartialEq, Serialize)]
pub struct TableInfo {
    pub name: String,
    /// The row count the planner estimates with.
    pub rows: u64,
    pub columns: Vec<ColumnInfo>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct ColumnInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

pub async fn tables(State(coordinator): State<Arc<Coordinator>>) -> Json<Vec<TableInfo>> {
    Json(table_list(coordinator.catalog()))
}

/// Every table in the catalog, sorted by name.
fn table_list(catalog: &Catalog) -> Vec<TableInfo> {
    catalog
        .table_names()
        .into_iter()
        .filter_map(|name| catalog.get(name).ok())
        .map(|table| TableInfo {
            name: table.name().to_string(),
            rows: table.statistics().row_count,
            columns: table
                .schema()
                .fields()
                .iter()
                .map(|field| ColumnInfo {
                    name: field.name.clone(),
                    data_type: field.data_type.to_string(),
                })
                .collect(),
        })
        .collect()
}

// ---- GET /api/cluster -----------------------------------------------------------------------

/// Each worker in the configured order: whether it is up, and how busy it has been.
pub async fn cluster(State(coordinator): State<Arc<Coordinator>>) -> Json<Vec<WorkerStatus>> {
    Json(coordinator.worker_status().await)
}

// ---- GET /api/examples ----------------------------------------------------------------------

/// The TPC-H test queries, compiled in, each with what it shows about the engine.
const EXAMPLES: [(&str, &str); 5] = [
    (
        include_str!("../../../queries/q1.sql"),
        "One table, aggregated into four groups",
    ),
    (
        include_str!("../../../queries/q3.sql"),
        "Three-way join, top 10 by revenue",
    ),
    (
        include_str!("../../../queries/q5.sql"),
        "Six-way join across the schema",
    ),
    (
        include_str!("../../../queries/q6.sql"),
        "One table, filtered down to a single sum",
    ),
    (
        include_str!("../../../queries/q10.sql"),
        "Four-way join, top 20 customers",
    ),
];

/// An example query for the Examples menu.
#[derive(Debug, PartialEq, Serialize)]
pub struct Example {
    /// Such as `TPC-H Q1`.
    pub name: String,
    /// Such as `Pricing summary report`.
    pub title: String,
    pub hint: String,
    pub sql: String,
}

pub async fn examples() -> Json<Vec<Example>> {
    Json(
        EXAMPLES
            .iter()
            .map(|(sql, hint)| example(sql, hint))
            .collect(),
    )
}

/// Takes the name and title from the query's first line, `-- TPC-H Q1: pricing summary
/// report`. A note in brackets at the end, like `(6-way join)`, is left to the hint.
fn example(sql: &str, hint: &str) -> Example {
    let first = sql.lines().next().unwrap_or("");
    let heading = first.strip_prefix("--").unwrap_or(first).trim();
    let (name, title) = heading.split_once(':').unwrap_or((heading, ""));
    let title = match title.trim().split_once(" (") {
        Some((title, note)) if note.ends_with(')') => title,
        _ => title.trim(),
    };
    let mut letters = title.chars();
    let title = match letters.next() {
        Some(c) => c.to_uppercase().chain(letters).collect(),
        None => String::new(),
    };
    Example {
        name: name.trim().to_string(),
        title,
        hint: hint.to_string(),
        sql: sql.trim_end().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::ipc::writer::StreamWriter;
    use serde_json::json;

    use super::*;

    fn ipc(batches: &[RecordBatch]) -> Vec<u8> {
        let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn batch(ids: Vec<i64>, names: Vec<Option<&str>>, prices: Vec<f64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("price", DataType::Float64, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(prices)),
        ];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    #[test]
    fn rows_become_text_with_nulls_kept() {
        let table = table(&ipc(&[batch(
            vec![1, 2],
            vec![Some("a"), None],
            vec![1.5, 2.0],
        )]))
        .unwrap();
        assert_eq!(table.columns, ["id", "name", "price"]);
        assert_eq!(table.types, ["BIGINT", "VARCHAR", "DOUBLE"]);
        let text = |s: &str| Some(s.to_string());
        assert_eq!(
            table.rows,
            [
                vec![text("1"), text("a"), text("1.5")],
                vec![text("2"), None, text("2.0")]
            ]
        );
        assert_eq!(table.row_count, 2);
    }

    #[test]
    fn at_most_max_rows_are_sent_but_all_are_counted() {
        let big = |start: i64| {
            let ids: Vec<i64> = (start..start + 700).collect();
            batch(ids, vec![None; 700], vec![0.0; 700])
        };
        let table = table(&ipc(&[big(0), big(700)])).unwrap();
        assert_eq!(table.rows.len(), MAX_ROWS);
        assert_eq!(table.row_count, 1400);
        assert_eq!(table.rows[MAX_ROWS - 1][0].as_deref(), Some("999"));
    }

    #[test]
    fn examples_are_named_from_their_first_line() {
        let q1 = example("-- TPC-H Q1: pricing summary report\nSELECT 1;\n", "hint");
        assert_eq!(q1.name, "TPC-H Q1");
        assert_eq!(q1.title, "Pricing summary report");
        assert_eq!(q1.sql, "-- TPC-H Q1: pricing summary report\nSELECT 1;");
        let q5 = example("-- TPC-H Q5: local supplier volume (6-way join)\n", "hint");
        assert_eq!(q5.title, "Local supplier volume");
        // Every query in queries/ has such a line.
        for (sql, hint) in EXAMPLES {
            let shown = example(sql, hint);
            assert!(shown.name.starts_with("TPC-H Q"), "{}", shown.name);
            assert!(!shown.title.is_empty(), "{}", shown.name);
        }
    }

    #[test]
    fn tables_are_listed_with_rows_and_columns() {
        let mut catalog = Catalog::new();
        let schema = common::Schema::new(vec![
            common::Field::qualified("orders", "o_id", common::DataType::Int64),
            common::Field::qualified("orders", "o_note", common::DataType::Utf8),
        ]);
        let rows = batch(vec![1, 2, 3], vec![None; 3], vec![0.0; 3])
            .project(&[0, 1])
            .unwrap();
        catalog.register(Arc::new(
            adapters::MemTable::try_new("orders", schema.clone(), vec![vec![rows]]).unwrap(),
        ));
        catalog.register(Arc::new(
            adapters::MemTable::try_new("empty", schema, vec![vec![]]).unwrap(),
        ));
        let list = table_list(&catalog);
        assert_eq!(
            list.iter()
                .map(|t| (t.name.as_str(), t.rows))
                .collect::<Vec<_>>(),
            [("empty", 0), ("orders", 3)]
        );
        assert_eq!(
            serde_json::to_value(&list[1].columns).unwrap(),
            json!([
                { "name": "o_id", "type": "BIGINT" },
                { "name": "o_note", "type": "VARCHAR" }
            ])
        );
    }

    #[test]
    fn arguments_split_at_commas_outside_brackets() {
        assert_eq!(
            split_arguments("keys=[$0 = $9, $1 = $10], filter=[f($2, $3)]"),
            ["keys=[$0 = $9, $1 = $10]", "filter=[f($2, $3)]"]
        );
        assert!(split_arguments("").is_empty());
    }

    #[test]
    fn plans_become_trees_that_point_at_their_stages() {
        let input = common::Schema::new(vec![common::Field::new("k", common::DataType::Int64)]);
        let plan = PhysicalPlan::Limit {
            input: Box::new(PhysicalPlan::StageInput {
                stage: 2,
                schema: input,
            }),
            fetch: 10,
        };
        let stage = StageView::from(ExplainedStage {
            id: 3,
            tasks: "1 task".into(),
            output: None,
            plan,
        });
        assert_eq!(
            serde_json::to_value(&stage).unwrap(),
            json!({
                "id": 3,
                "tasks": "1 task",
                "output": null,
                "plan": {
                    "name": "Limit",
                    "details": ["fetch=[10]"],
                    "children": [
                        { "name": "StageInput", "details": ["stage=[2]"], "stage": 2, "children": [] }
                    ]
                }
            })
        );
    }

    fn stage(id: usize) -> ExplainedStage {
        ExplainedStage {
            id,
            tasks: "1 task".into(),
            output: None,
            plan: PhysicalPlan::StageInput {
                stage: 0,
                schema: common::Schema::new(vec![]),
            },
        }
    }

    /// An explanation of a plan that only scans `t(k)`.
    fn explanation(stages: Vec<ExplainedStage>) -> Explanation {
        let schema = common::Schema::new(vec![common::Field::qualified(
            "t",
            "k",
            common::DataType::Int64,
        )]);
        let logical = LogicalPlan::scan("t", schema);
        Explanation {
            logical: logical.clone(),
            optimized: optimizer::Optimized {
                plan: logical,
                fired: vec![],
            },
            planner: "Planner: Volcano".into(),
            stages,
            text: "plan".into(),
        }
    }

    #[test]
    fn firings_are_counted_per_phase_run() {
        let fire = |phase, rule| Firing { phase, rule };
        let phases = rule_phases(&[
            fire("push filters", "FilterIntoJoin"),
            fire("push filters", "FilterIntoJoin"),
            fire("push filters", "FilterMerge"),
            fire("prune columns", "ProjectPrune"),
        ]);
        assert_eq!(
            serde_json::to_value(&phases).unwrap(),
            json!([
                {
                    "phase": "push filters",
                    "rules": [
                        { "rule": "FilterIntoJoin", "count": 2 },
                        { "rule": "FilterMerge", "count": 1 }
                    ]
                },
                { "phase": "prune columns", "rules": [{ "rule": "ProjectPrune", "count": 1 }] }
            ])
        );
    }

    #[test]
    fn a_run_plan_lists_each_stages_tasks() {
        let explanation = explanation(vec![stage(0), stage(1)]);
        let runs = [
            StageReport {
                stage: 0,
                tasks: vec![
                    ("http://w1".into(), Some(0), 5),
                    ("http://w2".into(), Some(1), 7),
                ],
            },
            StageReport {
                stage: 1,
                tasks: vec![("http://w1".into(), None, 12)],
            },
        ];
        let plan = PlanView::new(explanation, &runs);
        assert_eq!(
            serde_json::to_value(&plan.stages[0].ran).unwrap(),
            json!([
                { "worker": "http://w1", "partition": 0, "rows": 5 },
                { "worker": "http://w2", "partition": 1, "rows": 7 }
            ])
        );
        assert_eq!(plan.stages[1].ran[0].rows, 12);
    }

    #[test]
    fn replies_are_tagged_by_kind() {
        let reply = ConsoleReply::Explain {
            plan: PlanView::new(explanation(vec![]), &[]),
            elapsed_ms: 1.0,
        };
        let scan = json!({
            "name": "Scan",
            "details": ["table=[t]", "columns=[k]"],
            "children": []
        });
        assert_eq!(
            serde_json::to_value(&reply).unwrap(),
            json!({
                "kind": "explain",
                "plan": {
                    "logical": scan,
                    "rules": [],
                    "optimized": scan,
                    "planner": "Planner: Volcano",
                    "stages": [],
                    "text": "plan"
                },
                "elapsed_ms": 1.0
            })
        );
    }
}
