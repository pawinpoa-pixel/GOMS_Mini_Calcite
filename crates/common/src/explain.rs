//! `EXPLAIN` output: a logical or physical plan printed as an indented tree, one node per
//! line.
//!
//! The format follows Calcite's: the node name, then its arguments in brackets, with
//! children indented below their parent. Columns appear as `$n`, the position in the
//! node's input.
//!
//! ```text
//! Limit(fetch=[10])
//!   Sort(keys=[$1 DESC, $2 ASC])
//!     Aggregate(group=[$0, $1], revenue=[SUM($2)])
//!       Scan(table=[orders], columns=[o_orderkey, o_orderdate, o_totalprice])
//! ```

use std::fmt;

use crate::expr::{AggregateCall, Expr, SortKey};
use crate::logical::LogicalPlan;
use crate::physical::{AggregateMode, PhysicalPlan};
use crate::types::Schema;

impl LogicalPlan {
    /// The plan as an indented tree, one node per line, ending in a newline.
    pub fn explain(&self) -> String {
        let mut out = String::new();
        write_tree(self, 0, &mut out);
        out
    }

    /// A one-line description of this node alone, without its children.
    pub fn describe(&self) -> String {
        match self {
            LogicalPlan::Scan { table, schema } => scan(table, schema),
            LogicalPlan::Filter { predicate, .. } => format!("Filter(condition=[{predicate}])"),
            LogicalPlan::Project { exprs, names, .. } => {
                format!("Project({})", project_items(exprs, names))
            }
            LogicalPlan::Join { condition, .. } => format!("Join(condition=[{condition}])"),
            LogicalPlan::Aggregate { group_by, aggs, .. } => {
                format!("Aggregate({})", aggregate_items(group_by, aggs))
            }
            LogicalPlan::Sort { keys, .. } => format!("Sort(keys=[{}])", sort_keys(keys)),
            LogicalPlan::Limit { fetch, .. } => format!("Limit(fetch=[{fetch}])"),
        }
    }
}

impl PhysicalPlan {
    /// The plan as an indented tree, one node per line, ending in a newline.
    ///
    /// Hash join keys are printed as equalities over the combined row, like the logical
    /// Join's condition: `keys=[$0 = $9]` means left column 0 equals right column 0 when
    /// the left input has 9 columns.
    pub fn explain(&self) -> String {
        let mut out = String::new();
        write_physical_tree(self, 0, &mut out);
        out
    }

    /// A one-line description of this node alone, without its children.
    pub fn describe(&self) -> String {
        match self {
            PhysicalPlan::Scan { table, schema } => scan(table, schema),
            PhysicalPlan::Filter { predicate, .. } => format!("Filter(condition=[{predicate}])"),
            PhysicalPlan::Project { exprs, names, .. } => {
                format!("Project({})", project_items(exprs, names))
            }
            PhysicalPlan::HashJoin {
                left,
                left_keys,
                right_keys,
                filter,
                ..
            } => {
                let width = left.schema().map(|s| s.len()).unwrap_or(0);
                let keys: Vec<String> = left_keys
                    .iter()
                    .zip(right_keys)
                    .map(|(l, r)| format!("${l} = ${}", r + width))
                    .collect();
                let mut items = vec![format!("keys=[{}]", keys.join(", "))];
                if let Some(filter) = filter {
                    items.push(format!("filter=[{filter}]"));
                }
                format!("HashJoin({})", items.join(", "))
            }
            PhysicalPlan::HashAggregate {
                group_by,
                aggs,
                mode,
                ..
            } => {
                let mode = match mode {
                    AggregateMode::Single => "",
                    AggregateMode::Partial => "mode=[partial], ",
                    AggregateMode::Final => "mode=[final], ",
                };
                format!("HashAggregate({mode}{})", aggregate_items(group_by, aggs))
            }
            PhysicalPlan::Sort { keys, .. } => format!("Sort(keys=[{}])", sort_keys(keys)),
            PhysicalPlan::TopN { keys, fetch, .. } => {
                format!("TopN(keys=[{}], fetch=[{fetch}])", sort_keys(keys))
            }
            PhysicalPlan::Limit { fetch, .. } => format!("Limit(fetch=[{fetch}])"),
            PhysicalPlan::Exchange { distribution, .. } => {
                format!("Exchange(distribution=[{distribution}])")
            }
            PhysicalPlan::StageInput { stage, .. } => format!("StageInput(stage=[{stage}])"),
        }
    }
}

/// A Scan lists the columns it reads: all of the table's at first, fewer after pruning.
fn scan(table: &str, schema: &Schema) -> String {
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
    format!("Scan(table=[{table}], columns=[{}])", columns.join(", "))
}

fn project_items(exprs: &[Expr], names: &[String]) -> String {
    let items: Vec<String> = names
        .iter()
        .zip(exprs)
        .map(|(name, expr)| format!("{name}=[{expr}]"))
        .collect();
    items.join(", ")
}

fn aggregate_items(group_by: &[usize], aggs: &[AggregateCall]) -> String {
    let groups: Vec<String> = group_by.iter().map(|i| format!("${i}")).collect();
    let mut items = vec![format!("group=[{}]", groups.join(", "))];
    items.extend(aggs.iter().map(|agg| format!("{}=[{agg}]", agg.name)));
    items.join(", ")
}

fn sort_keys(keys: &[SortKey]) -> String {
    let keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
    keys.join(", ")
}

fn write_tree(plan: &LogicalPlan, depth: usize, out: &mut String) {
    out.push_str(&"  ".repeat(depth));
    out.push_str(&plan.describe());
    out.push('\n');
    for input in plan.inputs() {
        write_tree(input, depth + 1, out);
    }
}

fn write_physical_tree(plan: &PhysicalPlan, depth: usize, out: &mut String) {
    out.push_str(&"  ".repeat(depth));
    out.push_str(&plan.describe());
    out.push('\n');
    for input in plan.inputs() {
        write_physical_tree(input, depth + 1, out);
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.explain())
    }
}

impl fmt::Display for PhysicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.explain())
    }
}

#[cfg(test)]
mod tests {
    use crate::expr::{AggregateCall, AggregateFunction, BinaryOp, Expr, SortKey};
    use crate::logical::LogicalPlan;
    use crate::types::{DataType, Field, Schema};

    fn scan(table: &str) -> LogicalPlan {
        LogicalPlan::scan(
            table,
            Schema::new(vec![
                Field::qualified(table, "k", DataType::Int64),
                Field::qualified(table, "v", DataType::Float64),
            ]),
        )
    }

    #[test]
    fn explain_prints_an_indented_tree() {
        let plan = scan("a")
            .join(
                scan("b"),
                Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(2)),
            )
            .filter(Expr::binary(BinaryOp::Gt, Expr::col(1), Expr::lit(1.5)))
            .project(
                vec![Expr::col(0), Expr::col(3)],
                vec!["k".into(), "bv".into()],
            )
            .aggregate(
                vec![0],
                vec![
                    AggregateCall::new(AggregateFunction::Sum, Some(1), "total"),
                    AggregateCall::new(AggregateFunction::Count, None, "n"),
                ],
            )
            .sort(vec![SortKey::desc(1)])
            .limit(5);
        let expected = "\
Limit(fetch=[5])
  Sort(keys=[$1 DESC])
    Aggregate(group=[$0], total=[SUM($1)], n=[COUNT(*)])
      Project(k=[$0], bv=[$3])
        Filter(condition=[$1 > 1.5])
          Join(condition=[$0 = $2])
            Scan(table=[a], columns=[k, v])
            Scan(table=[b], columns=[k, v])
";
        assert_eq!(plan.explain(), expected);
        assert_eq!(plan.to_string(), expected);
    }

    #[test]
    fn physical_explain_shows_join_keys_over_the_combined_row() {
        use crate::physical::{AggregateMode, PhysicalPlan};
        use crate::traits::Distribution;
        let physical = |table: &str| PhysicalPlan::Scan {
            table: table.into(),
            schema: scan(table).schema().unwrap(),
        };
        let join = PhysicalPlan::HashJoin {
            left: Box::new(physical("a")),
            right: Box::new(physical("b")),
            left_keys: vec![0],
            right_keys: vec![1],
            filter: Some(Expr::binary(BinaryOp::Gt, Expr::col(1), Expr::col(3))),
        };
        let plan = PhysicalPlan::TopN {
            input: Box::new(PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::HashAggregate {
                    input: Box::new(join),
                    group_by: vec![0],
                    aggs: vec![AggregateCall::new(AggregateFunction::Sum, Some(1), "s")],
                    mode: AggregateMode::Partial,
                }),
                distribution: Distribution::Hash(vec![0]),
            }),
            keys: vec![SortKey::desc(1)],
            fetch: 3,
        };
        let expected = "\
TopN(keys=[$1 DESC], fetch=[3])
  Exchange(distribution=[hash[$0]])
    HashAggregate(mode=[partial], group=[$0], s=[SUM($1)])
      HashJoin(keys=[$0 = $3], filter=[$1 > $3])
        Scan(table=[a], columns=[k, v])
        Scan(table=[b], columns=[k, v])
";
        assert_eq!(plan.explain(), expected);
    }

    #[test]
    fn global_aggregate_has_empty_group() {
        let plan = scan("a").aggregate(
            vec![],
            vec![AggregateCall::new(AggregateFunction::Max, Some(1), "m")],
        );
        assert_eq!(plan.describe(), "Aggregate(group=[], m=[MAX($1)])");
    }
}
