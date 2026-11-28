//! `EXPLAIN` output: a logical plan printed as an indented tree, one node per line.
//!
//! The format follows Calcite's: the node name, then its arguments in brackets, with
//! children indented below their parent. Columns appear as `$n`, the position in the
//! node's input.
//!
//! ```text
//! Limit(fetch=[10])
//!   Sort(keys=[$1 DESC, $2 ASC])
//!     Aggregate(group=[$0, $1], revenue=[SUM($2)])
//!       Scan(table=[orders])
//! ```

use std::fmt;

use crate::logical::LogicalPlan;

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
            LogicalPlan::Scan { table, .. } => format!("Scan(table=[{table}])"),
            LogicalPlan::Filter { predicate, .. } => format!("Filter(condition=[{predicate}])"),
            LogicalPlan::Project { exprs, names, .. } => {
                let items: Vec<String> = names
                    .iter()
                    .zip(exprs)
                    .map(|(name, expr)| format!("{name}=[{expr}]"))
                    .collect();
                format!("Project({})", items.join(", "))
            }
            LogicalPlan::Join { condition, .. } => format!("Join(condition=[{condition}])"),
            LogicalPlan::Aggregate { group_by, aggs, .. } => {
                let groups: Vec<String> = group_by.iter().map(|i| format!("${i}")).collect();
                let mut items = vec![format!("group=[{}]", groups.join(", "))];
                items.extend(aggs.iter().map(|agg| format!("{}=[{agg}]", agg.name)));
                format!("Aggregate({})", items.join(", "))
            }
            LogicalPlan::Sort { keys, .. } => {
                let keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
                format!("Sort(keys=[{}])", keys.join(", "))
            }
            LogicalPlan::Limit { fetch, .. } => format!("Limit(fetch=[{fetch}])"),
        }
    }
}

fn write_tree(plan: &LogicalPlan, depth: usize, out: &mut String) {
    out.push_str(&"  ".repeat(depth));
    out.push_str(&plan.describe());
    out.push('\n');
    for input in plan.inputs() {
        write_tree(input, depth + 1, out);
    }
}

impl fmt::Display for LogicalPlan {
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
            Scan(table=[a])
            Scan(table=[b])
";
        assert_eq!(plan.explain(), expected);
        assert_eq!(plan.to_string(), expected);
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
