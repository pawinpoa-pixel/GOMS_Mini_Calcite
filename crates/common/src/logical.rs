//! Logical plans: relational algebra that says *what* to compute, not *how*.
//!
//! The SQL frontend builds a `LogicalPlan`, and the optimizer rewrites it and picks a
//! physical implementation for each node. Every expression in a node refers to the columns
//! of that node's input by position (for a Join, the left columns followed by the right).

use serde::{Deserialize, Serialize};

use crate::error::{CommonError, Result};
use crate::expr::{AggregateCall, Expr, SortKey};
use crate::types::{Field, Schema};

/// A node of a logical plan. Children are boxed, so a plan is a tree.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LogicalPlan {
    /// Reads a table. `schema` lists the columns to read, each qualified by the table name:
    /// at first all of the table's columns, but pruning rules may narrow it to the ones
    /// the query uses.
    Scan { table: String, schema: Schema },

    /// Keeps the rows for which `predicate` is true.
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },

    /// Computes one output column per expression, named by `names`.
    Project {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
        names: Vec<String>,
    },

    /// Inner join. Output: the left columns followed by the right columns. `condition` is
    /// evaluated over that combined row.
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        condition: Expr,
    },

    /// Groups by the columns `group_by` and computes `aggs` per group. Output: the group
    /// columns, then one column per aggregate. With no group columns it produces one row.
    Aggregate {
        input: Box<LogicalPlan>,
        group_by: Vec<usize>,
        aggs: Vec<AggregateCall>,
    },

    /// Sorts by `keys`, the first key being the most significant.
    Sort {
        input: Box<LogicalPlan>,
        keys: Vec<SortKey>,
    },

    /// Keeps the first `fetch` rows.
    Limit {
        input: Box<LogicalPlan>,
        fetch: usize,
    },
}

impl LogicalPlan {
    // ---- Builders: `LogicalPlan::scan(..).filter(..).project(..)` reads bottom-up. ----------

    pub fn scan(table: impl Into<String>, schema: Schema) -> Self {
        LogicalPlan::Scan {
            table: table.into(),
            schema,
        }
    }

    pub fn filter(self, predicate: Expr) -> Self {
        LogicalPlan::Filter {
            input: Box::new(self),
            predicate,
        }
    }

    pub fn project(self, exprs: Vec<Expr>, names: Vec<String>) -> Self {
        LogicalPlan::Project {
            input: Box::new(self),
            exprs,
            names,
        }
    }

    pub fn join(self, right: LogicalPlan, condition: Expr) -> Self {
        LogicalPlan::Join {
            left: Box::new(self),
            right: Box::new(right),
            condition,
        }
    }

    pub fn aggregate(self, group_by: Vec<usize>, aggs: Vec<AggregateCall>) -> Self {
        LogicalPlan::Aggregate {
            input: Box::new(self),
            group_by,
            aggs,
        }
    }

    pub fn sort(self, keys: Vec<SortKey>) -> Self {
        LogicalPlan::Sort {
            input: Box::new(self),
            keys,
        }
    }

    pub fn limit(self, fetch: usize) -> Self {
        LogicalPlan::Limit {
            input: Box::new(self),
            fetch,
        }
    }

    // ---- Inspection -------------------------------------------------------------------------

    /// The node's children, left to right.
    pub fn inputs(&self) -> Vec<&LogicalPlan> {
        match self {
            LogicalPlan::Scan { .. } => vec![],
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => vec![input],
            LogicalPlan::Join { left, right, .. } => vec![left, right],
        }
    }

    /// A copy of this node with its children replaced by `inputs`, given left to right.
    /// Panics if the number of inputs is wrong for the node.
    pub fn with_inputs(&self, inputs: Vec<LogicalPlan>) -> LogicalPlan {
        let mut inputs = inputs.into_iter().map(Box::new);
        let mut next = || inputs.next().expect("one input per child");
        let plan = match self {
            LogicalPlan::Scan { .. } => self.clone(),
            LogicalPlan::Filter { predicate, .. } => LogicalPlan::Filter {
                input: next(),
                predicate: predicate.clone(),
            },
            LogicalPlan::Project { exprs, names, .. } => LogicalPlan::Project {
                input: next(),
                exprs: exprs.clone(),
                names: names.clone(),
            },
            LogicalPlan::Join { condition, .. } => LogicalPlan::Join {
                left: next(),
                right: next(),
                condition: condition.clone(),
            },
            LogicalPlan::Aggregate { group_by, aggs, .. } => LogicalPlan::Aggregate {
                input: next(),
                group_by: group_by.clone(),
                aggs: aggs.clone(),
            },
            LogicalPlan::Sort { keys, .. } => LogicalPlan::Sort {
                input: next(),
                keys: keys.clone(),
            },
            LogicalPlan::Limit { fetch, .. } => LogicalPlan::Limit {
                input: next(),
                fetch: *fetch,
            },
        };
        assert!(
            inputs.next().is_none(),
            "too many inputs for {}",
            self.describe()
        );
        plan
    }

    /// The columns this node produces.
    ///
    /// Also checks that the node is well-formed: every column index is in range for its
    /// input, and a Project has one name per expression.
    pub fn schema(&self) -> Result<Schema> {
        match self {
            LogicalPlan::Scan { schema, .. } => Ok(schema.clone()),
            LogicalPlan::Filter { input, predicate } => {
                let schema = input.schema()?;
                predicate.data_type(&schema)?;
                Ok(schema)
            }
            LogicalPlan::Project {
                input,
                exprs,
                names,
            } => project_schema(&input.schema()?, exprs, names),
            LogicalPlan::Join {
                left,
                right,
                condition,
            } => {
                let schema = left.schema()?.concat(&right.schema()?);
                condition.data_type(&schema)?;
                Ok(schema)
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggs,
            } => aggregate_schema(&input.schema()?, group_by, aggs),
            LogicalPlan::Sort { input, keys } => {
                let schema = input.schema()?;
                check_sort_keys(&schema, keys)?;
                Ok(schema)
            }
            LogicalPlan::Limit { input, .. } => input.schema(),
        }
    }
}

/// Output schema of a Project. A column that just passes an input column through keeps
/// that column's table qualifier, so `orders.o_orderdate` can still be found by name above.
pub(crate) fn project_schema(input: &Schema, exprs: &[Expr], names: &[String]) -> Result<Schema> {
    if exprs.len() != names.len() {
        return Err(CommonError::InvalidPlan(format!(
            "project has {} expressions but {} names",
            exprs.len(),
            names.len()
        )));
    }
    let fields = exprs
        .iter()
        .zip(names)
        .map(|(expr, name)| {
            let data_type = expr.data_type(input)?;
            let qualifier = match expr {
                Expr::InputRef(i) => input.field(*i).and_then(|f| f.qualifier.clone()),
                _ => None,
            };
            Ok(Field {
                qualifier,
                name: name.clone(),
                data_type,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Schema::new(fields))
}

/// Output schema of an Aggregate: the group columns (as they are in the input), then one
/// unqualified column per aggregate call.
pub(crate) fn aggregate_schema(
    input: &Schema,
    group_by: &[usize],
    aggs: &[AggregateCall],
) -> Result<Schema> {
    let mut fields = Vec::with_capacity(group_by.len() + aggs.len());
    for &index in group_by {
        let field = input.field(index).ok_or(CommonError::ColumnOutOfRange {
            index,
            len: input.len(),
        })?;
        fields.push(field.clone());
    }
    for agg in aggs {
        fields.push(Field::new(agg.name.clone(), agg.data_type(input)?));
    }
    Ok(Schema::new(fields))
}

/// Checks that every sort key names a column of `schema`.
pub(crate) fn check_sort_keys(schema: &Schema, keys: &[SortKey]) -> Result<()> {
    match keys.iter().find(|k| k.column >= schema.len()) {
        Some(key) => Err(CommonError::ColumnOutOfRange {
            index: key.column,
            len: schema.len(),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::{AggregateFunction, BinaryOp};
    use crate::types::{DataType, ScalarValue};

    fn orders() -> LogicalPlan {
        LogicalPlan::scan(
            "orders",
            Schema::new(vec![
                Field::qualified("orders", "o_orderkey", DataType::Int64),
                Field::qualified("orders", "o_custkey", DataType::Int64),
                Field::qualified("orders", "o_orderdate", DataType::Date32),
            ]),
        )
    }

    fn customer() -> LogicalPlan {
        LogicalPlan::scan(
            "customer",
            Schema::new(vec![
                Field::qualified("customer", "c_custkey", DataType::Int64),
                Field::qualified("customer", "c_mktsegment", DataType::Utf8),
            ]),
        )
    }

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn with_inputs_replaces_children_only() {
        let join = orders().join(
            customer(),
            Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::col(3)),
        );
        let swapped = join.with_inputs(vec![customer(), orders()]);
        match &swapped {
            LogicalPlan::Join {
                left,
                right,
                condition,
            } => {
                assert_eq!(**left, customer());
                assert_eq!(**right, orders());
                assert_eq!(condition.to_string(), "$1 = $3");
            }
            other => panic!("{other}"),
        }
        let limited = orders().limit(5);
        assert_eq!(limited.with_inputs(vec![customer()]), customer().limit(5));
        assert_eq!(orders().with_inputs(vec![]), orders());
    }

    #[test]
    fn filter_sort_limit_keep_input_schema() {
        let plan = orders()
            .filter(Expr::binary(
                BinaryOp::Lt,
                Expr::col(2),
                Expr::lit(ScalarValue::Date32(9204)),
            ))
            .sort(vec![SortKey::desc(2)])
            .limit(10);
        assert_eq!(plan.schema().unwrap(), orders().schema().unwrap());
    }

    #[test]
    fn join_schema_is_left_then_right() {
        let plan = customer().join(
            orders(),
            Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(3)),
        );
        let schema = plan.schema().unwrap();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "c_custkey",
                "c_mktsegment",
                "o_orderkey",
                "o_custkey",
                "o_orderdate"
            ]
        );
        assert_eq!(plan.inputs().len(), 2);
    }

    #[test]
    fn project_names_types_and_qualifiers() {
        let plan = orders().project(
            vec![
                Expr::col(2),
                Expr::binary(BinaryOp::Plus, Expr::col(0), Expr::lit(1i64)),
            ],
            names(&["o_orderdate", "next_key"]),
        );
        let schema = plan.schema().unwrap();
        assert_eq!(
            schema.fields(),
            &[
                Field::qualified("orders", "o_orderdate", DataType::Date32),
                Field::new("next_key", DataType::Int64),
            ]
        );
    }

    #[test]
    fn aggregate_schema_is_groups_then_aggs() {
        let plan = orders().aggregate(
            vec![2],
            vec![
                AggregateCall::new(AggregateFunction::Count, None, "n"),
                AggregateCall::new(AggregateFunction::Avg, Some(0), "avg_key"),
            ],
        );
        let schema = plan.schema().unwrap();
        assert_eq!(
            schema.fields(),
            &[
                Field::qualified("orders", "o_orderdate", DataType::Date32),
                Field::new("n", DataType::Int64),
                Field::new("avg_key", DataType::Float64),
            ]
        );
    }

    #[test]
    fn global_aggregate_has_only_agg_columns() {
        let plan = orders().aggregate(
            vec![],
            vec![AggregateCall::new(AggregateFunction::Sum, Some(0), "s")],
        );
        assert_eq!(plan.schema().unwrap().len(), 1);
    }

    #[test]
    fn malformed_plans_are_reported() {
        let bad_filter = orders().filter(Expr::binary(BinaryOp::Eq, Expr::col(3), Expr::col(0)));
        assert_eq!(
            bad_filter.schema(),
            Err(CommonError::ColumnOutOfRange { index: 3, len: 3 })
        );

        let bad_project = orders().project(vec![Expr::col(0)], names(&["a", "b"]));
        assert!(matches!(
            bad_project.schema(),
            Err(CommonError::InvalidPlan(_))
        ));

        let bad_group = orders().aggregate(vec![5], vec![]);
        assert!(bad_group.schema().is_err());

        let bad_sort = orders().sort(vec![SortKey::asc(3)]);
        assert!(bad_sort.schema().is_err());

        // A join condition may use both sides, but nothing past the right side.
        let bad_join = customer().join(
            orders(),
            Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(5)),
        );
        assert!(bad_join.schema().is_err());

        // Errors deep in the tree surface at the root.
        let deep = bad_sort.limit(1);
        assert!(deep.schema().is_err());
    }
}
