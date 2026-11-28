//! Turning a parsed `SELECT` into a validated [`LogicalPlan`].
//!
//! The plan is built bottom-up in the order SQL is evaluated:
//!
//! ```text
//! FROM / JOIN ... ON     Scan, Join
//! WHERE                  Filter
//! SELECT                 Project                       (no aggregation)
//!   or GROUP BY + aggs   Project -> Aggregate -> Project (see `plan_aggregate`)
//! ORDER BY               Sort
//! LIMIT                  Limit
//! ```
//!
//! Every name is resolved here, so the resulting plan only contains column positions.

use common::{AggregateCall, Expr, LogicalPlan, Schema, SortKey};
use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::expr::{
    AggregateKey, ExprBuilder, Grouping, as_aggregate, collect_aggregates, contains_aggregate,
};
use crate::parser::{ParsedStatement, parse};
use crate::provider::SchemaProvider;
use crate::scope::resolve_column;

/// A planned statement: a query to run, or a query whose plan should be shown.
#[derive(Debug, Clone, PartialEq)]
pub enum PlannedStatement {
    Query(LogicalPlan),
    Explain(LogicalPlan),
}

impl PlannedStatement {
    /// The logical plan, whichever kind of statement this is.
    pub fn plan(&self) -> &LogicalPlan {
        match self {
            PlannedStatement::Query(plan) | PlannedStatement::Explain(plan) => plan,
        }
    }
}

/// Parses and plans one `SELECT` or `EXPLAIN SELECT` statement.
pub fn plan_sql(sql: &str, provider: &dyn SchemaProvider) -> Result<PlannedStatement> {
    Ok(match parse(sql)? {
        ParsedStatement::Query(query) => PlannedStatement::Query(plan_query(&query, provider)?),
        ParsedStatement::Explain(query) => PlannedStatement::Explain(plan_query(&query, provider)?),
    })
}

/// Plans a parsed query.
pub fn plan_query(query: &ast::Query, provider: &dyn SchemaProvider) -> Result<LogicalPlan> {
    check_query_clauses(query)?;
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err(SqlError::Unsupported(
            "UNION, VALUES and other set operations; only a single SELECT".into(),
        ));
    };
    check_select_clauses(select)?;

    let mut plan = plan_from(&select.from, provider)?;
    if let Some(selection) = &select.selection {
        let schema = plan.schema()?;
        let predicate = ExprBuilder::new(&schema).build_condition(selection, "WHERE")?;
        plan = plan.filter(predicate);
    }
    plan = plan_select_list(plan, select)?;
    if let Some(order_by) = &query.order_by {
        plan = plan_order_by(plan, order_by)?;
    }
    if let Some(limit) = &query.limit_clause {
        plan = plan_limit(plan, limit)?;
    }
    // Final consistency check: every column index in the plan is in range.
    plan.schema()?;
    Ok(plan)
}

fn unsupported<T>(what: &str) -> Result<T> {
    Err(SqlError::Unsupported(what.to_string()))
}

/// Rejects query-level clauses outside our SQL subset.
fn check_query_clauses(query: &ast::Query) -> Result<()> {
    if query.with.is_some() {
        return unsupported("WITH (common table expressions)");
    }
    if query.fetch.is_some() {
        return unsupported("FETCH; use LIMIT");
    }
    if !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return unsupported("this query clause");
    }
    Ok(())
}

/// Rejects SELECT clauses outside our SQL subset.
fn check_select_clauses(select: &ast::Select) -> Result<()> {
    if select.distinct.is_some() {
        return unsupported("SELECT DISTINCT; use GROUP BY");
    }
    if select.having.is_some() {
        return unsupported("HAVING");
    }
    if !select.named_window.is_empty() || select.qualify.is_some() {
        return unsupported("window functions");
    }
    if select.top.is_some()
        || select.into.is_some()
        || select.prewhere.is_some()
        || !select.lateral_views.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.connect_by.is_empty()
    {
        return unsupported("this SELECT clause");
    }
    Ok(())
}

// ---- FROM and JOIN --------------------------------------------------------------------------

fn plan_from(from: &[ast::TableWithJoins], provider: &dyn SchemaProvider) -> Result<LogicalPlan> {
    let table_with_joins = match from {
        [one] => one,
        [] => return unsupported("SELECT without FROM"),
        _ => {
            return unsupported(
                "comma-separated tables in FROM; write `a JOIN b ON <condition>` instead",
            );
        }
    };
    let mut plan = plan_table(&table_with_joins.relation, provider)?;
    for join in &table_with_joins.joins {
        let constraint = match &join.join_operator {
            ast::JoinOperator::Join(c) | ast::JoinOperator::Inner(c) => c,
            other => {
                return Err(SqlError::Unsupported(format!(
                    "{} joins; only inner JOIN ... ON is supported",
                    join_kind(other)
                )));
            }
        };
        let ast::JoinConstraint::On(on) = constraint else {
            return unsupported("JOIN without ON (USING, NATURAL, ...); write JOIN ... ON a = b");
        };
        let right = plan_table(&join.relation, provider)?;
        // The condition sees the left columns followed by the right columns.
        let schema = plan.schema()?.concat(&right.schema()?);
        let condition = ExprBuilder::new(&schema).build_condition(on, "JOIN ... ON")?;
        plan = plan.join(right, condition);
    }
    Ok(plan)
}

fn join_kind(op: &ast::JoinOperator) -> &'static str {
    use ast::JoinOperator as J;
    match op {
        J::Left(_) | J::LeftOuter(_) => "LEFT",
        J::Right(_) | J::RightOuter(_) => "RIGHT",
        J::FullOuter(_) => "FULL OUTER",
        J::CrossJoin(_) => "CROSS",
        J::Semi(_) | J::LeftSemi(_) | J::RightSemi(_) => "SEMI",
        J::Anti(_) | J::LeftAnti(_) | J::RightAnti(_) => "ANTI",
        _ => "this kind of",
    }
}

/// A Scan of one table. With an alias (`lineitem l`), the columns are qualified by the
/// alias instead of the table name.
fn plan_table(factor: &ast::TableFactor, provider: &dyn SchemaProvider) -> Result<LogicalPlan> {
    let ast::TableFactor::Table {
        name, alias, args, ..
    } = factor
    else {
        return unsupported("subqueries and table functions in FROM");
    };
    if args.is_some() {
        return unsupported("table functions in FROM");
    }
    let [ast::ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
        return Err(SqlError::Unsupported(format!(
            "qualified table name {name}; use the plain table name"
        )));
    };
    let table = ident.value.to_lowercase();
    let schema = provider
        .table_schema(&table)
        .ok_or_else(|| SqlError::TableNotFound(ident.value.clone()))?;
    let schema = match alias {
        None => schema,
        Some(alias) => {
            if !alias.columns.is_empty() {
                return unsupported("column aliases on a table (`AS t(a, b)`)");
            }
            let qualifier = alias.name.value.to_lowercase();
            Schema::new(
                schema
                    .fields()
                    .iter()
                    .map(|f| {
                        let mut f = f.clone();
                        f.qualifier = Some(qualifier.clone());
                        f
                    })
                    .collect(),
            )
        }
    };
    Ok(LogicalPlan::scan(table, schema))
}

// ---- SELECT list ----------------------------------------------------------------------------

/// The output name of a SELECT item without an alias: the column name for a plain column,
/// otherwise `EXPR$<position>` (Calcite's convention).
fn default_name(ast: &ast::Expr, position: usize) -> String {
    match ast {
        ast::Expr::Identifier(ident) => ident.value.to_lowercase(),
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => parts[1].value.to_lowercase(),
        _ => format!("EXPR${position}"),
    }
}

/// The expression and its output name, for a SELECT item that is a single expression.
fn expression_item(item: &ast::SelectItem) -> Option<(&ast::Expr, Option<String>)> {
    match item {
        ast::SelectItem::UnnamedExpr(e) => Some((e, None)),
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((expr, Some(alias.value.clone()))),
        _ => None,
    }
}

fn plan_select_list(input: LogicalPlan, select: &ast::Select) -> Result<LogicalPlan> {
    let group_by = match &select.group_by {
        ast::GroupByExpr::Expressions(exprs, modifiers) => {
            if !modifiers.is_empty() {
                return unsupported("GROUP BY modifiers (ROLLUP, CUBE, TOTALS)");
            }
            exprs.as_slice()
        }
        ast::GroupByExpr::All(_) => return unsupported("GROUP BY ALL"),
    };
    let has_aggregates = select
        .projection
        .iter()
        .filter_map(expression_item)
        .any(|(e, _)| contains_aggregate(e));
    if group_by.is_empty() && !has_aggregates {
        plan_projection(input, &select.projection)
    } else {
        plan_aggregate(input, group_by, &select.projection)
    }
}

/// A SELECT list without aggregation: one Project over the input.
fn plan_projection(input: LogicalPlan, items: &[ast::SelectItem]) -> Result<LogicalPlan> {
    let schema = input.schema()?;
    let builder = ExprBuilder::new(&schema);
    let mut exprs = Vec::new();
    let mut names = Vec::new();
    for item in items {
        if let Some((ast, alias)) = expression_item(item) {
            exprs.push(builder.build(ast)?);
            names.push(alias.unwrap_or_else(|| default_name(ast, names.len())));
            continue;
        }
        // `*` or `t.*`: every column (of table t).
        let qualifier = match item {
            ast::SelectItem::Wildcard(_) => None,
            ast::SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => Some(name.to_string().to_lowercase()),
            _ => return unsupported("this kind of SELECT item"),
        };
        let before = exprs.len();
        for (i, field) in schema.fields().iter().enumerate() {
            let matches = match &qualifier {
                None => true,
                Some(q) => field.qualifier.as_deref() == Some(q.as_str()),
            };
            if matches {
                exprs.push(Expr::col(i));
                names.push(field.name.clone());
            }
        }
        if let (Some(q), true) = (&qualifier, exprs.len() == before) {
            return Err(SqlError::TableNotFound(q.clone()));
        }
    }
    Ok(project_unless_identity(input, &schema, exprs, names))
}

/// Adds a Project, unless it would just pass every input column through unchanged
/// (as for `SELECT *`).
fn project_unless_identity(
    input: LogicalPlan,
    input_schema: &Schema,
    exprs: Vec<Expr>,
    names: Vec<String>,
) -> LogicalPlan {
    let identity = exprs.len() == input_schema.len()
        && exprs.iter().enumerate().all(|(i, e)| *e == Expr::col(i))
        && names
            .iter()
            .zip(input_schema.fields())
            .all(|(n, f)| *n == f.name);
    if identity {
        input
    } else {
        input.project(exprs, names)
    }
}

/// A SELECT list with GROUP BY and/or aggregates. Three nodes, as in Calcite:
///
/// 1. a Project computing the GROUP BY expressions, then each aggregate's argument;
/// 2. an Aggregate grouping by the first columns and aggregating the others;
/// 3. a Project computing the SELECT list from the Aggregate's output.
///
/// For `SELECT a, SUM(b * c) AS s FROM t GROUP BY a` this gives
/// `Project(a=[$0], s=[$1])` (removed, since it changes nothing) over
/// `Aggregate(group=[$0], s=[SUM($1)])` over `Project(a=[$0], $f1=[$1 * $2])`.
fn plan_aggregate(
    input: LogicalPlan,
    group_by: &[ast::Expr],
    items: &[ast::SelectItem],
) -> Result<LogicalPlan> {
    let schema = input.schema()?;
    let builder = ExprBuilder::new(&schema);

    let group_exprs = group_by
        .iter()
        .map(|g| builder.build(g))
        .collect::<Result<Vec<_>>>()?;

    // The distinct aggregates in the SELECT list, in order of appearance. An aggregate
    // that is a whole SELECT item takes that item's alias as its name.
    let mut select_items = Vec::new();
    let mut aggregates: Vec<AggregateKey> = Vec::new();
    let mut aggregate_names: Vec<Option<String>> = Vec::new();
    for item in items {
        let Some((ast, alias)) = expression_item(item) else {
            return unsupported("SELECT * together with GROUP BY or aggregate functions");
        };
        let mut calls = Vec::new();
        collect_aggregates(ast, &mut calls);
        for call in calls {
            let key = builder.aggregate_key(call)?;
            let j = match aggregates.iter().position(|k| *k == key) {
                Some(j) => j,
                None => {
                    aggregates.push(key);
                    aggregate_names.push(None);
                    aggregates.len() - 1
                }
            };
            if as_aggregate(ast).is_some() && aggregate_names[j].is_none() {
                aggregate_names[j] = alias.clone();
            }
        }
        select_items.push((ast, alias));
    }

    // 1. Bottom Project: group expressions, then aggregate arguments (each once).
    let group_count = group_exprs.len();
    let mut exprs = group_exprs.clone();
    let mut names: Vec<String> = group_exprs
        .iter()
        .enumerate()
        .map(|(i, e)| match e {
            Expr::InputRef(c) => schema.fields()[*c].name.clone(),
            _ => format!("$f{i}"),
        })
        .collect();
    let mut calls = Vec::new();
    for (j, key) in aggregates.iter().enumerate() {
        let arg = key.arg.as_ref().map(|arg| {
            exprs.iter().position(|e| e == arg).unwrap_or_else(|| {
                names.push(match arg {
                    Expr::InputRef(c) => schema.fields()[*c].name.clone(),
                    _ => format!("$f{}", exprs.len()),
                });
                exprs.push(arg.clone());
                exprs.len() - 1
            })
        });
        let name = aggregate_names[j]
            .clone()
            .unwrap_or_else(|| format!("$f{}", group_count + j));
        calls.push(AggregateCall::new(key.func, arg, name));
    }
    let projected = project_unless_identity(input, &schema, exprs, names);

    // 2. Aggregate.
    let aggregate = projected.aggregate((0..group_count).collect(), calls);
    let grouping = Grouping {
        group_exprs,
        aggregates,
        output: aggregate.schema()?,
    };

    // 3. Top Project: the SELECT list over the Aggregate's output.
    let top = ExprBuilder::above_aggregate(&schema, &grouping);
    let mut exprs = Vec::new();
    let mut names = Vec::new();
    for (ast, alias) in select_items {
        exprs.push(top.build(ast)?);
        names.push(alias.unwrap_or_else(|| default_name(ast, names.len())));
    }
    let output = grouping.output.clone();
    Ok(project_unless_identity(aggregate, &output, exprs, names))
}

// ---- ORDER BY and LIMIT ---------------------------------------------------------------------

fn plan_order_by(plan: LogicalPlan, order_by: &ast::OrderBy) -> Result<LogicalPlan> {
    if order_by.interpolate.is_some() {
        return unsupported("ORDER BY ... INTERPOLATE");
    }
    let ast::OrderByKind::Expressions(list) = &order_by.kind else {
        return unsupported("ORDER BY ALL");
    };
    let schema = plan.schema()?;
    let keys = list
        .iter()
        .map(|item| {
            if item.with_fill.is_some() {
                return unsupported("ORDER BY ... WITH FILL");
            }
            if item.options.nulls_first.is_some() {
                return unsupported("NULLS FIRST / NULLS LAST");
            }
            let ascending = match &item.options.sort {
                None | Some(ast::OrderBySort::Asc) => true,
                Some(ast::OrderBySort::Desc) => false,
                Some(_) => return unsupported("ORDER BY ... USING"),
            };
            let column = resolve_output_column(&schema, &item.expr)?;
            Ok(SortKey { column, ascending })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(plan.sort(keys))
}

/// The SELECT-list column an ORDER BY item refers to: by name, `table.name`, or position.
fn resolve_output_column(schema: &Schema, ast: &ast::Expr) -> Result<usize> {
    let not_in_select = |name: &str| {
        SqlError::Invalid(format!(
            "ORDER BY {name}: only columns of the SELECT list can be sorted by; add it to SELECT"
        ))
    };
    let by_name =
        |qualifier: Option<&str>, name: &str| match resolve_column(schema, qualifier, name) {
            Err(SqlError::ColumnNotFound(display)) => Err(not_in_select(&display)),
            other => other,
        };
    match ast {
        ast::Expr::Identifier(ident) => by_name(None, &ident.value),
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            by_name(Some(&parts[0].value), &parts[1].value)
        }
        ast::Expr::Value(ast::ValueWithSpan {
            value: ast::Value::Number(text, _),
            ..
        }) => match text.parse::<usize>() {
            Ok(n) if (1..=schema.len()).contains(&n) => Ok(n - 1),
            _ => Err(SqlError::Invalid(format!(
                "ORDER BY position {text} is out of range: the SELECT list has {} columns",
                schema.len()
            ))),
        },
        other => Err(SqlError::Unsupported(format!(
            "ORDER BY an expression ({other}); give it an alias in SELECT and order by the alias"
        ))),
    }
}

fn plan_limit(plan: LogicalPlan, limit: &ast::LimitClause) -> Result<LogicalPlan> {
    match limit {
        ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if offset.is_some() {
                return unsupported("OFFSET");
            }
            if !limit_by.is_empty() {
                return unsupported("LIMIT BY");
            }
            match limit {
                None => Ok(plan),
                Some(ast::Expr::Value(ast::ValueWithSpan {
                    value: ast::Value::Number(text, _),
                    ..
                })) => text.parse::<usize>().map(|n| plan.limit(n)).map_err(|_| {
                    SqlError::Invalid(format!("LIMIT {text} is not a valid row count"))
                }),
                Some(other) => Err(SqlError::Invalid(format!(
                    "LIMIT must be a whole number, got {other}"
                ))),
            }
        }
        ast::LimitClause::OffsetCommaLimit { .. } => unsupported("LIMIT offset, count"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::TpchSchemas;

    /// The plan's EXPLAIN text, with each Scan's column list left out to keep the
    /// expected trees short (the TPC-H snapshots show the columns).
    fn explain(sql: &str) -> String {
        match plan_sql(sql, &TpchSchemas) {
            Ok(statement) => statement
                .plan()
                .explain()
                .lines()
                .map(|line| match line.find(", columns=[") {
                    Some(at) => format!("{})", &line[..at]),
                    None => line.to_string(),
                })
                .map(|line| line + "\n")
                .collect(),
            Err(e) => panic!("{sql}\n{e}"),
        }
    }

    #[test]
    fn select_star_needs_no_project() {
        assert_eq!(explain("SELECT * FROM region"), "Scan(table=[region])\n");
    }

    #[test]
    fn simple_projection_filter_sort_limit() {
        assert_eq!(
            explain(
                "SELECT n_name, n_nationkey + 1 FROM nation \
                 WHERE n_regionkey = 2 ORDER BY 2 DESC, n_name LIMIT 3"
            ),
            "\
Limit(fetch=[3])
  Sort(keys=[$1 DESC, $0 ASC])
    Project(n_name=[$1], EXPR$1=[$0 + 1])
      Filter(condition=[$2 = 2])
        Scan(table=[nation])
"
        );
    }

    #[test]
    fn joins_with_aliases_and_qualified_names() {
        assert_eq!(
            explain(
                "SELECT n.n_name, r_name FROM nation n \
                 JOIN region r ON n.n_regionkey = r.r_regionkey"
            ),
            "\
Project(n_name=[$1], r_name=[$5])
  Join(condition=[$2 = $4])
    Scan(table=[nation])
    Scan(table=[region])
"
        );
    }

    #[test]
    fn qualified_wildcard() {
        assert_eq!(
            explain("SELECT r.* FROM nation JOIN region r ON n_regionkey = r_regionkey"),
            "\
Project(r_regionkey=[$4], r_name=[$5], r_comment=[$6])
  Join(condition=[$2 = $4])
    Scan(table=[nation])
    Scan(table=[region])
"
        );
    }

    #[test]
    fn aggregate_with_alias_and_expressions() {
        assert_eq!(
            explain(
                "SELECT n_regionkey, count(*) AS n, max(n_nationkey) * 2 \
                 FROM nation GROUP BY n_regionkey ORDER BY n DESC"
            ),
            "\
Sort(keys=[$1 DESC])
  Project(n_regionkey=[$0], n=[$1], EXPR$2=[$2 * 2])
    Aggregate(group=[$0], n=[COUNT(*)], $f2=[MAX($1)])
      Project(n_regionkey=[$2], n_nationkey=[$0])
        Scan(table=[nation])
"
        );
    }

    #[test]
    fn global_aggregate_with_no_group() {
        assert_eq!(
            explain("SELECT sum(r_regionkey) AS total FROM region"),
            "\
Aggregate(group=[], total=[SUM($0)])
  Project(r_regionkey=[$0])
    Scan(table=[region])
"
        );
    }

    #[test]
    fn group_by_expression_can_be_selected() {
        assert_eq!(
            explain("SELECT n_regionkey + 1, count(*) FROM nation GROUP BY n_regionkey + 1"),
            "\
Project(EXPR$0=[$0], EXPR$1=[$1])
  Aggregate(group=[$0], $f1=[COUNT(*)])
    Project($f0=[$2 + 1])
      Scan(table=[nation])
"
        );
    }

    #[test]
    fn explain_statement() {
        let statement = plan_sql("EXPLAIN SELECT * FROM region", &TpchSchemas).unwrap();
        assert!(matches!(statement, PlannedStatement::Explain(_)));
    }
}
