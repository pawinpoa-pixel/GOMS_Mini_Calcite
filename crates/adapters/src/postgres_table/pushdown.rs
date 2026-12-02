//! Translate only operations whose PostgreSQL semantics match the local engine.

use chrono::{Datelike, Duration, NaiveDate};
use common::{AggregateFunction, AggregateMode, DataType, Expr, PhysicalPlan, ScalarValue, Schema};
use postgres::types::ToSql;

use super::{PostgresTable, qualified_name, quote};
use crate::error::{AdapterError, Result};

pub(super) struct Query {
    pub sql: String,
    pub parameters: Vec<Box<dyn ToSql + Sync>>,
}

pub(super) fn translate(table: &PostgresTable, plan: &PhysicalPlan) -> Result<Option<Query>> {
    let mut parameters = Vec::new();
    let Some(sql) = build(table, plan, &mut parameters)? else {
        return Ok(None);
    };
    Ok(Some(Query { sql, parameters }))
}

fn build(
    table: &PostgresTable,
    plan: &PhysicalPlan,
    parameters: &mut Vec<Box<dyn ToSql + Sync>>,
) -> Result<Option<String>> {
    match plan {
        PhysicalPlan::Scan {
            table: name,
            schema,
        } if name.eq_ignore_ascii_case(&table.name) => {
            let mut columns = Vec::new();
            for (index, field) in schema.fields().iter().enumerate() {
                let source = table
                    .schema
                    .fields()
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(&field.name))
                    .ok_or_else(|| {
                        AdapterError::invalid_source(name, format!("no column {}", field.name))
                    })?;
                if source.data_type != field.data_type {
                    return Err(AdapterError::invalid_source(
                        name,
                        format!("column {} has an incompatible type", field.name),
                    ));
                }
                columns.push(format!("{} AS \"c{index}\"", quote(&source.name)));
            }
            Ok(Some(format!(
                "SELECT {} FROM {}",
                select_list(&columns),
                qualified_name(&table.namespace, &table.relation)
            )))
        }
        PhysicalPlan::Filter { input, predicate } => {
            let Some(inner) = build(table, input, parameters)? else {
                return Ok(None);
            };
            let Some(predicate) = expression(predicate, &input.schema()?, parameters)? else {
                return Ok(None);
            };
            Ok(Some(format!(
                "SELECT * FROM ({inner}) AS s WHERE {predicate}"
            )))
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            let Some(inner) = build(table, input, parameters)? else {
                return Ok(None);
            };
            let schema = input.schema()?;
            let mut columns = Vec::new();
            for (index, expr) in exprs.iter().enumerate() {
                let Some(expr) = expression(expr, &schema, parameters)? else {
                    return Ok(None);
                };
                columns.push(format!("{expr} AS \"c{index}\""));
            }
            Ok(Some(format!(
                "SELECT {} FROM ({inner}) AS s",
                select_list(&columns)
            )))
        }
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggs,
            mode: AggregateMode::Single | AggregateMode::Partial,
        } => {
            let Some(inner) = build(table, input, parameters)? else {
                return Ok(None);
            };
            let schema = input.schema()?;
            let mut groups = Vec::new();
            for &index in group_by {
                if schema.fields()[index].data_type == DataType::Float64 {
                    return Ok(None);
                }
                groups.push(column(index, schema.fields()[index].data_type));
            }
            let mut columns = groups
                .iter()
                .enumerate()
                .map(|(index, group)| format!("{group} AS \"c{index}\""))
                .collect::<Vec<_>>();
            for (index, agg) in aggs.iter().enumerate() {
                let argument = match agg.arg {
                    Some(index) => column(index, schema.fields()[index].data_type),
                    None => "*".to_string(),
                };
                let function = match (agg.func, agg.arg.map(|i| schema.fields()[i].data_type)) {
                    (AggregateFunction::Count, _) => "COUNT",
                    (
                        AggregateFunction::Min,
                        Some(DataType::Int64 | DataType::Utf8 | DataType::Date32),
                    ) => "MIN",
                    (
                        AggregateFunction::Max,
                        Some(DataType::Int64 | DataType::Utf8 | DataType::Date32),
                    ) => "MAX",
                    _ => return Ok(None),
                };
                columns.push(format!(
                    "{function}({argument}) AS \"c{}\"",
                    groups.len() + index
                ));
            }
            let select = if columns.is_empty() {
                "COUNT(*) AS \"__empty\"".to_string()
            } else {
                columns.join(", ")
            };
            let group = if groups.is_empty() {
                String::new()
            } else {
                format!(" GROUP BY {}", groups.join(", "))
            };
            Ok(Some(format!("SELECT {select} FROM ({inner}) AS s{group}")))
        }
        _ => Ok(None),
    }
}

fn select_list(columns: &[String]) -> String {
    if columns.is_empty() {
        "1 AS \"__empty\"".to_string()
    } else {
        columns.join(", ")
    }
}

fn column(index: usize, data_type: DataType) -> String {
    let name = format!("s.\"c{index}\"");
    if data_type == DataType::Utf8 {
        format!("({name} COLLATE \"C\")")
    } else {
        name
    }
}

fn expression(
    expr: &Expr,
    schema: &Schema,
    parameters: &mut Vec<Box<dyn ToSql + Sync>>,
) -> Result<Option<String>> {
    Ok(match expr {
        Expr::InputRef(index) => Some(column(*index, expr.data_type(schema)?)),
        Expr::Literal(value) => {
            let (value, sql_type): (Box<dyn ToSql + Sync>, &str) = match value {
                ScalarValue::Boolean(value) => (Box::new(*value), "boolean"),
                ScalarValue::Int64(value) => (Box::new(*value), "bigint"),
                ScalarValue::Utf8(value) => (Box::new(value.clone()), "text"),
                ScalarValue::Date32(days) => {
                    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch");
                    let Some(date) = epoch.checked_add_signed(Duration::days(i64::from(*days)))
                    else {
                        return Ok(None);
                    };
                    if !(1..=9999).contains(&date.year()) {
                        return Ok(None);
                    }
                    (Box::new(date), "date")
                }
                ScalarValue::Null | ScalarValue::Float64(_) => return Ok(None),
            };
            parameters.push(value);
            let parameter = format!("${}::{sql_type}", parameters.len());
            Some(if sql_type == "text" {
                format!("({parameter} COLLATE \"C\")")
            } else {
                parameter
            })
        }
        Expr::Not(inner) if inner.data_type(schema)? == DataType::Boolean => {
            expression(inner, schema, parameters)?.map(|inner| format!("(NOT {inner})"))
        }
        Expr::BinaryOp { op, left, right } => {
            let left_type = left.data_type(schema)?;
            let right_type = right.data_type(schema)?;
            if left_type != right_type
                || left_type == DataType::Float64
                || op.is_arithmetic()
                || (op.is_logical() && left_type != DataType::Boolean)
            {
                return Ok(None);
            }
            let Some(left) = expression(left, schema, parameters)? else {
                return Ok(None);
            };
            let Some(right) = expression(right, schema, parameters)? else {
                return Ok(None);
            };
            Some(format!("({left} {} {right})", op.symbol()))
        }
        _ => None,
    })
}
