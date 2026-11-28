//! Translating SQL expressions into our [`Expr`], with names resolved and types checked.
//!
//! An [`ExprBuilder`] works in one of two modes:
//!
//! - **Plain**: the expression is evaluated over the input rows (`WHERE`, `ON`, `GROUP BY`,
//!   aggregate arguments, or a `SELECT` list without aggregation). Column names resolve to
//!   input positions, and aggregate functions are not allowed.
//! - **Above an aggregate**: the expression is evaluated over the output of an Aggregate
//!   node (a `SELECT` list with `GROUP BY` or aggregates). Each aggregate call becomes a
//!   reference to the Aggregate's output column for it, and everything else must be built
//!   from the grouped columns.
//!
//! Types are checked as the expression is built, and mixed integer/float operands are made
//! the same type by converting the integer side to a float, so the executor never sees an
//! operation on two different types.

use common::index::remap;
use common::types::parse_date;
use common::{AggregateFunction, BinaryOp, CommonError, DataType, Expr, ScalarValue, Schema};
use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::scope::resolve_column;

/// One distinct aggregate in a query: the function and its argument (over the input rows).
/// `arg` is `None` for `COUNT(*)`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AggregateKey {
    pub func: AggregateFunction,
    pub arg: Option<Expr>,
}

/// What an expression above an Aggregate node can refer to.
#[derive(Debug)]
pub(crate) struct Grouping {
    /// The GROUP BY expressions, over the input rows. Output column `i` of the Aggregate.
    pub group_exprs: Vec<Expr>,
    /// The distinct aggregates. Output column `group_exprs.len() + j` of the Aggregate.
    pub aggregates: Vec<AggregateKey>,
    /// The Aggregate node's output schema.
    pub output: Schema,
}

/// Builds [`Expr`]s from SQL expressions over a given input schema.
pub(crate) struct ExprBuilder<'a> {
    input: &'a Schema,
    grouping: Option<&'a Grouping>,
}

impl<'a> ExprBuilder<'a> {
    /// A builder for expressions evaluated directly over rows of `input`.
    pub fn new(input: &'a Schema) -> Self {
        ExprBuilder {
            input,
            grouping: None,
        }
    }

    /// A builder for expressions evaluated over the output of an Aggregate whose input
    /// rows have schema `input`.
    pub fn above_aggregate(input: &'a Schema, grouping: &'a Grouping) -> Self {
        ExprBuilder {
            input,
            grouping: Some(grouping),
        }
    }

    /// The schema of the rows the built expressions are evaluated over.
    fn output_schema(&self) -> &Schema {
        match self.grouping {
            Some(g) => &g.output,
            None => self.input,
        }
    }

    fn plain(&self) -> ExprBuilder<'a> {
        ExprBuilder::new(self.input)
    }

    /// Translates `ast` into an [`Expr`].
    pub fn build(&self, ast: &ast::Expr) -> Result<Expr> {
        match self.grouping {
            Some(grouping) => {
                if let Some(func) = as_aggregate(ast) {
                    // An aggregate call: refer to its output column of the Aggregate.
                    let key = self.plain().aggregate_key(func)?;
                    let j = grouping
                        .aggregates
                        .iter()
                        .position(|k| *k == key)
                        .expect("aggregates are collected before building");
                    return Ok(Expr::col(grouping.group_exprs.len() + j));
                }
                if !contains_aggregate(ast) {
                    // No aggregate inside: build it over the input, then express it in
                    // terms of the grouped columns.
                    let expr = self.plain().build(ast)?;
                    return map_to_grouping(&expr, grouping, self.input);
                }
                // Something like `SUM(a) / COUNT(*)`: build the operator around the parts.
            }
            None => {
                if let Some(func) = as_aggregate(ast) {
                    return Err(SqlError::Invalid(format!(
                        "aggregate function {} is not allowed here",
                        func.name
                    )));
                }
            }
        }
        self.build_node(ast)
    }

    /// Translates `ast` and checks that it is a condition (a boolean).
    pub fn build_condition(&self, ast: &ast::Expr, clause: &str) -> Result<Expr> {
        let expr = self.build(ast)?;
        match self.type_of(&expr)? {
            DataType::Boolean => Ok(expr),
            other => Err(SqlError::Type(format!(
                "{clause} must be a true/false condition, but `{ast}` is {other}"
            ))),
        }
    }

    fn build_node(&self, ast: &ast::Expr) -> Result<Expr> {
        use ast::Expr as E;
        match ast {
            E::Identifier(ident) => Ok(Expr::col(resolve_column(self.input, None, &ident.value)?)),
            E::CompoundIdentifier(parts) => match parts.as_slice() {
                [table, column] => Ok(Expr::col(resolve_column(
                    self.input,
                    Some(&table.value),
                    &column.value,
                )?)),
                _ => Err(SqlError::Unsupported(format!(
                    "column name `{ast}`; use column or table.column"
                ))),
            },
            E::Value(value) => literal(&value.value),
            E::TypedString(typed) => match typed.data_type {
                ast::DataType::Date => {
                    let text = match &typed.value.value {
                        ast::Value::SingleQuotedString(s) => s.as_str(),
                        other => {
                            return Err(SqlError::Type(format!("invalid DATE literal {other}")));
                        }
                    };
                    parse_date(text)
                        .map(|days| Expr::lit(ScalarValue::Date32(days)))
                        .ok_or_else(|| {
                            SqlError::Type(format!(
                                "invalid date '{text}'; expected a real date as 'YYYY-MM-DD'"
                            ))
                        })
                }
                ref other => Err(SqlError::Unsupported(format!(
                    "{other} literals; only DATE 'YYYY-MM-DD' is supported"
                ))),
            },
            E::Nested(inner) => self.build(inner),
            E::UnaryOp { op, expr } => self.unary(*op, expr),
            E::BinaryOp { left, op, right } => {
                let op = binary_op(op)?;
                self.binary(op, self.build(left)?, self.build(right)?)
            }
            E::Between {
                expr,
                negated,
                low,
                high,
            } => {
                // `x BETWEEN a AND b` is `x >= a AND x <= b`.
                let value = self.build(expr)?;
                let lower = self.binary(BinaryOp::GtEq, value.clone(), self.build(low)?)?;
                let upper = self.binary(BinaryOp::LtEq, value, self.build(high)?)?;
                let between = Expr::and(lower, upper);
                Ok(if *negated {
                    Expr::negate(between)
                } else {
                    between
                })
            }
            E::Cast {
                kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
                expr,
                data_type,
                format: None,
            } => {
                let inner = self.build(expr)?;
                let target = sql_type(data_type)?;
                let from = self.type_of(&inner)?;
                let allowed = from == target || (from.is_numeric() && target.is_numeric());
                if !allowed {
                    return Err(SqlError::Type(format!("cannot cast {from} to {target}")));
                }
                Ok(if from == target {
                    inner
                } else {
                    Expr::cast(inner, target)
                })
            }
            E::Interval(_) => Err(SqlError::Unsupported(
                "INTERVAL; write the resulting date as a literal, e.g. DATE '1998-09-02'".into(),
            )),
            E::Subquery(_) | E::Exists { .. } => Err(SqlError::Unsupported("subqueries".into())),
            E::Function(func) => Err(SqlError::Unsupported(format!(
                "function {}; only COUNT, SUM, AVG, MIN and MAX are supported",
                func.name
            ))),
            other => Err(SqlError::Unsupported(format!("expression `{other}`"))),
        }
    }

    fn unary(&self, op: ast::UnaryOperator, operand: &ast::Expr) -> Result<Expr> {
        let expr = self.build(operand)?;
        let ty = self.type_of(&expr)?;
        match op {
            ast::UnaryOperator::Not => match ty {
                DataType::Boolean => Ok(Expr::negate(expr)),
                other => Err(SqlError::Type(format!(
                    "NOT needs a condition, got {other}"
                ))),
            },
            ast::UnaryOperator::Plus if ty.is_numeric() => Ok(expr),
            ast::UnaryOperator::Minus => match expr {
                // Negative literals stay literals.
                Expr::Literal(ScalarValue::Int64(v)) => Ok(Expr::lit(-v)),
                Expr::Literal(ScalarValue::Float64(v)) => Ok(Expr::lit(-v)),
                other if ty == DataType::Int64 => {
                    Ok(Expr::binary(BinaryOp::Minus, Expr::lit(0i64), other))
                }
                other if ty == DataType::Float64 => {
                    Ok(Expr::binary(BinaryOp::Minus, Expr::lit(0.0), other))
                }
                _ => Err(SqlError::Type(format!("cannot negate a {ty}"))),
            },
            other => Err(SqlError::Unsupported(format!("operator {other} on a {ty}"))),
        }
    }

    /// `left op right`, after checking the operand types and making numeric operands the
    /// same type.
    fn binary(&self, op: BinaryOp, left: Expr, right: Expr) -> Result<Expr> {
        let (lt, rt) = (self.type_of(&left)?, self.type_of(&right)?);
        let symbol = op.symbol();
        if op.is_logical() {
            if lt != DataType::Boolean || rt != DataType::Boolean {
                return Err(SqlError::Type(format!(
                    "{symbol} needs true/false conditions on both sides, got {lt} and {rt}"
                )));
            }
            return Ok(Expr::binary(op, left, right));
        }
        if op.is_arithmetic() && (!lt.is_numeric() || !rt.is_numeric()) {
            return Err(SqlError::Type(format!(
                "{symbol} needs numbers on both sides, got {lt} and {rt}"
            )));
        }
        if lt == rt {
            return Ok(Expr::binary(op, left, right));
        }
        if lt.is_numeric() && rt.is_numeric() {
            // Exactly one side is Int64: convert it to Float64.
            let (left, right) = if lt == DataType::Int64 {
                (to_float(left), right)
            } else {
                (left, to_float(right))
            };
            return Ok(Expr::binary(op, left, right));
        }
        let hint = if matches!(
            (lt, rt),
            (DataType::Date32, DataType::Utf8) | (DataType::Utf8, DataType::Date32)
        ) {
            "; write dates as DATE 'YYYY-MM-DD'"
        } else {
            ""
        };
        Err(SqlError::Type(format!(
            "cannot compare {lt} with {rt} using {symbol}{hint}"
        )))
    }

    fn type_of(&self, expr: &Expr) -> Result<DataType> {
        expr.data_type(self.output_schema()).map_err(|e| match e {
            CommonError::Type(msg) => SqlError::Type(msg),
            other => SqlError::Plan(other),
        })
    }

    /// The function and argument of an aggregate call, with the argument built over the
    /// input rows.
    pub fn aggregate_key(&self, func: &ast::Function) -> Result<AggregateKey> {
        let name = func.name.to_string().to_uppercase();
        let kind = aggregate_function(&func.name).expect("checked by as_aggregate");
        if func.over.is_some() {
            return Err(SqlError::Unsupported(format!(
                "window functions ({name} ... OVER)"
            )));
        }
        if func.filter.is_some() || !func.within_group.is_empty() {
            return Err(SqlError::Unsupported(format!(
                "FILTER / WITHIN GROUP on {name}"
            )));
        }
        let ast::FunctionArguments::List(list) = &func.args else {
            return Err(SqlError::Invalid(format!("{name} needs an argument")));
        };
        if matches!(
            list.duplicate_treatment,
            Some(ast::DuplicateTreatment::Distinct)
        ) {
            return Err(SqlError::Unsupported(format!("{name}(DISTINCT ...)")));
        }
        if !list.clauses.is_empty() {
            return Err(SqlError::Unsupported(format!(
                "extra clauses inside {name}(...)"
            )));
        }
        let [ast::FunctionArg::Unnamed(arg)] = list.args.as_slice() else {
            return Err(SqlError::Invalid(format!(
                "{name} takes exactly one argument"
            )));
        };
        let arg = match arg {
            ast::FunctionArgExpr::Wildcard if kind == AggregateFunction::Count => None,
            ast::FunctionArgExpr::Expr(e) => {
                if contains_aggregate(e) {
                    return Err(SqlError::Invalid(format!(
                        "aggregate functions cannot be nested: {func}"
                    )));
                }
                Some(self.build(e)?)
            }
            _ => {
                return Err(SqlError::Invalid(format!(
                    "{name}(*) is not valid; only COUNT(*) is"
                )));
            }
        };
        if let Some(arg) = &arg {
            let ty = self.type_of(arg)?;
            let needs_number = matches!(kind, AggregateFunction::Sum | AggregateFunction::Avg);
            if needs_number && !ty.is_numeric() {
                return Err(SqlError::Type(format!("{name} needs a number, got {ty}")));
            }
        }
        Ok(AggregateKey { func: kind, arg })
    }
}

/// Converts an integer expression to a float. Integer literals become float literals
/// directly, so `1 - l_discount` reads `1.0 - $6` rather than `CAST(1 AS DOUBLE) - $6`.
fn to_float(expr: Expr) -> Expr {
    match expr {
        Expr::Literal(ScalarValue::Int64(v)) => Expr::lit(v as f64),
        other => Expr::cast(other, DataType::Float64),
    }
}

/// Rewrites `expr` (over the Aggregate's input) in terms of the Aggregate's output.
///
/// If the whole expression is a GROUP BY expression, it becomes a reference to that group
/// column. Otherwise every column it uses must be a plain GROUP BY column.
fn map_to_grouping(expr: &Expr, grouping: &Grouping, input: &Schema) -> Result<Expr> {
    if let Some(i) = grouping.group_exprs.iter().position(|g| g == expr) {
        return Ok(Expr::col(i));
    }
    let mut mapping = vec![None; input.len()];
    for (position, group) in grouping.group_exprs.iter().enumerate() {
        if let Expr::InputRef(column) = group
            && mapping[*column].is_none()
        {
            mapping[*column] = Some(position);
        }
    }
    remap(expr, &mapping).map_err(|e| match e {
        CommonError::UnmappedColumn { index } => SqlError::Invalid(format!(
            "column {} must appear in GROUP BY or be used in an aggregate function",
            input.field(index).map_or("?", |f| f.name.as_str())
        )),
        other => SqlError::Plan(other),
    })
}

fn literal(value: &ast::Value) -> Result<Expr> {
    match value {
        ast::Value::Number(text, _) => {
            if text.contains(['.', 'e', 'E']) {
                text.parse::<f64>()
                    .map(Expr::lit)
                    .map_err(|_| SqlError::Type(format!("invalid number {text}")))
            } else {
                text.parse::<i64>()
                    .map(Expr::lit)
                    .map_err(|_| SqlError::Type(format!("integer {text} is too large")))
            }
        }
        ast::Value::SingleQuotedString(s) => Ok(Expr::lit(s.as_str())),
        ast::Value::Boolean(b) => Ok(Expr::lit(*b)),
        ast::Value::Null => Err(SqlError::Unsupported("NULL literals".into())),
        other => Err(SqlError::Unsupported(format!("literal {other}"))),
    }
}

fn binary_op(op: &ast::BinaryOperator) -> Result<BinaryOp> {
    use ast::BinaryOperator as B;
    Ok(match op {
        B::Eq => BinaryOp::Eq,
        B::NotEq => BinaryOp::NotEq,
        B::Lt => BinaryOp::Lt,
        B::LtEq => BinaryOp::LtEq,
        B::Gt => BinaryOp::Gt,
        B::GtEq => BinaryOp::GtEq,
        B::And => BinaryOp::And,
        B::Or => BinaryOp::Or,
        B::Plus => BinaryOp::Plus,
        B::Minus => BinaryOp::Minus,
        B::Multiply => BinaryOp::Multiply,
        B::Divide => BinaryOp::Divide,
        other => return Err(SqlError::Unsupported(format!("operator {other}"))),
    })
}

/// Our type for a SQL type name in `CAST(... AS type)`.
fn sql_type(data_type: &ast::DataType) -> Result<DataType> {
    use ast::DataType as T;
    Ok(match data_type {
        T::BigInt(_) | T::Int(_) | T::Integer(_) | T::Int64 => DataType::Int64,
        T::Double(_) | T::DoublePrecision | T::Float(_) | T::Float64 | T::Real => DataType::Float64,
        T::Varchar(_) | T::Text | T::String(_) => DataType::Utf8,
        T::Date => DataType::Date32,
        T::Boolean | T::Bool => DataType::Boolean,
        other => return Err(SqlError::Unsupported(format!("type {other}"))),
    })
}

fn aggregate_function(name: &ast::ObjectName) -> Option<AggregateFunction> {
    match name.to_string().to_lowercase().as_str() {
        "count" => Some(AggregateFunction::Count),
        "sum" => Some(AggregateFunction::Sum),
        "avg" => Some(AggregateFunction::Avg),
        "min" => Some(AggregateFunction::Min),
        "max" => Some(AggregateFunction::Max),
        _ => None,
    }
}

/// The function call, if `ast` is a call to an aggregate function.
pub(crate) fn as_aggregate(ast: &ast::Expr) -> Option<&ast::Function> {
    match ast {
        ast::Expr::Function(func) if aggregate_function(&func.name).is_some() => Some(func),
        _ => None,
    }
}

/// The direct sub-expressions of `ast`, for the node kinds we support.
fn children(ast: &ast::Expr) -> Vec<&ast::Expr> {
    use ast::Expr as E;
    match ast {
        E::Nested(e) | E::UnaryOp { expr: e, .. } | E::Cast { expr: e, .. } => vec![e],
        E::BinaryOp { left, right, .. } => vec![left, right],
        E::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        _ => vec![],
    }
}

/// True if `ast` contains an aggregate call anywhere.
pub(crate) fn contains_aggregate(ast: &ast::Expr) -> bool {
    as_aggregate(ast).is_some() || children(ast).into_iter().any(contains_aggregate)
}

/// Appends every outermost aggregate call in `ast` to `out`, left to right.
pub(crate) fn collect_aggregates<'e>(ast: &'e ast::Expr, out: &mut Vec<&'e ast::Function>) {
    match as_aggregate(ast) {
        Some(func) => out.push(func),
        None => {
            for child in children(ast) {
                collect_aggregates(child, out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::Field;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    /// A few lineitem columns: $0 l_quantity, $1 l_extendedprice, $2 l_discount,
    /// $3 l_returnflag, $4 l_shipdate, $5 l_orderkey.
    fn input() -> Schema {
        Schema::new(vec![
            Field::qualified("lineitem", "l_quantity", DataType::Float64),
            Field::qualified("lineitem", "l_extendedprice", DataType::Float64),
            Field::qualified("lineitem", "l_discount", DataType::Float64),
            Field::qualified("lineitem", "l_returnflag", DataType::Utf8),
            Field::qualified("lineitem", "l_shipdate", DataType::Date32),
            Field::qualified("lineitem", "l_orderkey", DataType::Int64),
        ])
    }

    fn parse(sql: &str) -> ast::Expr {
        Parser::new(&GenericDialect {})
            .try_with_sql(sql)
            .unwrap()
            .parse_expr()
            .unwrap()
    }

    /// Builds `sql` in plain mode and prints the result.
    fn plain(sql: &str) -> Result<String> {
        let schema = input();
        ExprBuilder::new(&schema)
            .build(&parse(sql))
            .map(|e| e.to_string())
    }

    #[test]
    fn columns_and_literals() {
        assert_eq!(plain("l_discount").unwrap(), "$2");
        assert_eq!(plain("lineitem.l_orderkey").unwrap(), "$5");
        assert_eq!(plain("L_DISCOUNT").unwrap(), "$2");
        assert_eq!(plain("24").unwrap(), "24");
        assert_eq!(plain("0.05").unwrap(), "0.05");
        assert_eq!(plain("'BUILDING'").unwrap(), "'BUILDING'");
        assert_eq!(plain("DATE '1995-03-15'").unwrap(), "DATE '1995-03-15'");
        assert_eq!(plain("TRUE").unwrap(), "TRUE");
        assert_eq!(plain("-3").unwrap(), "-3");
    }

    #[test]
    fn mixed_numbers_become_floats() {
        // An integer literal becomes a float literal.
        assert_eq!(
            plain("l_extendedprice * (1 - l_discount)").unwrap(),
            "$1 * (1.0 - $2)"
        );
        assert_eq!(plain("l_quantity < 24").unwrap(), "$0 < 24.0");
        // An integer column gets a cast.
        assert_eq!(
            plain("l_orderkey + 0.5").unwrap(),
            "CAST($5 AS DOUBLE) + 0.5"
        );
        // Two integers stay integers.
        assert_eq!(plain("l_orderkey + 1").unwrap(), "$5 + 1");
        assert_eq!(plain("-l_orderkey").unwrap(), "0 - $5");
    }

    #[test]
    fn between_becomes_two_comparisons() {
        assert_eq!(
            plain("l_discount BETWEEN 0.05 AND 0.07").unwrap(),
            "$2 >= 0.05 AND $2 <= 0.07"
        );
        assert_eq!(
            plain("l_discount NOT BETWEEN 0.05 AND 0.07").unwrap(),
            "NOT ($2 >= 0.05 AND $2 <= 0.07)"
        );
    }

    #[test]
    fn casts() {
        assert_eq!(
            plain("CAST(l_orderkey AS DOUBLE)").unwrap(),
            "CAST($5 AS DOUBLE)"
        );
        assert_eq!(plain("CAST(l_discount AS DOUBLE)").unwrap(), "$2");
        assert!(matches!(
            plain("CAST(l_shipdate AS BIGINT)"),
            Err(SqlError::Type(_))
        ));
    }

    #[test]
    fn type_errors_explain_the_problem() {
        let err = plain("l_shipdate < '1995-01-01'").unwrap_err();
        assert!(err.to_string().contains("DATE 'YYYY-MM-DD'"), "{err}");
        assert!(matches!(plain("l_returnflag + 1"), Err(SqlError::Type(_))));
        assert!(matches!(
            plain("l_quantity AND TRUE"),
            Err(SqlError::Type(_))
        ));
        assert!(matches!(plain("NOT l_quantity"), Err(SqlError::Type(_))));
        assert!(matches!(plain("DATE '1995-02-30'"), Err(SqlError::Type(_))));
    }

    #[test]
    fn unsupported_syntax_is_named() {
        for sql in [
            "l_shipdate - INTERVAL '90' DAY",
            "upper(l_returnflag)",
            "l_quantity IS NULL",
            "l_returnflag LIKE 'R%'",
            "NULL",
        ] {
            assert!(
                matches!(plain(sql), Err(SqlError::Unsupported(_))),
                "{sql}: {:?}",
                plain(sql)
            );
        }
    }

    #[test]
    fn aggregates_are_rejected_in_plain_mode() {
        let err = plain("sum(l_quantity) > 1").unwrap_err();
        assert!(matches!(err, SqlError::Invalid(_)), "{err}");
    }

    #[test]
    fn aggregate_keys() {
        let schema = input();
        let builder = ExprBuilder::new(&schema);
        let key = |sql: &str| {
            let ast = parse(sql);
            builder.aggregate_key(as_aggregate(&ast).unwrap())
        };
        assert_eq!(
            key("count(*)").unwrap(),
            AggregateKey {
                func: AggregateFunction::Count,
                arg: None
            }
        );
        assert_eq!(
            key("SUM(l_extendedprice * l_discount)").unwrap().arg,
            Some(Expr::binary(BinaryOp::Multiply, Expr::col(1), Expr::col(2)))
        );
        assert!(matches!(key("sum(*)"), Err(SqlError::Invalid(_))));
        assert!(matches!(key("sum(l_returnflag)"), Err(SqlError::Type(_))));
        assert!(matches!(
            key("count(DISTINCT l_orderkey)"),
            Err(SqlError::Unsupported(_))
        ));
        assert!(matches!(
            key("sum(max(l_quantity))"),
            Err(SqlError::Invalid(_))
        ));
        assert!(matches!(
            key("sum(l_quantity) OVER ()"),
            Err(SqlError::Unsupported(_))
        ));
        // MIN/MAX work on any type.
        assert!(key("max(l_shipdate)").is_ok());
    }

    #[test]
    fn collecting_aggregates() {
        let ast = parse("sum(l_quantity) / count(*) + 1");
        let mut found = Vec::new();
        collect_aggregates(&ast, &mut found);
        let names: Vec<String> = found.iter().map(|f| f.to_string()).collect();
        assert_eq!(names, ["sum(l_quantity)", "count(*)"]);
        assert!(contains_aggregate(&ast));
        assert!(!contains_aggregate(&parse("l_quantity + 1")));
    }

    #[test]
    fn above_an_aggregate() {
        // GROUP BY l_returnflag, l_orderkey; aggregates SUM(l_quantity), COUNT(*).
        let schema = input();
        let grouping = Grouping {
            group_exprs: vec![Expr::col(3), Expr::col(5)],
            aggregates: vec![
                AggregateKey {
                    func: AggregateFunction::Sum,
                    arg: Some(Expr::col(0)),
                },
                AggregateKey {
                    func: AggregateFunction::Count,
                    arg: None,
                },
            ],
            output: Schema::new(vec![
                Field::qualified("lineitem", "l_returnflag", DataType::Utf8),
                Field::qualified("lineitem", "l_orderkey", DataType::Int64),
                Field::new("s", DataType::Float64),
                Field::new("n", DataType::Int64),
            ]),
        };
        let builder = ExprBuilder::above_aggregate(&schema, &grouping);
        let build = |sql: &str| builder.build(&parse(sql)).map(|e| e.to_string());
        // Group columns and aggregates map to Aggregate output columns.
        assert_eq!(build("l_returnflag").unwrap(), "$0");
        assert_eq!(build("SUM(l_quantity)").unwrap(), "$2");
        assert_eq!(build("count(*)").unwrap(), "$3");
        // Expressions over group columns and aggregates.
        assert_eq!(build("l_orderkey + 1").unwrap(), "$1 + 1");
        assert_eq!(
            build("sum(l_quantity) / count(*)").unwrap(),
            "$2 / CAST($3 AS DOUBLE)"
        );
        // A column that is neither grouped nor aggregated.
        let err = build("l_discount").unwrap_err();
        assert!(
            err.to_string()
                .contains("l_discount must appear in GROUP BY"),
            "{err}"
        );
    }
}
