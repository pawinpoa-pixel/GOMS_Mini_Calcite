//! Scalar expressions, aggregate calls and sort keys.
//!
//! After validation, an expression never refers to a column by name. It refers to a position
//! in its input's schema with [`Expr::InputRef`], like Calcite's `RexInputRef`. That makes
//! optimizer rules simple, but it means every rule that moves an expression past another
//! operator must fix up the positions; the helpers for that are in [`crate::index`].

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{CommonError, Result};
use crate::types::{DataType, ScalarValue, Schema};

/// A binary operator: comparison, boolean or arithmetic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BinaryOp {
    // Comparison
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    // Boolean
    And,
    Or,
    // Arithmetic
    Plus,
    Minus,
    Multiply,
    Divide,
}

impl BinaryOp {
    pub fn is_comparison(self) -> bool {
        use BinaryOp::*;
        matches!(self, Eq | NotEq | Lt | LtEq | Gt | GtEq)
    }

    pub fn is_logical(self) -> bool {
        matches!(self, BinaryOp::And | BinaryOp::Or)
    }

    pub fn is_arithmetic(self) -> bool {
        use BinaryOp::*;
        matches!(self, Plus | Minus | Multiply | Divide)
    }

    /// The SQL spelling of the operator.
    pub fn symbol(self) -> &'static str {
        use BinaryOp::*;
        match self {
            Eq => "=",
            NotEq => "<>",
            Lt => "<",
            LtEq => "<=",
            Gt => ">",
            GtEq => ">=",
            And => "AND",
            Or => "OR",
            Plus => "+",
            Minus => "-",
            Multiply => "*",
            Divide => "/",
        }
    }

    /// Binding strength, used only to print the fewest parentheses.
    fn precedence(self) -> u8 {
        use BinaryOp::*;
        match self {
            Or => 1,
            And => 2,
            Eq | NotEq | Lt | LtEq | Gt | GtEq => 3,
            Plus | Minus => 4,
            Multiply | Divide => 5,
        }
    }

    /// True if `a op (b op c)` equals `(a op b) op c`, so the right operand needs no
    /// parentheses at equal precedence.
    fn is_associative(self) -> bool {
        use BinaryOp::*;
        matches!(self, And | Or | Plus | Multiply)
    }
}

/// A scalar expression, evaluated once per input row.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Expr {
    /// Column `n` of the input (printed as `$n`).
    InputRef(usize),
    /// A constant.
    Literal(ScalarValue),
    /// `left op right`.
    BinaryOp {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /// Boolean negation.
    Not(Box<Expr>),
    /// Type conversion, inserted by the validator, for example to turn the integer `1` in
    /// `1 - l_discount` into a float.
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
    },
}

impl Expr {
    /// A reference to input column `index`.
    pub fn col(index: usize) -> Expr {
        Expr::InputRef(index)
    }

    /// A literal value.
    pub fn lit(value: impl Into<ScalarValue>) -> Expr {
        Expr::Literal(value.into())
    }

    /// `left op right`.
    pub fn binary(op: BinaryOp, left: Expr, right: Expr) -> Expr {
        Expr::BinaryOp {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// `left AND right`.
    pub fn and(left: Expr, right: Expr) -> Expr {
        Expr::binary(BinaryOp::And, left, right)
    }

    /// `NOT expr`.
    pub fn negate(expr: Expr) -> Expr {
        Expr::Not(Box::new(expr))
    }

    /// `CAST(expr AS data_type)`.
    pub fn cast(expr: Expr, data_type: DataType) -> Expr {
        Expr::Cast {
            expr: Box::new(expr),
            data_type,
        }
    }

    /// The parts of an AND chain: `a AND (b AND c)` gives `[a, b, c]`. Any other expression
    /// gives itself.
    pub fn conjuncts(&self) -> Vec<&Expr> {
        match self {
            Expr::BinaryOp {
                op: BinaryOp::And,
                left,
                right,
            } => {
                let mut parts = left.conjuncts();
                parts.extend(right.conjuncts());
                parts
            }
            other => vec![other],
        }
    }

    /// The AND of `parts`, left to right, or `None` if there are none.
    pub fn conjunction(parts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
        parts.into_iter().reduce(Expr::and)
    }

    /// The type this expression produces when evaluated over rows of `input`.
    ///
    /// Comparisons and boolean operators produce `Boolean`. Arithmetic needs numeric operands
    /// and produces `Int64` if both sides are `Int64`, otherwise `Float64`.
    pub fn data_type(&self, input: &Schema) -> Result<DataType> {
        match self {
            Expr::InputRef(index) => {
                input
                    .field(*index)
                    .map(|f| f.data_type)
                    .ok_or(CommonError::ColumnOutOfRange {
                        index: *index,
                        len: input.len(),
                    })
            }
            Expr::Literal(value) => value
                .data_type()
                .ok_or_else(|| CommonError::Type("cannot infer the type of NULL".into())),
            Expr::BinaryOp { op, left, right } => {
                let l = left.data_type(input)?;
                let r = right.data_type(input)?;
                if op.is_arithmetic() {
                    if !l.is_numeric() || !r.is_numeric() {
                        return Err(CommonError::Type(format!(
                            "operator {} needs numbers, got {l} and {r}",
                            op.symbol()
                        )));
                    }
                    if l == DataType::Int64 && r == DataType::Int64 {
                        Ok(DataType::Int64)
                    } else {
                        Ok(DataType::Float64)
                    }
                } else {
                    Ok(DataType::Boolean)
                }
            }
            Expr::Not(_) => Ok(DataType::Boolean),
            Expr::Cast { data_type, .. } => Ok(*data_type),
        }
    }
}

impl fmt::Display for Expr {
    /// Prints the expression in SQL-like form with columns as `$n`, for example
    /// `$5 * (1 - $6)`. Parentheses appear only where precedence requires them.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Expr::InputRef(index) => write!(f, "${index}"),
            Expr::Literal(value) => write!(f, "{value}"),
            Expr::BinaryOp { op, left, right } => {
                write_operand(f, left, *op, false)?;
                write!(f, " {} ", op.symbol())?;
                write_operand(f, right, *op, true)
            }
            Expr::Not(expr) => write!(f, "NOT ({expr})"),
            Expr::Cast { expr, data_type } => write!(f, "CAST({expr} AS {data_type})"),
        }
    }
}

/// Writes one operand of `parent`, adding parentheses if it binds less tightly.
fn write_operand(
    f: &mut fmt::Formatter<'_>,
    operand: &Expr,
    parent: BinaryOp,
    is_right: bool,
) -> fmt::Result {
    let needs_parens = match operand {
        Expr::BinaryOp { op, .. } => {
            op.precedence() < parent.precedence()
                || (is_right && op.precedence() == parent.precedence() && !parent.is_associative())
                // Comparisons do not chain: `a = b = c` is unclear, so always bracket them.
                || (op.is_comparison() && parent.is_comparison())
        }
        _ => false,
    };
    if needs_parens {
        write!(f, "({operand})")
    } else {
        write!(f, "{operand}")
    }
}

/// An aggregate function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AggregateFunction {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl fmt::Display for AggregateFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            AggregateFunction::Count => "COUNT",
            AggregateFunction::Sum => "SUM",
            AggregateFunction::Avg => "AVG",
            AggregateFunction::Min => "MIN",
            AggregateFunction::Max => "MAX",
        };
        f.write_str(name)
    }
}

/// One aggregate computed by an Aggregate node, for example `SUM($3) AS revenue`.
///
/// As in Calcite, the argument is a column index, not an expression: the plan builder puts
/// a Project below the Aggregate to compute expressions such as `l_extendedprice * (1 -
/// l_discount)` first. `arg` is `None` only for `COUNT(*)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AggregateCall {
    pub func: AggregateFunction,
    pub arg: Option<usize>,
    /// Output column name.
    pub name: String,
}

impl AggregateCall {
    pub fn new(func: AggregateFunction, arg: Option<usize>, name: impl Into<String>) -> Self {
        AggregateCall {
            func,
            arg,
            name: name.into(),
        }
    }

    /// The type of the aggregate's result for an input with schema `input`.
    pub fn data_type(&self, input: &Schema) -> Result<DataType> {
        let arg_type = match self.arg {
            Some(index) => Some(Expr::InputRef(index).data_type(input)?),
            None => None,
        };
        match (self.func, arg_type) {
            (AggregateFunction::Count, _) => Ok(DataType::Int64),
            (func, None) => Err(CommonError::Type(format!("{func}(*) is not supported"))),
            (AggregateFunction::Avg, Some(t)) if t.is_numeric() => Ok(DataType::Float64),
            (AggregateFunction::Sum, Some(t)) if t.is_numeric() => Ok(t),
            (AggregateFunction::Min | AggregateFunction::Max, Some(t)) => Ok(t),
            (func, Some(t)) => Err(CommonError::Type(format!("{func} needs a number, got {t}"))),
        }
    }
}

impl fmt::Display for AggregateCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.arg {
            Some(index) => write!(f, "{}(${index})", self.func),
            None => write!(f, "{}(*)", self.func),
        }
    }
}

/// One key of a sort order: a column and a direction. TPC-H has no NULLs, so there is no
/// NULLS FIRST/LAST option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SortKey {
    pub column: usize,
    pub ascending: bool,
}

impl SortKey {
    pub fn asc(column: usize) -> Self {
        SortKey {
            column,
            ascending: true,
        }
    }

    pub fn desc(column: usize) -> Self {
        SortKey {
            column,
            ascending: false,
        }
    }
}

impl fmt::Display for SortKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dir = if self.ascending { "ASC" } else { "DESC" };
        write!(f, "${} {dir}", self.column)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Field;
    use BinaryOp::*;

    /// A slice of `lineitem`: quantity, extendedprice, discount, returnflag, shipdate.
    fn lineitem() -> Schema {
        Schema::new(vec![
            Field::qualified("lineitem", "l_quantity", DataType::Float64),
            Field::qualified("lineitem", "l_extendedprice", DataType::Float64),
            Field::qualified("lineitem", "l_discount", DataType::Float64),
            Field::qualified("lineitem", "l_returnflag", DataType::Utf8),
            Field::qualified("lineitem", "l_shipdate", DataType::Date32),
            Field::qualified("lineitem", "l_orderkey", DataType::Int64),
        ])
    }

    #[test]
    fn conjuncts_flatten_and_chains() {
        let (a, b, c) = (Expr::col(0), Expr::col(1), Expr::col(2));
        let nested = Expr::and(a.clone(), Expr::and(b.clone(), c.clone()));
        assert_eq!(nested.conjuncts(), [&a, &b, &c]);
        let or = Expr::binary(Or, a.clone(), b.clone());
        assert_eq!(or.conjuncts(), [&or]);
        let rebuilt = Expr::conjunction([a.clone(), b.clone(), c.clone()]).unwrap();
        assert_eq!(rebuilt.to_string(), "$0 AND $1 AND $2");
        assert_eq!(Expr::conjunction([a.clone()]), Some(a));
        assert_eq!(Expr::conjunction([]), None);
    }

    #[test]
    fn data_type_of_columns_and_literals() {
        let s = lineitem();
        assert_eq!(Expr::col(3).data_type(&s), Ok(DataType::Utf8));
        assert_eq!(Expr::lit(1i64).data_type(&s), Ok(DataType::Int64));
        assert_eq!(
            Expr::col(6).data_type(&s),
            Err(CommonError::ColumnOutOfRange { index: 6, len: 6 })
        );
        assert!(Expr::Literal(ScalarValue::Null).data_type(&s).is_err());
    }

    #[test]
    fn data_type_of_operators() {
        let s = lineitem();
        // Comparisons and logic give booleans.
        let cmp = Expr::binary(Lt, Expr::col(0), Expr::lit(24.0));
        assert_eq!(cmp.data_type(&s), Ok(DataType::Boolean));
        let both = Expr::and(cmp.clone(), cmp.clone());
        assert_eq!(both.data_type(&s), Ok(DataType::Boolean));
        assert_eq!(Expr::negate(cmp).data_type(&s), Ok(DataType::Boolean));
        // Arithmetic: int op int is int, anything with a float is float.
        let ints = Expr::binary(Plus, Expr::col(5), Expr::lit(1i64));
        assert_eq!(ints.data_type(&s), Ok(DataType::Int64));
        let mixed = Expr::binary(Minus, Expr::lit(1i64), Expr::col(2));
        assert_eq!(mixed.data_type(&s), Ok(DataType::Float64));
        // Arithmetic on strings or dates is an error.
        let bad = Expr::binary(Plus, Expr::col(3), Expr::lit(1i64));
        assert!(matches!(bad.data_type(&s), Err(CommonError::Type(_))));
        let bad = Expr::binary(Minus, Expr::col(4), Expr::col(4));
        assert!(bad.data_type(&s).is_err());
        // Errors in an operand propagate.
        let bad = Expr::binary(Eq, Expr::col(99), Expr::lit(1i64));
        assert!(matches!(
            bad.data_type(&s),
            Err(CommonError::ColumnOutOfRange { index: 99, .. })
        ));
        // Cast decides its own type.
        let cast = Expr::cast(Expr::lit(1i64), DataType::Float64);
        assert_eq!(cast.data_type(&s), Ok(DataType::Float64));
    }

    #[test]
    fn display_uses_minimal_parentheses() {
        // l_extendedprice * (1 - l_discount)
        let disc_price = Expr::binary(
            Multiply,
            Expr::col(1),
            Expr::binary(Minus, Expr::lit(1i64), Expr::col(2)),
        );
        assert_eq!(disc_price.to_string(), "$1 * (1 - $2)");

        // (a - b) - c needs no parentheses, a - (b - c) does.
        let left_nested = Expr::binary(
            Minus,
            Expr::binary(Minus, Expr::col(0), Expr::col(1)),
            Expr::col(2),
        );
        assert_eq!(left_nested.to_string(), "$0 - $1 - $2");
        let right_nested = Expr::binary(
            Minus,
            Expr::col(0),
            Expr::binary(Minus, Expr::col(1), Expr::col(2)),
        );
        assert_eq!(right_nested.to_string(), "$0 - ($1 - $2)");

        // A chain of ANDs reads naturally; OR inside AND is bracketed.
        let pred = Expr::and(
            Expr::and(
                Expr::binary(GtEq, Expr::col(4), Expr::lit(ScalarValue::Date32(8766))),
                Expr::binary(Lt, Expr::col(0), Expr::lit(24.0)),
            ),
            Expr::binary(
                Or,
                Expr::binary(Eq, Expr::col(3), Expr::lit("R")),
                Expr::binary(Eq, Expr::col(3), Expr::lit("A")),
            ),
        );
        assert_eq!(
            pred.to_string(),
            "$4 >= DATE '1994-01-01' AND $0 < 24.0 AND ($3 = 'R' OR $3 = 'A')"
        );

        assert_eq!(
            Expr::negate(Expr::binary(Eq, Expr::col(0), Expr::col(1))).to_string(),
            "NOT ($0 = $1)"
        );
        assert_eq!(
            Expr::cast(Expr::lit(1i64), DataType::Float64).to_string(),
            "CAST(1 AS DOUBLE)"
        );
    }

    #[test]
    fn aggregate_types_and_display() {
        let s = lineitem();
        let count = AggregateCall::new(AggregateFunction::Count, None, "count_order");
        assert_eq!(count.data_type(&s), Ok(DataType::Int64));
        assert_eq!(count.to_string(), "COUNT(*)");

        let sum = AggregateCall::new(AggregateFunction::Sum, Some(5), "s");
        assert_eq!(sum.data_type(&s), Ok(DataType::Int64));
        assert_eq!(sum.to_string(), "SUM($5)");
        let avg = AggregateCall::new(AggregateFunction::Avg, Some(5), "a");
        assert_eq!(avg.data_type(&s), Ok(DataType::Float64));
        let min = AggregateCall::new(AggregateFunction::Min, Some(4), "m");
        assert_eq!(min.data_type(&s), Ok(DataType::Date32));

        let sum_text = AggregateCall::new(AggregateFunction::Sum, Some(3), "x");
        assert!(sum_text.data_type(&s).is_err());
        let sum_star = AggregateCall::new(AggregateFunction::Sum, None, "x");
        assert!(sum_star.data_type(&s).is_err());
        let out_of_range = AggregateCall::new(AggregateFunction::Max, Some(10), "x");
        assert!(out_of_range.data_type(&s).is_err());
    }

    #[test]
    fn sort_key_display() {
        assert_eq!(SortKey::asc(0).to_string(), "$0 ASC");
        assert_eq!(SortKey::desc(1).to_string(), "$1 DESC");
    }
}
