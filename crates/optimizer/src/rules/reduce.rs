//! Expression simplification: constant folding and boolean identities, applied to the
//! expressions inside Filter, Project and Join nodes (Calcite's `ReduceExpressionsRule`).
//!
//! - Operators on literals are computed: `1.0 - 0.05` becomes `0.95`.
//! - Boolean identities: `x AND TRUE` → `x`, `x AND FALSE` → `FALSE`, `x OR TRUE` → `TRUE`,
//!   `x OR FALSE` → `x`, `NOT NOT x` → `x`. These hold in SQL's three-valued logic too,
//!   for example `NULL AND FALSE` is `FALSE`.
//! - A Filter whose condition becomes `TRUE` is removed.
//!
//! Folding never hides a run-time error: integer overflow and division by zero are left in
//! place, so the query still fails when it runs.

use common::{BinaryOp, DataType, Expr, LogicalPlan, Result, ScalarValue};

use crate::rule::Rule;

/// Simplifies the condition of a Filter, and removes the Filter if it becomes `TRUE`.
pub struct ReduceFilterExpressions;

/// Simplifies every expression of a Project.
pub struct ReduceProjectExpressions;

/// Simplifies the condition of a Join.
pub struct ReduceJoinExpressions;

impl Rule for ReduceFilterExpressions {
    fn name(&self) -> &'static str {
        "ReduceFilterExpressions"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Filter { input, predicate } = plan else {
            return Ok(None);
        };
        let reduced = simplify(predicate);
        Ok(if reduced == Expr::lit(true) {
            Some(input.as_ref().clone())
        } else if reduced != *predicate {
            Some(input.as_ref().clone().filter(reduced))
        } else {
            None
        })
    }
}

impl Rule for ReduceProjectExpressions {
    fn name(&self) -> &'static str {
        "ReduceProjectExpressions"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Project {
            input,
            exprs,
            names,
        } = plan
        else {
            return Ok(None);
        };
        let reduced: Vec<Expr> = exprs.iter().map(simplify).collect();
        Ok((reduced != *exprs).then(|| input.as_ref().clone().project(reduced, names.clone())))
    }
}

impl Rule for ReduceJoinExpressions {
    fn name(&self) -> &'static str {
        "ReduceJoinExpressions"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Join {
            left,
            right,
            condition,
        } = plan
        else {
            return Ok(None);
        };
        let reduced = simplify(condition);
        Ok((reduced != *condition)
            .then(|| left.as_ref().clone().join(right.as_ref().clone(), reduced)))
    }
}

/// `expr` with constant parts computed and boolean identities applied, bottom up.
pub fn simplify(expr: &Expr) -> Expr {
    match expr {
        Expr::InputRef(_) | Expr::Literal(_) => expr.clone(),
        Expr::Cast { expr, data_type } => {
            let inner = simplify(expr);
            match (&inner, data_type) {
                (Expr::Literal(ScalarValue::Int64(v)), DataType::Float64) => Expr::lit(*v as f64),
                (Expr::Literal(value), _) if value.data_type() == Some(*data_type) => inner,
                _ => Expr::cast(inner, *data_type),
            }
        }
        Expr::Not(inner) => match simplify(inner) {
            Expr::Literal(ScalarValue::Boolean(b)) => Expr::lit(!b),
            Expr::Not(x) => *x,
            other => Expr::negate(other),
        },
        Expr::BinaryOp { op, left, right } => {
            let (l, r) = (simplify(left), simplify(right));
            match op {
                BinaryOp::And => simplify_and(l, r),
                BinaryOp::Or => simplify_or(l, r),
                _ => match (&l, &r) {
                    (Expr::Literal(a), Expr::Literal(b)) => fold(*op, a, b)
                        .map(Expr::Literal)
                        .unwrap_or_else(|| Expr::binary(*op, l, r)),
                    _ => Expr::binary(*op, l, r),
                },
            }
        }
    }
}

const TRUE: Expr = Expr::Literal(ScalarValue::Boolean(true));
const FALSE: Expr = Expr::Literal(ScalarValue::Boolean(false));

fn simplify_and(l: Expr, r: Expr) -> Expr {
    if l == FALSE || r == FALSE {
        FALSE
    } else if l == TRUE {
        r
    } else if r == TRUE {
        l
    } else {
        Expr::and(l, r)
    }
}

fn simplify_or(l: Expr, r: Expr) -> Expr {
    if l == TRUE || r == TRUE {
        TRUE
    } else if l == FALSE {
        r
    } else if r == FALSE {
        l
    } else {
        Expr::binary(BinaryOp::Or, l, r)
    }
}

/// `a op b` for two literals, or `None` if it should not be computed now (a run-time
/// error, NULL, or types that the validator would not have allowed).
fn fold(op: BinaryOp, a: &ScalarValue, b: &ScalarValue) -> Option<ScalarValue> {
    use ScalarValue::*;
    use std::cmp::Ordering;
    if op.is_arithmetic() {
        return match (a, b) {
            (Int64(x), Int64(y)) => match op {
                BinaryOp::Plus => x.checked_add(*y),
                BinaryOp::Minus => x.checked_sub(*y),
                BinaryOp::Multiply => x.checked_mul(*y),
                _ => x.checked_div(*y),
            }
            .map(Int64),
            (Float64(x), Float64(y)) => match op {
                BinaryOp::Plus => Some(Float64(x + y)),
                BinaryOp::Minus => Some(Float64(x - y)),
                BinaryOp::Multiply => Some(Float64(x * y)),
                _ if *y == 0.0 => None,
                _ => Some(Float64(x / y)),
            },
            _ => None,
        };
    }
    let ordering: Ordering = match (a, b) {
        (Int64(x), Int64(y)) => x.cmp(y),
        (Float64(x), Float64(y)) => x.partial_cmp(y)?,
        (Utf8(x), Utf8(y)) => x.cmp(y),
        (Date32(x), Date32(y)) => x.cmp(y),
        (Boolean(x), Boolean(y)) => x.cmp(y),
        _ => return None,
    };
    let result = match op {
        BinaryOp::Eq => ordering.is_eq(),
        BinaryOp::NotEq => ordering.is_ne(),
        BinaryOp::Lt => ordering.is_lt(),
        BinaryOp::LtEq => ordering.is_le(),
        BinaryOp::Gt => ordering.is_gt(),
        BinaryOp::GtEq => ordering.is_ge(),
        _ => return None,
    };
    Some(Boolean(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use BinaryOp::*;

    fn s(expr: Expr) -> String {
        simplify(&expr).to_string()
    }

    #[test]
    fn folds_arithmetic_and_comparisons_on_literals() {
        assert_eq!(
            s(Expr::binary(Minus, Expr::lit(1.0), Expr::lit(0.25))),
            "0.75"
        );
        assert_eq!(
            s(Expr::binary(Multiply, Expr::lit(6i64), Expr::lit(7i64))),
            "42"
        );
        assert_eq!(s(Expr::binary(Lt, Expr::lit("a"), Expr::lit("b"))), "TRUE");
        assert_eq!(
            s(Expr::binary(
                Gt,
                Expr::col(0),
                Expr::binary(Plus, Expr::lit(1i64), Expr::lit(2i64))
            )),
            "$0 > 3"
        );
        assert_eq!(s(Expr::cast(Expr::lit(2i64), DataType::Float64)), "2.0");
    }

    #[test]
    fn leaves_run_time_errors_in_place() {
        let overflow = Expr::binary(Plus, Expr::lit(i64::MAX), Expr::lit(1i64));
        assert_eq!(simplify(&overflow), overflow);
        let by_zero = Expr::binary(Divide, Expr::lit(1i64), Expr::lit(0i64));
        assert_eq!(simplify(&by_zero), by_zero);
    }

    #[test]
    fn applies_boolean_identities() {
        let x = Expr::binary(Gt, Expr::col(0), Expr::lit(1i64));
        assert_eq!(s(Expr::and(x.clone(), TRUE)), "$0 > 1");
        assert_eq!(s(Expr::and(TRUE, x.clone())), "$0 > 1");
        assert_eq!(s(Expr::and(x.clone(), FALSE)), "FALSE");
        assert_eq!(s(Expr::binary(Or, x.clone(), TRUE)), "TRUE");
        assert_eq!(s(Expr::binary(Or, FALSE, x.clone())), "$0 > 1");
        assert_eq!(s(Expr::negate(Expr::negate(x.clone()))), "$0 > 1");
        assert_eq!(
            s(Expr::negate(Expr::binary(
                Eq,
                Expr::lit(1i64),
                Expr::lit(2i64)
            ))),
            "TRUE"
        );
    }
}
