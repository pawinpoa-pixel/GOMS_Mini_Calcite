//! Helpers that read and rewrite the column indices inside expressions.
//!
//! Because expressions refer to columns by position (`$n`), moving an expression from one
//! operator to another changes what each position means. Every optimizer rule that does
//! that goes through one of these helpers:
//!
//! | Situation | Helper |
//! | --- | --- |
//! | Which columns does a predicate use? (pruning, which join side it belongs to) | [`input_refs`] |
//! | Move a predicate between a join's right input and the join itself | [`shift`] |
//! | Drop unused columns, or swap a join's inputs | [`remap`] (+ [`mapping_for_kept_columns`]) |
//! | Push a filter below a project, or merge two projects | [`substitute`] |
//!
//! All of them are built on [`rewrite_input_refs`], which visits every `InputRef` once.
//! Helpers return an error instead of producing an index that points at the wrong column.

use std::collections::BTreeSet;

use crate::error::{CommonError, Result};
use crate::expr::Expr;

/// The set of input columns that `expr` reads, in increasing order.
pub fn input_refs(expr: &Expr) -> BTreeSet<usize> {
    let mut refs = BTreeSet::new();
    collect_input_refs(expr, &mut refs);
    refs
}

fn collect_input_refs(expr: &Expr, refs: &mut BTreeSet<usize>) {
    match expr {
        Expr::InputRef(index) => {
            refs.insert(*index);
        }
        Expr::Literal(_) => {}
        Expr::BinaryOp { left, right, .. } => {
            collect_input_refs(left, refs);
            collect_input_refs(right, refs);
        }
        Expr::Not(inner) => collect_input_refs(inner, refs),
        Expr::Cast { expr, .. } => collect_input_refs(expr, refs),
    }
}

/// Returns a copy of `expr` in which every `InputRef(i)` is replaced by `replace(i)`.
/// Everything else is copied unchanged. Stops at the first error.
pub fn rewrite_input_refs<F>(expr: &Expr, replace: &mut F) -> Result<Expr>
where
    F: FnMut(usize) -> Result<Expr>,
{
    Ok(match expr {
        Expr::InputRef(index) => replace(*index)?,
        Expr::Literal(_) => expr.clone(),
        Expr::BinaryOp { op, left, right } => Expr::BinaryOp {
            op: *op,
            left: Box::new(rewrite_input_refs(left, replace)?),
            right: Box::new(rewrite_input_refs(right, replace)?),
        },
        Expr::Not(inner) => Expr::Not(Box::new(rewrite_input_refs(inner, replace)?)),
        Expr::Cast { expr, data_type } => Expr::Cast {
            expr: Box::new(rewrite_input_refs(expr, replace)?),
            data_type: *data_type,
        },
    })
}

/// Adds `delta` to every column index.
///
/// A join's output is its left columns followed by its right columns, so with a left input
/// of width `L`:
/// - a right-input expression becomes a join expression with `shift(e, L)`;
/// - a join expression that only uses right columns becomes a right-input expression with
///   `shift(e, -L)`.
///
/// Fails if an index would become negative, which means the expression used a column from
/// the wrong side.
pub fn shift(expr: &Expr, delta: isize) -> Result<Expr> {
    rewrite_input_refs(expr, &mut |index| {
        index
            .checked_add_signed(delta)
            .map(Expr::InputRef)
            .ok_or(CommonError::NegativeColumn { index, delta })
    })
}

/// Renames column indices through a table: column `i` becomes `mapping[i]`.
///
/// `mapping[i] == None` means column `i` no longer exists (for example it was pruned);
/// using such a column is an error, as is an index past the end of `mapping`.
pub fn remap(expr: &Expr, mapping: &[Option<usize>]) -> Result<Expr> {
    rewrite_input_refs(expr, &mut |index| match mapping.get(index) {
        Some(Some(new_index)) => Ok(Expr::InputRef(*new_index)),
        Some(None) => Err(CommonError::UnmappedColumn { index }),
        None => Err(CommonError::ColumnOutOfRange {
            index,
            len: mapping.len(),
        }),
    })
}

/// Replaces each column `i` with the expression `exprs[i]`.
///
/// Used to move an expression below a Project whose output column `i` is computed by
/// `exprs[i]`: a Filter `$0 > 100` above `Project[$2 * $3, $0]` becomes the Filter
/// `$2 * $3 > 100` below it. Merging two Projects works the same way.
pub fn substitute(expr: &Expr, exprs: &[Expr]) -> Result<Expr> {
    rewrite_input_refs(expr, &mut |index| {
        exprs
            .get(index)
            .cloned()
            .ok_or(CommonError::ColumnOutOfRange {
                index,
                len: exprs.len(),
            })
    })
}

/// Builds the [`remap`] table for keeping only some columns of an input.
///
/// If an input of `input_width` columns is narrowed to the columns `kept` (in that order),
/// old column `kept[j]` becomes new column `j`, and every other column maps to `None`.
/// If a column appears in `kept` more than once, its first position is used.
pub fn mapping_for_kept_columns(kept: &[usize], input_width: usize) -> Result<Vec<Option<usize>>> {
    let mut mapping = vec![None; input_width];
    for (new_index, &old_index) in kept.iter().enumerate() {
        let slot = mapping
            .get_mut(old_index)
            .ok_or(CommonError::ColumnOutOfRange {
                index: old_index,
                len: input_width,
            })?;
        if slot.is_none() {
            *slot = Some(new_index);
        }
    }
    Ok(mapping)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::BinaryOp::*;
    use crate::types::{DataType, ScalarValue};

    fn col(i: usize) -> Expr {
        Expr::col(i)
    }

    /// `$a = $b`
    fn eq(a: usize, b: usize) -> Expr {
        Expr::binary(Eq, col(a), col(b))
    }

    /// An expression touching every kind of node: NOT(CAST($a AS DOUBLE) * (1 - $b) > 'x' AND $c = 7)
    fn every_node(a: usize, b: usize, c: usize) -> Expr {
        Expr::negate(Expr::and(
            Expr::binary(
                Gt,
                Expr::binary(
                    Multiply,
                    Expr::cast(col(a), DataType::Float64),
                    Expr::binary(Minus, Expr::lit(1i64), col(b)),
                ),
                Expr::lit("x"),
            ),
            Expr::binary(Eq, col(c), Expr::lit(7i64)),
        ))
    }

    fn set(items: &[usize]) -> BTreeSet<usize> {
        items.iter().copied().collect()
    }

    // ---- input_refs -------------------------------------------------------------------------

    #[test]
    fn input_refs_of_constants_is_empty() {
        assert!(input_refs(&Expr::lit(1i64)).is_empty());
        let only_literals = Expr::binary(Plus, Expr::lit(1i64), Expr::lit(2i64));
        assert!(input_refs(&only_literals).is_empty());
    }

    #[test]
    fn input_refs_finds_every_column_once_in_order() {
        assert_eq!(input_refs(&col(4)), set(&[4]));
        assert_eq!(input_refs(&every_node(7, 2, 9)), set(&[2, 7, 9]));
        // Duplicates are collapsed.
        let dup = Expr::and(eq(3, 1), eq(1, 3));
        assert_eq!(input_refs(&dup), set(&[1, 3]));
    }

    // ---- shift ------------------------------------------------------------------------------

    #[test]
    fn shift_moves_every_column_and_nothing_else() {
        let shifted = shift(&every_node(0, 1, 2), 10).unwrap();
        assert_eq!(shifted, every_node(10, 11, 12));
        // Literals keep their value even if they look like indices.
        let lit = Expr::binary(Plus, col(0), Expr::lit(0i64));
        assert_eq!(
            shift(&lit, 5).unwrap(),
            Expr::binary(Plus, col(5), Expr::lit(0i64))
        );
    }

    #[test]
    fn shift_by_zero_is_identity() {
        let e = every_node(3, 0, 8);
        assert_eq!(shift(&e, 0).unwrap(), e);
    }

    #[test]
    fn shift_into_and_out_of_join_space() {
        // Join of left (3 columns) and right (2 columns). A predicate on right's column 1
        // is $1 inside the right input, and $4 at the join.
        let left_width = 3;
        let right_local = Expr::binary(Gt, col(1), Expr::lit(5i64));
        let at_join = shift(&right_local, left_width).unwrap();
        assert_eq!(at_join, Expr::binary(Gt, col(4), Expr::lit(5i64)));
        // And back again.
        assert_eq!(shift(&at_join, -left_width).unwrap(), right_local);
    }

    #[test]
    fn shift_below_zero_is_an_error() {
        // $2 belongs to the left side of a join with left width 3; it cannot move right.
        let left_column = Expr::and(eq(3, 4), eq(2, 4));
        assert_eq!(
            shift(&left_column, -3),
            Err(CommonError::NegativeColumn {
                index: 2,
                delta: -3
            })
        );
        // The exact boundary is fine: $3 - 3 = $0.
        assert_eq!(shift(&col(3), -3).unwrap(), col(0));
    }

    #[test]
    fn shift_commutes_with_input_refs() {
        let e = every_node(5, 1, 3);
        let delta = 4;
        let shifted_refs: BTreeSet<usize> = input_refs(&e).iter().map(|i| i + 4).collect();
        assert_eq!(input_refs(&shift(&e, delta).unwrap()), shifted_refs);
    }

    #[test]
    fn shifts_compose() {
        let e = every_node(5, 1, 3);
        let twice = shift(&shift(&e, 7).unwrap(), -2).unwrap();
        assert_eq!(twice, shift(&e, 5).unwrap());
    }

    // ---- remap ------------------------------------------------------------------------------

    #[test]
    fn remap_after_pruning_columns() {
        // A 6-column input narrowed to columns [1, 4, 5]: $4 -> $1, $5 -> $2.
        let mapping = mapping_for_kept_columns(&[1, 4, 5], 6).unwrap();
        let pred = Expr::and(eq(4, 5), Expr::binary(Lt, col(1), Expr::lit(24.0)));
        let expected = Expr::and(eq(1, 2), Expr::binary(Lt, col(0), Expr::lit(24.0)));
        assert_eq!(remap(&pred, &mapping).unwrap(), expected);
    }

    #[test]
    fn remap_of_pruned_column_is_an_error() {
        let mapping = mapping_for_kept_columns(&[1, 4, 5], 6).unwrap();
        assert_eq!(
            remap(&eq(1, 3), &mapping),
            Err(CommonError::UnmappedColumn { index: 3 })
        );
    }

    #[test]
    fn remap_past_the_mapping_is_an_error() {
        let mapping = vec![Some(0), Some(1)];
        assert_eq!(
            remap(&col(2), &mapping),
            Err(CommonError::ColumnOutOfRange { index: 2, len: 2 })
        );
    }

    #[test]
    fn remap_with_identity_mapping_is_identity() {
        let e = every_node(0, 3, 2);
        let identity: Vec<Option<usize>> = (0..4).map(Some).collect();
        assert_eq!(remap(&e, &identity).unwrap(), e);
    }

    /// The mapping for swapping a join's inputs (JoinCommute): with left width `l` and right
    /// width `r`, left column `i` moves to `r + i` and right column `l + j` moves to `j`.
    fn commute_mapping(l: usize, r: usize) -> Vec<Option<usize>> {
        (0..l + r)
            .map(|i| Some(if i < l { r + i } else { i - l }))
            .collect()
    }

    #[test]
    fn remap_swaps_join_sides() {
        // Left has 3 columns, right has 2. Condition: left.$0 = right.$1, i.e. $0 = $4.
        let cond = eq(0, 4);
        let swapped = remap(&cond, &commute_mapping(3, 2)).unwrap();
        // After swapping, right comes first: right.$1 is $1 and left.$0 is $2.
        assert_eq!(swapped, eq(2, 1));
        // Swapping back restores the original.
        assert_eq!(remap(&swapped, &commute_mapping(2, 3)).unwrap(), cond);
    }

    #[test]
    fn remap_does_not_touch_literals() {
        let e = Expr::binary(Eq, col(0), Expr::lit(ScalarValue::Int64(0)));
        let mapping = vec![Some(9)];
        assert_eq!(
            remap(&e, &mapping).unwrap(),
            Expr::binary(Eq, col(9), Expr::lit(ScalarValue::Int64(0)))
        );
    }

    // ---- mapping_for_kept_columns -----------------------------------------------------------

    #[test]
    fn kept_columns_mapping() {
        assert_eq!(
            mapping_for_kept_columns(&[2, 0], 4).unwrap(),
            vec![Some(1), None, Some(0), None]
        );
        assert_eq!(mapping_for_kept_columns(&[], 2).unwrap(), vec![None, None]);
        assert_eq!(mapping_for_kept_columns(&[], 0).unwrap(), vec![]);
        // Duplicates keep their first position.
        assert_eq!(
            mapping_for_kept_columns(&[1, 1], 2).unwrap(),
            vec![None, Some(0)]
        );
        assert_eq!(
            mapping_for_kept_columns(&[0, 3], 3),
            Err(CommonError::ColumnOutOfRange { index: 3, len: 3 })
        );
    }

    // ---- substitute -------------------------------------------------------------------------

    #[test]
    fn substitute_pushes_filter_below_project() {
        // Project computes [$2 * $3, $0]; the filter above it is `$0 > 100 AND $1 = 5`.
        let project = vec![Expr::binary(Multiply, col(2), col(3)), col(0)];
        let filter = Expr::and(
            Expr::binary(Gt, col(0), Expr::lit(100i64)),
            Expr::binary(Eq, col(1), Expr::lit(5i64)),
        );
        let pushed = substitute(&filter, &project).unwrap();
        assert_eq!(pushed.to_string(), "$2 * $3 > 100 AND $0 = 5");
    }

    #[test]
    fn substitute_keeps_operator_precedence() {
        // Project column 0 is `$1 + $2`; above it, `$0 * 2` must become `($1 + $2) * 2`.
        let project = vec![Expr::binary(Plus, col(1), col(2))];
        let above = Expr::binary(Multiply, col(0), Expr::lit(2i64));
        let merged = substitute(&above, &project).unwrap();
        assert_eq!(merged.to_string(), "($1 + $2) * 2");
    }

    #[test]
    fn substitute_merges_projects() {
        // Bottom project: [$5, $6, $0]. Top project: [$0 * (1 - $1), $2].
        let bottom = vec![col(5), col(6), col(0)];
        let top = [
            Expr::binary(
                Multiply,
                col(0),
                Expr::binary(Minus, Expr::lit(1i64), col(1)),
            ),
            col(2),
        ];
        let merged: Vec<Expr> = top
            .iter()
            .map(|e| substitute(e, &bottom).unwrap())
            .collect();
        assert_eq!(merged[0].to_string(), "$5 * (1 - $6)");
        assert_eq!(merged[1], col(0));
    }

    #[test]
    fn substitute_with_plain_columns_equals_remap() {
        let e = every_node(0, 1, 2);
        let exprs = vec![col(7), col(3), col(5)];
        let mapping = vec![Some(7), Some(3), Some(5)];
        assert_eq!(
            substitute(&e, &exprs).unwrap(),
            remap(&e, &mapping).unwrap()
        );
    }

    #[test]
    fn substitute_with_identity_is_identity() {
        let e = every_node(2, 0, 1);
        let identity: Vec<Expr> = (0..3).map(col).collect();
        assert_eq!(substitute(&e, &identity).unwrap(), e);
    }

    #[test]
    fn substitute_out_of_range_is_an_error() {
        assert_eq!(
            substitute(&eq(0, 2), &[col(0), col(1)]),
            Err(CommonError::ColumnOutOfRange { index: 2, len: 2 })
        );
    }

    #[test]
    fn substitute_then_shift_equals_shift_of_project_exprs() {
        // Pushing through a project and then into a join's right side is the same as first
        // shifting the project's expressions.
        let project = vec![Expr::binary(Plus, col(0), col(1)), col(1)];
        let filter = Expr::binary(Gt, col(0), col(1));
        let a = shift(&substitute(&filter, &project).unwrap(), 3).unwrap();
        let shifted_project: Vec<Expr> = project.iter().map(|e| shift(e, 3).unwrap()).collect();
        let b = substitute(&filter, &shifted_project).unwrap();
        assert_eq!(a, b);
    }
}
