//! Rules that remove columns nothing uses, and tidy up Projects.
//!
//! Pruning starts from a Project, the only node that drops columns. A Project tells the
//! node below which columns are needed: its own expressions' columns, plus whatever that
//! node itself reads (a filter condition, a join condition). The rules push a narrower
//! Project down through Filters and Joins until it reaches a Scan, which then reads only
//! those columns.

use std::collections::BTreeSet;

use common::index::{input_refs, mapping_for_kept_columns, remap, rewrite_input_refs, substitute};
use common::{Expr, LogicalPlan, Result, Schema};

use crate::rule::Rule;

/// `Project(Project(x, inner), outer)` → `Project(x, outer')` with the inner expressions
/// substituted. It is skipped when that would compute a non-trivial inner expression
/// more than once.
pub struct ProjectMerge;

/// Removes a Project that returns its input unchanged: every column, in order, with the
/// same names.
pub struct ProjectRemove;

/// `Project(Filter(x))`: inserts a Project below the Filter that keeps only the columns
/// that the Filter and the Project above need.
pub struct ProjectFilterTranspose;

/// `Project(Join(l, r))`: inserts Projects on each join input that keep only the columns
/// that the join condition and the Project above need.
pub struct ProjectJoinTranspose;

/// `Project(Scan)`: narrows the Scan's schema to the columns the Project uses, so the
/// table is read with fewer columns.
pub struct ProjectScan;

impl Rule for ProjectMerge {
    fn name(&self) -> &'static str {
        "ProjectMerge"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Project {
            input,
            exprs: outer,
            names,
        } = plan
        else {
            return Ok(None);
        };
        let LogicalPlan::Project {
            input: below,
            exprs: inner,
            ..
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let mut uses = vec![0usize; inner.len()];
        for expr in outer {
            rewrite_input_refs(expr, &mut |i| {
                if let Some(n) = uses.get_mut(i) {
                    *n += 1;
                }
                Ok(Expr::col(i))
            })?;
        }
        let duplicates_work = inner
            .iter()
            .zip(&uses)
            .any(|(e, &n)| n > 1 && !matches!(e, Expr::InputRef(_) | Expr::Literal(_)));
        if duplicates_work {
            return Ok(None);
        }
        let merged = outer
            .iter()
            .map(|e| substitute(e, inner))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(below.as_ref().clone().project(merged, names.clone())))
    }
}

impl Rule for ProjectRemove {
    fn name(&self) -> &'static str {
        "ProjectRemove"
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
        let schema = input.schema()?;
        let identity = exprs.len() == schema.len()
            && exprs.iter().enumerate().all(|(i, e)| *e == Expr::col(i))
            && names
                .iter()
                .zip(schema.fields())
                .all(|(n, f)| n.eq_ignore_ascii_case(&f.name));
        Ok(identity.then(|| input.as_ref().clone()))
    }
}

/// The columns read by any of `exprs`.
fn columns_used<'a>(exprs: impl IntoIterator<Item = &'a Expr>) -> BTreeSet<usize> {
    exprs.into_iter().flat_map(input_refs).collect()
}

/// A Project over `plan` that keeps only the columns `kept`, with their own names.
fn keep_columns(plan: &LogicalPlan, schema: &Schema, kept: &[usize]) -> LogicalPlan {
    let exprs = kept.iter().map(|&i| Expr::col(i)).collect();
    let names = kept
        .iter()
        .map(|&i| schema.fields()[i].name.clone())
        .collect();
    plan.clone().project(exprs, names)
}

fn remap_all(exprs: &[Expr], mapping: &[Option<usize>]) -> Result<Vec<Expr>> {
    exprs.iter().map(|e| remap(e, mapping)).collect()
}

impl Rule for ProjectFilterTranspose {
    fn name(&self) -> &'static str {
        "ProjectFilterTranspose"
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
        let LogicalPlan::Filter {
            input: below,
            predicate,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let schema = below.schema()?;
        let used = columns_used(exprs.iter().chain([predicate]));
        if used.len() == schema.len() {
            return Ok(None);
        }
        let kept: Vec<usize> = used.into_iter().collect();
        let mapping = mapping_for_kept_columns(&kept, schema.len())?;
        let filter = keep_columns(below, &schema, &kept).filter(remap(predicate, &mapping)?);
        Ok(Some(
            filter.project(remap_all(exprs, &mapping)?, names.clone()),
        ))
    }
}

impl Rule for ProjectJoinTranspose {
    fn name(&self) -> &'static str {
        "ProjectJoinTranspose"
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
        let LogicalPlan::Join {
            left,
            right,
            condition,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let (left_schema, right_schema) = (left.schema()?, right.schema()?);
        let width = left_schema.len();
        let used = columns_used(exprs.iter().chain([condition]));
        let left_kept: Vec<usize> = used.iter().copied().filter(|&i| i < width).collect();
        let right_kept: Vec<usize> = used
            .iter()
            .filter(|&&i| i >= width)
            .map(|i| i - width)
            .collect();
        let prune_left = left_kept.len() < width;
        let prune_right = right_kept.len() < right_schema.len();
        if !prune_left && !prune_right {
            return Ok(None);
        }
        let new_left = if prune_left {
            keep_columns(left, &left_schema, &left_kept)
        } else {
            left.as_ref().clone()
        };
        let new_right = if prune_right {
            keep_columns(right, &right_schema, &right_kept)
        } else {
            right.as_ref().clone()
        };
        // The new join row is the kept left columns followed by the kept right columns.
        // (A side that is not pruned keeps all its columns, so this holds for it too.)
        let kept: Vec<usize> = left_kept
            .into_iter()
            .chain(right_kept.into_iter().map(|i| i + width))
            .collect();
        let mapping = mapping_for_kept_columns(&kept, width + right_schema.len())?;
        let join = new_left.join(new_right, remap(condition, &mapping)?);
        Ok(Some(
            join.project(remap_all(exprs, &mapping)?, names.clone()),
        ))
    }
}

impl Rule for ProjectScan {
    fn name(&self) -> &'static str {
        "ProjectScan"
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
        let LogicalPlan::Scan { table, schema } = input.as_ref() else {
            return Ok(None);
        };
        let used = columns_used(exprs);
        if used.len() == schema.len() {
            return Ok(None);
        }
        // Keep at least one column, so the scan still knows how many rows there are
        // (`SELECT count(*) FROM t` needs no column but all the rows).
        let kept: Vec<usize> = if used.is_empty() {
            vec![0]
        } else {
            used.into_iter().collect()
        };
        if kept.len() == schema.len() {
            return Ok(None);
        }
        let fields = kept.iter().map(|&i| schema.fields()[i].clone()).collect();
        let mapping = mapping_for_kept_columns(&kept, schema.len())?;
        let scan = LogicalPlan::scan(table.clone(), Schema::new(fields));
        Ok(Some(
            scan.project(remap_all(exprs, &mapping)?, names.clone()),
        ))
    }
}
