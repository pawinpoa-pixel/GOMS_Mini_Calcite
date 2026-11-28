//! Name resolution: turning a column name into a column position.
//!
//! A *scope* is the schema of the rows an expression is evaluated over, for example the
//! combined columns of all joined tables. Each field carries its table (or table alias) as
//! its qualifier, so both `l_orderkey` and `lineitem.l_orderkey` can be resolved.

use common::Schema;

use crate::error::{Result, SqlError};

/// The position of column `name` (optionally qualified by a table name or alias) in `scope`.
///
/// Names are matched case-insensitively. An unqualified name must match exactly one
/// column; if it matches several (the same column name in two tables), it is ambiguous.
pub fn resolve_column(scope: &Schema, qualifier: Option<&str>, name: &str) -> Result<usize> {
    let matches: Vec<usize> = scope
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            f.name.eq_ignore_ascii_case(name)
                && qualifier.is_none_or(|q| {
                    f.qualifier
                        .as_deref()
                        .is_some_and(|fq| fq.eq_ignore_ascii_case(q))
                })
        })
        .map(|(i, _)| i)
        .collect();

    let display = match qualifier {
        Some(q) => format!("{q}.{name}"),
        None => name.to_string(),
    };
    match matches.as_slice() {
        [index] => Ok(*index),
        [] => Err(SqlError::ColumnNotFound(display)),
        _ => Err(SqlError::AmbiguousColumn {
            name: display,
            candidates: matches
                .iter()
                .map(|&i| {
                    let f = &scope.fields()[i];
                    match &f.qualifier {
                        Some(q) => format!("{q}.{}", f.name),
                        None => f.name.clone(),
                    }
                })
                .collect(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::{DataType, Field};

    /// `nation` joined with itself under the alias `n2`.
    fn scope() -> Schema {
        Schema::new(vec![
            Field::qualified("nation", "n_nationkey", DataType::Int64),
            Field::qualified("nation", "n_name", DataType::Utf8),
            Field::qualified("n2", "n_nationkey", DataType::Int64),
            Field::qualified("n2", "n_name", DataType::Utf8),
            Field::new("total", DataType::Float64),
        ])
    }

    #[test]
    fn qualified_names_pick_the_right_table() {
        assert_eq!(resolve_column(&scope(), Some("nation"), "n_name"), Ok(1));
        assert_eq!(resolve_column(&scope(), Some("n2"), "n_name"), Ok(3));
        assert_eq!(resolve_column(&scope(), Some("N2"), "N_NAME"), Ok(3));
    }

    #[test]
    fn unqualified_names_must_be_unique() {
        assert_eq!(resolve_column(&scope(), None, "total"), Ok(4));
        assert_eq!(
            resolve_column(&scope(), None, "n_name"),
            Err(SqlError::AmbiguousColumn {
                name: "n_name".into(),
                candidates: vec!["nation.n_name".into(), "n2.n_name".into()],
            })
        );
    }

    #[test]
    fn unknown_names_are_reported_as_written() {
        assert_eq!(
            resolve_column(&scope(), None, "nope"),
            Err(SqlError::ColumnNotFound("nope".into()))
        );
        assert_eq!(
            resolve_column(&scope(), Some("orders"), "n_name"),
            Err(SqlError::ColumnNotFound("orders.n_name".into()))
        );
        // A column without a qualifier cannot be found through one.
        assert!(resolve_column(&scope(), Some("nation"), "total").is_err());
    }
}
