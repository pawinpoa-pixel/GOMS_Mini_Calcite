//! Parsing SQL text into `sqlparser`'s syntax tree.

use sqlparser::ast;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::error::{Result, SqlError};

/// What the user asked for: run a query, or show its plan.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedStatement {
    Query(Box<ast::Query>),
    Explain(Box<ast::Query>),
}

/// Parses exactly one `SELECT ...` or `EXPLAIN SELECT ...` statement.
/// A trailing semicolon is allowed.
pub fn parse(sql: &str) -> Result<ParsedStatement> {
    let mut statements =
        Parser::parse_sql(&GenericDialect {}, sql).map_err(|e| SqlError::Parse(e.to_string()))?;
    if statements.len() != 1 {
        return Err(SqlError::Unsupported(format!(
            "expected exactly one statement, found {}",
            statements.len()
        )));
    }
    match statements.remove(0) {
        ast::Statement::Query(query) => Ok(ParsedStatement::Query(query)),
        ast::Statement::Explain {
            statement,
            analyze,
            verbose,
            ..
        } => {
            if analyze || verbose {
                return Err(SqlError::Unsupported(
                    "EXPLAIN ANALYZE / VERBOSE; use plain EXPLAIN".into(),
                ));
            }
            match *statement {
                ast::Statement::Query(query) => Ok(ParsedStatement::Explain(query)),
                other => Err(SqlError::Unsupported(format!(
                    "EXPLAIN of a non-query statement: {other}"
                ))),
            }
        }
        other => Err(SqlError::Unsupported(format!(
            "only SELECT queries can be run, not: {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_select_and_explain() {
        assert!(matches!(parse("SELECT 1;"), Ok(ParsedStatement::Query(_))));
        assert!(matches!(
            parse("explain select 1"),
            Ok(ParsedStatement::Explain(_))
        ));
    }

    #[test]
    fn rejects_everything_else() {
        assert!(matches!(parse("SELEC 1"), Err(SqlError::Parse(_))));
        assert!(matches!(parse(""), Err(SqlError::Unsupported(_))));
        assert!(matches!(
            parse("SELECT 1; SELECT 2"),
            Err(SqlError::Unsupported(_))
        ));
        assert!(matches!(
            parse("INSERT INTO t VALUES (1)"),
            Err(SqlError::Unsupported(_))
        ));
        assert!(matches!(
            parse("EXPLAIN ANALYZE SELECT 1"),
            Err(SqlError::Unsupported(_))
        ));
    }
}
