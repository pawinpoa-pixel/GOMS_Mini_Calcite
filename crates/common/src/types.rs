//! Column data types, fields, schemas and scalar values.
//!
//! The engine supports only five data types. The TPC-H data is exported with just BIGINT,
//! DOUBLE, VARCHAR and DATE (see `scripts/tpch_schema.sql`), and BOOLEAN exists for the result
//! of predicates. TPC-H has no NULLs, so fields carry no nullability flag: every column is
//! treated as nullable, and `ScalarValue::Null` exists for results such as `SUM` of no rows.

use std::fmt;
use std::hash::{Hash, Hasher};

use serde::{Deserialize, Serialize};

/// The type of a column or expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    /// 64-bit signed integer (SQL `BIGINT`).
    Int64,
    /// 64-bit float (SQL `DOUBLE`).
    Float64,
    /// UTF-8 string (SQL `VARCHAR`).
    Utf8,
    /// Date as days since 1970-01-01 (SQL `DATE`), the same encoding as Arrow's `Date32`.
    Date32,
    /// Boolean (SQL `BOOLEAN`); only produced by predicates.
    Boolean,
}

impl DataType {
    /// True for the types that arithmetic works on.
    pub fn is_numeric(self) -> bool {
        matches!(self, DataType::Int64 | DataType::Float64)
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            DataType::Int64 => "BIGINT",
            DataType::Float64 => "DOUBLE",
            DataType::Utf8 => "VARCHAR",
            DataType::Date32 => "DATE",
            DataType::Boolean => "BOOLEAN",
        };
        f.write_str(name)
    }
}

/// One column of a schema.
///
/// `qualifier` is the table the column comes from (for example `lineitem`), when there is
/// one. The SQL validator uses it to resolve `table.column` names; computed columns such as
/// `sum(x) AS revenue` have no qualifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Field {
    pub qualifier: Option<String>,
    pub name: String,
    pub data_type: DataType,
}

impl Field {
    /// A field without a table qualifier.
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Field {
            qualifier: None,
            name: name.into(),
            data_type,
        }
    }

    /// A field that belongs to table `qualifier`.
    pub fn qualified(
        qualifier: impl Into<String>,
        name: impl Into<String>,
        data_type: DataType,
    ) -> Self {
        Field {
            qualifier: Some(qualifier.into()),
            name: name.into(),
            data_type,
        }
    }
}

impl fmt::Display for Field {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(q) = &self.qualifier {
            write!(f, "{q}.")?;
        }
        write!(f, "{}: {}", self.name, self.data_type)
    }
}

/// An ordered list of fields: the columns a plan node produces.
///
/// After validation, columns are referred to by their position in this list
/// (see [`crate::Expr::InputRef`]), never by name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    pub fn new(fields: Vec<Field>) -> Self {
        Schema { fields }
    }

    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// The field at `index`, or `None` if the index is out of range.
    pub fn field(&self, index: usize) -> Option<&Field> {
        self.fields.get(index)
    }

    /// Number of columns.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// The columns of `self` followed by the columns of `other`: the output of a join.
    /// Column `i` of `other` becomes column `self.len() + i` of the result.
    pub fn concat(&self, other: &Schema) -> Schema {
        let mut fields = self.fields.clone();
        fields.extend(other.fields.iter().cloned());
        Schema { fields }
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        for (i, field) in self.fields.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{field}")?;
        }
        f.write_str("]")
    }
}

/// A single typed value: a literal in an expression, or one cell of a result.
///
/// Equality and hashing compare floats by their bit pattern, so `ScalarValue` (and every
/// expression containing one) can be used as a hash map key. The Volcano planner relies on
/// this to detect duplicate expressions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ScalarValue {
    Null,
    Boolean(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
    /// Days since 1970-01-01.
    Date32(i32),
}

impl ScalarValue {
    /// The value's type, or `None` for an untyped `NULL`.
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            ScalarValue::Null => None,
            ScalarValue::Boolean(_) => Some(DataType::Boolean),
            ScalarValue::Int64(_) => Some(DataType::Int64),
            ScalarValue::Float64(_) => Some(DataType::Float64),
            ScalarValue::Utf8(_) => Some(DataType::Utf8),
            ScalarValue::Date32(_) => Some(DataType::Date32),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, ScalarValue::Null)
    }
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        use ScalarValue::*;
        match (self, other) {
            (Null, Null) => true,
            (Boolean(a), Boolean(b)) => a == b,
            (Int64(a), Int64(b)) => a == b,
            // Bitwise comparison: makes NaN equal to itself, so `Eq` and `Hash` stay consistent.
            (Float64(a), Float64(b)) => a.to_bits() == b.to_bits(),
            (Utf8(a), Utf8(b)) => a == b,
            (Date32(a), Date32(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ScalarValue {}

impl Hash for ScalarValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            ScalarValue::Null => {}
            ScalarValue::Boolean(v) => v.hash(state),
            ScalarValue::Int64(v) => v.hash(state),
            ScalarValue::Float64(v) => v.to_bits().hash(state),
            ScalarValue::Utf8(v) => v.hash(state),
            ScalarValue::Date32(v) => v.hash(state),
        }
    }
}

impl fmt::Display for ScalarValue {
    /// Prints the value as a SQL literal, for example `'BUILDING'` or `DATE '1995-03-15'`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScalarValue::Null => f.write_str("NULL"),
            ScalarValue::Boolean(v) => write!(f, "{}", if *v { "TRUE" } else { "FALSE" }),
            ScalarValue::Int64(v) => write!(f, "{v}"),
            // `{:?}` keeps the decimal point (`24.0`), so floats never look like integers.
            ScalarValue::Float64(v) => write!(f, "{v:?}"),
            ScalarValue::Utf8(v) => write!(f, "'{}'", v.replace('\'', "''")),
            ScalarValue::Date32(days) => write!(f, "DATE '{}'", format_date(*days)),
        }
    }
}

impl From<bool> for ScalarValue {
    fn from(v: bool) -> Self {
        ScalarValue::Boolean(v)
    }
}

impl From<i64> for ScalarValue {
    fn from(v: i64) -> Self {
        ScalarValue::Int64(v)
    }
}

impl From<f64> for ScalarValue {
    fn from(v: f64) -> Self {
        ScalarValue::Float64(v)
    }
}

impl From<&str> for ScalarValue {
    fn from(v: &str) -> Self {
        ScalarValue::Utf8(v.to_string())
    }
}

impl From<String> for ScalarValue {
    fn from(v: String) -> Self {
        ScalarValue::Utf8(v)
    }
}

// ---------------------------------------------------------------------------------------------
// Dates
//
// Dates are stored as days since 1970-01-01. The two conversions below are Howard Hinnant's
// well-known `days_from_civil` / `civil_from_days` algorithms for the proleptic Gregorian
// calendar; they avoid adding a date library dependency.
// ---------------------------------------------------------------------------------------------

/// Days since 1970-01-01 for the calendar date `year-month-day`.
/// Does not validate its input; see [`parse_date`] for that.
pub fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let (year, month, day) = (i64::from(year), i64::from(month), i64::from(day));
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let year_of_era = y - era * 400; // [0, 399]
    let month_from_march = if month > 2 { month - 3 } else { month + 9 }; // [0, 11]
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1; // [0, 365]
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    (era * 146_097 + day_of_era - 719_468) as i32
}

/// The calendar date `(year, month, day)` for a number of days since 1970-01-01.
pub fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = i64::from(days) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097; // [0, 146096]
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153; // month counted from March, [0, 11]
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year as i32, month as u32, day as u32)
}

/// Parses a `YYYY-MM-DD` date into days since 1970-01-01.
/// Returns `None` for malformed text or impossible dates such as `2023-02-29`.
pub fn parse_date(text: &str) -> Option<i32> {
    let mut parts = text.split('-');
    let year: i32 = parts.next()?.parse().ok()?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    // An impossible day (Feb 30) rolls over into the next month; the round trip catches it.
    (civil_from_days(days) == (year, month, day)).then_some(days)
}

/// Formats days since 1970-01-01 as `YYYY-MM-DD`.
pub fn format_date(days: i32) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn schema_concat_appends_right_after_left() {
        let left = Schema::new(vec![
            Field::qualified("a", "x", DataType::Int64),
            Field::qualified("a", "y", DataType::Utf8),
        ]);
        let right = Schema::new(vec![Field::qualified("b", "z", DataType::Date32)]);
        let joined = left.concat(&right);
        assert_eq!(joined.len(), 3);
        assert_eq!(joined.field(2).unwrap().name, "z");
        assert_eq!(joined.field(3), None);
        assert_eq!(joined.to_string(), "[a.x: BIGINT, a.y: VARCHAR, b.z: DATE]");
    }

    #[test]
    fn scalar_types() {
        assert_eq!(ScalarValue::Null.data_type(), None);
        assert_eq!(ScalarValue::from(1i64).data_type(), Some(DataType::Int64));
        assert_eq!(ScalarValue::from(1.5).data_type(), Some(DataType::Float64));
        assert_eq!(ScalarValue::from("a").data_type(), Some(DataType::Utf8));
        assert_eq!(ScalarValue::from(true).data_type(), Some(DataType::Boolean));
        assert_eq!(ScalarValue::Date32(0).data_type(), Some(DataType::Date32));
    }

    #[test]
    fn floats_compare_and_hash_by_bits() {
        assert_eq!(ScalarValue::from(f64::NAN), ScalarValue::from(f64::NAN));
        assert_ne!(ScalarValue::from(0.0), ScalarValue::from(-0.0));
        // Different types are never equal, even with the "same" number.
        assert_ne!(ScalarValue::from(1.0), ScalarValue::from(1i64));

        let set: HashSet<ScalarValue> = [
            ScalarValue::from(0.05),
            ScalarValue::from(0.05),
            ScalarValue::from(0.07),
        ]
        .into_iter()
        .collect();
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn scalars_display_as_sql_literals() {
        assert_eq!(ScalarValue::Null.to_string(), "NULL");
        assert_eq!(ScalarValue::from(24i64).to_string(), "24");
        assert_eq!(ScalarValue::from(24.0).to_string(), "24.0");
        assert_eq!(ScalarValue::from(0.05).to_string(), "0.05");
        assert_eq!(ScalarValue::from("it's").to_string(), "'it''s'");
        assert_eq!(ScalarValue::from(false).to_string(), "FALSE");
        let date = parse_date("1995-03-15").unwrap();
        assert_eq!(ScalarValue::Date32(date).to_string(), "DATE '1995-03-15'");
    }

    #[test]
    fn known_dates() {
        assert_eq!(parse_date("1970-01-01"), Some(0));
        assert_eq!(parse_date("1969-12-31"), Some(-1));
        assert_eq!(parse_date("2000-01-01"), Some(10_957));
        assert_eq!(parse_date("2000-03-01"), Some(11_017)); // 2000 is a leap year
        assert_eq!(format_date(0), "1970-01-01");
        assert_eq!(format_date(10_957), "2000-01-01");
    }

    #[test]
    fn invalid_dates_are_rejected() {
        for bad in [
            "",
            "1995",
            "1995-03",
            "1995-13-01",
            "1995-00-10",
            "1995-03-32",
            "1995-03-00",
            "2023-02-29", // not a leap year
            "1900-02-29", // divisible by 100, not by 400
            "1995-03-15-01",
            "1995-xx-15",
        ] {
            assert_eq!(parse_date(bad), None, "{bad:?} should be rejected");
        }
        assert!(parse_date("2024-02-29").is_some());
        assert!(parse_date("2000-02-29").is_some());
    }

    #[test]
    fn dates_round_trip_over_tpch_range() {
        // TPC-H dates fall between 1992 and 1998; check a wider range, day by day.
        let start = parse_date("1960-01-01").unwrap();
        let end = parse_date("2040-12-31").unwrap();
        for days in start..=end {
            let text = format_date(days);
            assert_eq!(parse_date(&text), Some(days), "{text}");
        }
        // Consecutive days produce strictly increasing text (ISO dates sort as text).
        assert!(format_date(start) < format_date(start + 1));
    }
}
