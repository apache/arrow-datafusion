// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::Write as _;
use std::{collections::HashMap, sync::Arc};

use super::{
    Unparser, utils::character_length_to_sql, utils::date_part_to_sql,
    utils::sqlite_date_trunc_to_sql, utils::sqlite_from_unixtime_to_sql,
};
use arrow::array::timezone::Tz;
use arrow::datatypes::TimeUnit;
use chrono::DateTime;
use datafusion_common::{Result, internal_err, not_impl_err};
use datafusion_expr::Expr;
use datafusion_expr::TableReadIdentity;
use regex::Regex;
use sqlparser::tokenizer::Span;
use sqlparser::{
    ast::{
        self, BinaryOperator, Function, Ident, ObjectName, TimezoneInfo, WindowFrameBound,
    },
    keywords::ALL_KEYWORDS,
};

pub type ScalarFnToSqlHandler =
    Box<dyn Fn(&Unparser, &[Expr]) -> Result<Option<ast::Expr>> + Send + Sync>;

/// `Dialect` to use for Unparsing
///
/// The default dialect tries to avoid quoting identifiers unless necessary (e.g. `a` instead of `"a"`)
/// but this behavior can be overridden as needed
///
/// **Note**: This trait will eventually be replaced by the Dialect in the SQLparser package
///
/// See <https://github.com/sqlparser-rs/sqlparser-rs/pull/1170>
/// See also the discussion in <https://github.com/apache/datafusion/pull/10625>
pub trait Dialect: Send + Sync {
    /// Return the character used to quote identifiers.
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char>;

    /// Whether array literals should be rendered with the `ARRAY[...]` keyword.
    fn use_array_keyword_for_array_literals(&self) -> bool {
        false
    }

    /// Does the dialect support specifying `NULLS FIRST/LAST` in `ORDER BY` clauses?
    fn supports_nulls_first_in_sort(&self) -> bool {
        true
    }

    /// Does the dialect use TIMESTAMP to represent Date64 rather than DATETIME?
    /// E.g. Trino, Athena and Dremio does not have DATETIME data type
    fn use_timestamp_for_date64(&self) -> bool {
        false
    }

    fn interval_style(&self) -> IntervalStyle {
        IntervalStyle::PostgresVerbose
    }

    /// Render a non-finite float literal (`inf`, `-inf` or `NaN`).
    ///
    /// Return `Ok(None)` to use the default, a cast of the string `'Infinity'`, `'-Infinity'`
    /// or `'NaN'` to the float type. Override this for a dialect whose cast does not parse
    /// those strings, so that the unparsed SQL keeps the value or fails to unparse.
    fn non_finite_float_to_sql(&self, _value: f64) -> Result<Option<ast::Expr>> {
        Ok(None)
    }

    /// Does the dialect use DOUBLE PRECISION to represent Float64 rather than DOUBLE?
    /// E.g. Postgres uses DOUBLE PRECISION instead of DOUBLE
    fn float64_ast_dtype(&self) -> ast::DataType {
        ast::DataType::Double(ast::ExactNumberInfo::None)
    }

    /// The SQL type to use for Arrow Utf8 unparsing
    /// Most dialects use VARCHAR, but some, like MySQL, require CHAR
    fn utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Varchar(None)
    }

    /// The SQL type to use for Arrow LargeUtf8 unparsing
    /// Most dialects use TEXT, but some, like MySQL, require CHAR
    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Text
    }

    /// The date field extract style to use: `DateFieldExtractStyle`
    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        DateFieldExtractStyle::DatePart
    }

    /// The style to use when unparsing DISTINCT FROM style expressions
    fn distinct_from_style(&self) -> DistinctFromStyle {
        DistinctFromStyle::FullText
    }

    /// The syntax for Arrow list types in casts. The default is `Unsupported`,
    /// so the unparser returns an error unless the dialect opts in.
    fn array_type_style(&self) -> ArrayTypeStyle {
        ArrayTypeStyle::Unsupported
    }

    /// Whether the dialect allows an array whose elements are arrays.
    /// BigQuery, for example, does not.
    fn supports_nested_arrays(&self) -> bool {
        true
    }

    /// The character length extraction style to use: `CharacterLengthStyle`
    fn character_length_style(&self) -> CharacterLengthStyle {
        CharacterLengthStyle::CharacterLength
    }

    /// The syntax to use when unparsing the [`TimeTravel`] read identity of a
    /// table scan, such as `VERSION AS OF 3`
    ///
    /// [`TimeTravel`]: datafusion_expr::TimeTravel
    fn table_version_style(&self) -> TableVersionStyle {
        TableVersionStyle::At
    }

    /// Unparses the [`TableReadIdentity`] of a table scan to a time travel
    /// clause. Returns `None` to use the default: [`TimeTravel`] identities
    /// are unparsed with [`Self::table_version_style`], and unparsing fails
    /// for other identities.
    ///
    /// [`TimeTravel`]: datafusion_expr::TimeTravel
    fn read_identity_to_sql(
        &self,
        _unparser: &Unparser,
        _identity: &dyn TableReadIdentity,
    ) -> Result<Option<ast::TableVersion>> {
        Ok(None)
    }

    /// The SQL type to use for Arrow Int64 unparsing
    /// Most dialects use BigInt, but some, like MySQL, require SIGNED
    fn int64_cast_dtype(&self) -> ast::DataType {
        ast::DataType::BigInt(None)
    }

    /// The SQL type to use for Arrow Int8 unparsing
    /// Most dialects use TinyInt, but PostgreSQL prefers SmallInt
    fn int8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::TinyInt(None)
    }

    /// The SQL type to use for Arrow Int32 unparsing
    /// Most dialects use Integer, but some, like MySQL, require SIGNED
    fn int32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Integer(None)
    }

    /// The SQL type to use for Arrow Int16 unparsing
    /// Most dialects use SmallInt, but some, like MySQL, require SIGNED
    fn int16_cast_dtype(&self) -> ast::DataType {
        ast::DataType::SmallInt(None)
    }

    /// The SQL type to use for Arrow UInt8 unparsing
    /// Most dialects use TinyIntUnsigned, but some, like MySQL, require UNSIGNED
    fn uint8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::TinyIntUnsigned(None)
    }

    /// The SQL type to use for Arrow UInt16 unparsing
    /// Most dialects use SmallIntUnsigned, but some, like MySQL, require UNSIGNED
    fn uint16_cast_dtype(&self) -> ast::DataType {
        ast::DataType::SmallIntUnsigned(None)
    }

    /// The SQL type to use for Arrow UInt32 unparsing
    /// Most dialects use IntegerUnsigned, but some, like MySQL, require UNSIGNED
    fn uint32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::IntegerUnsigned(None)
    }

    /// The SQL type to use for Arrow UInt64 unparsing
    /// Most dialects use BigIntUnsigned, but some, like MySQL, require UNSIGNED
    fn uint64_cast_dtype(&self) -> ast::DataType {
        ast::DataType::BigIntUnsigned(None)
    }

    /// The SQL type to use for Timestamp unparsing
    /// Most dialects use Timestamp, but some, like MySQL, require Datetime
    /// Some dialects like Dremio does not support WithTimeZone and requires always Timestamp
    fn timestamp_cast_dtype(
        &self,
        _time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        let tz_info = match tz {
            Some(_) => TimezoneInfo::WithTimeZone,
            None => TimezoneInfo::None,
        };

        ast::DataType::Timestamp(None, tz_info)
    }

    /// The SQL type to use for Arrow Date32 unparsing
    /// Most dialects use Date, but some, like SQLite require TEXT
    fn date32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Date
    }

    /// Does the dialect support specifying column aliases as part of alias table definition?
    /// (SELECT col1, col2 from my_table) AS my_table_alias(col1_alias, col2_alias)
    fn supports_column_alias_in_table_alias(&self) -> bool {
        true
    }

    /// Whether the dialect requires a table alias for any subquery in the FROM clause
    /// This affects behavior when deriving logical plans for Sort, Limit, etc.
    fn requires_derived_table_alias(&self) -> bool {
        false
    }

    /// The division operator for the dialect
    /// Most dialect uses ` BinaryOperator::Divide` (/)
    /// But DuckDB dialect uses `BinaryOperator::DuckIntegerDivide` (//)
    fn division_operator(&self) -> BinaryOperator {
        BinaryOperator::Divide
    }

    /// Allows the dialect to override scalar function unparsing if the dialect has specific rules.
    /// Returns None if the default unparsing should be used, or Some(ast::Expr) if there is
    /// a custom implementation for the function.
    fn scalar_function_to_sql_overrides(
        &self,
        _unparser: &Unparser,
        _func_name: &str,
        _args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        Ok(None)
    }

    /// Allows the dialect to override higher order function unparsing if the dialect has specific rules.
    /// Returns None if the default unparsing should be used, or Some(ast::Expr) if there is
    /// a custom implementation for the function.
    fn higher_order_function_to_sql_overrides(
        &self,
        _unparser: &Unparser,
        _func_name: &str,
        _args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        Ok(None)
    }

    /// Allows the dialect to choose to omit window frame in unparsing
    /// based on function name and window frame bound
    /// Returns false if specific function name / window frame bound indicates no window frame is needed in unparsing
    fn window_func_support_window_frame(
        &self,
        _func_name: &str,
        _start_bound: &WindowFrameBound,
        _end_bound: &WindowFrameBound,
    ) -> bool {
        true
    }

    /// Extends the dialect's default rules for unparsing scalar functions.
    /// This is useful for supporting application-specific UDFs or custom engine extensions.
    fn with_custom_scalar_overrides(
        self,
        _handlers: Vec<(&str, ScalarFnToSqlHandler)>,
    ) -> Self
    where
        Self: Sized,
    {
        unimplemented!("Custom scalar overrides are not supported by this dialect yet");
    }

    /// Allow to unparse a qualified column with a full qualified name
    /// (e.g. catalog_name.schema_name.table_name.column_name)
    /// Otherwise, the column will be unparsed with only the table name and column name
    /// (e.g. table_name.column_name)
    fn full_qualified_col(&self) -> bool {
        false
    }

    /// Allow to unparse the unnest plan as [ast::TableFactor::UNNEST].
    ///
    /// Some dialects like BigQuery require UNNEST to be used in the FROM clause but
    /// the LogicalPlan planner always puts UNNEST in the SELECT clause. This flag allows
    /// to unparse the UNNEST plan as [ast::TableFactor::UNNEST] instead of a subquery.
    fn unnest_as_table_factor(&self) -> bool {
        false
    }

    /// Unparse the unnest plan as `LATERAL FLATTEN(INPUT => expr, ...)`.
    ///
    /// Snowflake uses FLATTEN as a table function instead of the SQL-standard UNNEST.
    /// When this returns `true`, the unparser emits
    /// `LATERAL FLATTEN(INPUT => <col>, OUTER => <bool>)` in the FROM clause.
    fn unnest_as_lateral_flatten(&self) -> bool {
        false
    }

    /// Allows the dialect to override column alias unparsing if the dialect has specific rules.
    /// Returns None if the default unparsing should be used, or Some(String) if there is
    /// a custom implementation for the alias.
    fn col_alias_overrides(&self, _alias: &str) -> Result<Option<String>> {
        Ok(None)
    }

    /// Allows the dialect to support the QUALIFY clause
    ///
    /// Some dialects, like Postgres, do not support the QUALIFY clause
    fn supports_qualify(&self) -> bool {
        true
    }

    /// Allows the dialect to override logic of formatting datetime with tz into string.
    fn timestamp_with_tz_to_string(&self, dt: DateTime<Tz>, _unit: TimeUnit) -> String {
        dt.to_rfc3339()
    }

    /// Whether the dialect supports an empty select list such as `SELECT FROM table`.
    ///
    /// An empty select list returns rows without any column data, which is useful for:
    /// - Counting rows: `SELECT FROM users WHERE active = true` (combined with `COUNT(*)`)
    /// - Testing row existence without retrieving column data
    /// - Performance optimization when only row counts or existence checks are needed
    ///
    /// # Default
    ///
    /// Returns `false` for maximum compatibility across SQL dialects. When `false`,
    /// the unparser falls back to `SELECT 1 FROM table`.
    ///
    /// # Implementation Note
    ///
    /// Specific dialects should override this method to return `true` if they support
    /// the empty select list syntax (e.g., PostgreSQL).
    ///
    /// # Example SQL Output
    ///
    /// ```sql
    /// -- When supported:
    /// SELECT FROM users WHERE active = true;
    ///
    /// -- Fallback when unsupported:
    /// SELECT 1 FROM users WHERE active = true;
    /// ```
    fn supports_empty_select_list(&self) -> bool {
        false
    }

    /// Override the default string literal unparsing.
    ///
    /// Returns `Some(ast::Expr)` to replace the default single-quoted string,
    /// or `None` to use the default behavior.
    ///
    /// For example, MSSQL requires non-ASCII strings to use national string
    /// literal syntax (`N'datafusion資料融合'`).
    fn string_literal_to_sql(&self, _s: &str) -> Option<ast::Expr> {
        None
    }
}

/// `IntervalStyle` to use for unparsing
///
/// <https://www.postgresql.org/docs/current/datatype-datetime.html#DATATYPE-INTERVAL-INPUT>
/// different DBMS follows different standards, popular ones are:
/// postgres_verbose: '2 years 15 months 100 weeks 99 hours 123456789 milliseconds' which is
/// compatible with arrow display format, as well as duckdb
/// sql standard format is '1-2' for year-month, or '1 10:10:10.123456' for day-time
/// <https://www.contrib.andrew.cmu.edu/~shadow/sql/sql1992.txt>
#[derive(Clone, Copy)]
pub enum IntervalStyle {
    PostgresVerbose,
    SQLStandard,
    MySQL,
}

/// Datetime subfield extraction style for unparsing
///
/// `<https://www.postgresql.org/docs/current/functions-datetime.html#FUNCTIONS-DATETIME-EXTRACT>`
/// Different DBMSs follow different standards; popular ones are:
/// date_part('YEAR', date '2001-02-16')
/// EXTRACT(YEAR from date '2001-02-16')
/// Some DBMSs, like Postgres, support both, whereas others like MySQL require EXTRACT.
#[derive(Clone, Copy, PartialEq)]
pub enum DateFieldExtractStyle {
    DatePart,
    Extract,
    Strftime,
}

/// `CharacterLengthStyle` to use for unparsing
///
/// Different DBMSs uses different names for function calculating the number of characters in the string
/// `Length` style uses length(x)
/// `SQLStandard` style uses character_length(x)
#[derive(Clone, Copy, PartialEq)]
pub enum CharacterLengthStyle {
    Length,
    CharacterLength,
}

/// Syntax to use for unparsing the time travel clause of a table scan, such as
/// `VERSION AS OF 3`
#[derive(Clone, Copy, PartialEq)]
pub enum TableVersionStyle {
    /// `AT (VERSION => v)` and `AT (TIMESTAMP => t)`, as used by DuckDB
    At,
    /// `VERSION AS OF v` and `TIMESTAMP AS OF t`, as used by Databricks
    AsOf,
    /// `FOR SYSTEM_TIME AS OF t`, as used by BigQuery and SQL Server. Only
    /// timestamps are supported.
    ForSystemTime,
}

/// `DistinctFromStyle` to use for unparsing `IsDistinctFrom` and `IsNotDistinctFrom` operators
#[derive(Clone, Copy, PartialEq)]
pub enum DistinctFromStyle {
    /// DBMS supports `IS (NOT) DISTINCT FROM`
    FullText,
    /// DBMS supports equivalent operations via `<=>` and `NOT <=>`
    Spaceship,
}

/// `ArrayTypeStyle` to use for unparsing Arrow list types
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum ArrayTypeStyle {
    /// `INT[]`, and `INT[3]` for a fixed-size list, as in PostgreSQL and DuckDB
    SquareBracket,
    /// `ARRAY<INT>`, as in BigQuery. A fixed-size list is not supported.
    AngleBracket,
    /// The dialect has no array type, as in MySQL and SQLite
    Unsupported,
}

pub struct DefaultDialect {}

impl Dialect for DefaultDialect {
    fn array_type_style(&self) -> ArrayTypeStyle {
        ArrayTypeStyle::SquareBracket
    }

    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        let identifier_regex = Regex::new(r"^[a-zA-Z_][a-zA-Z0-9_]*$").unwrap();
        let id_upper = identifier.to_uppercase();
        // Special case ignore "ID", see https://github.com/sqlparser-rs/sqlparser-rs/issues/1382
        // ID is a keyword in ClickHouse, but we don't want to quote it when unparsing SQL here
        // Also quote identifiers with uppercase letters since unquoted identifiers are
        // normalized to lowercase by the SQL parser, which would break case-sensitive schemas
        let needs_quote = (id_upper != "ID" && ALL_KEYWORDS.contains(&id_upper.as_str()))
            || !identifier_regex.is_match(identifier)
            || identifier.chars().any(|c| c.is_ascii_uppercase());
        if needs_quote { Some('"') } else { None }
    }
}

pub struct PostgreSqlDialect {}

impl Dialect for PostgreSqlDialect {
    fn array_type_style(&self) -> ArrayTypeStyle {
        ArrayTypeStyle::SquareBracket
    }

    fn use_array_keyword_for_array_literals(&self) -> bool {
        true
    }

    fn supports_qualify(&self) -> bool {
        false
    }

    fn requires_derived_table_alias(&self) -> bool {
        true
    }

    fn supports_empty_select_list(&self) -> bool {
        true
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('"')
    }

    fn interval_style(&self) -> IntervalStyle {
        IntervalStyle::PostgresVerbose
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        ast::DataType::DoublePrecision
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::SmallInt(None)
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        DistinctFromStyle::FullText
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        if func_name == "array_has" {
            return self.array_has_to_sql_any(unparser, args);
        }

        if func_name == "round" {
            return Ok(Some(
                self.round_to_sql_enforce_numeric(unparser, func_name, args)?,
            ));
        }

        Ok(None)
    }
}

impl PostgreSqlDialect {
    fn array_has_to_sql_any(
        &self,
        unparser: &Unparser,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        let [haystack, needle] = args else {
            return internal_err!("array_has expected 2 arguments, got {}", args.len());
        };

        Ok(Some(ast::Expr::AnyOp {
            // Recurse through the annotated entry point so the stack-growth
            // protection engages on nested arguments; see issue #23056.
            left: Box::new(unparser.expr_to_sql_with_nesting(needle)?),
            compare_op: BinaryOperator::Eq,
            right: Box::new(unparser.expr_to_sql_with_nesting(haystack)?),
            is_some: false,
        }))
    }

    fn round_to_sql_enforce_numeric(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<ast::Expr> {
        let mut args = unparser.function_args_to_sql(args)?;

        // Enforce the first argument to be Numeric
        if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))) =
            args.first_mut()
        {
            if let ast::Expr::Cast { data_type, .. } = expr {
                // Don't create an additional cast wrapper if we can update the existing one
                *data_type = ast::DataType::Numeric(ast::ExactNumberInfo::None);
            } else {
                // Wrap the expression in a new cast
                *expr = ast::Expr::Cast {
                    kind: ast::CastKind::Cast,
                    expr: Box::new(expr.clone()),
                    data_type: ast::DataType::Numeric(ast::ExactNumberInfo::None),
                    format: None,
                };
            }
        }

        Ok(ast::Expr::Function(Function {
            name: ObjectName::from(vec![Ident {
                value: func_name.to_string(),
                quote_style: None,
                span: Span::empty(),
            }]),
            args: ast::FunctionArguments::List(ast::FunctionArgumentList {
                duplicate_treatment: None,
                args,
                clauses: vec![],
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: vec![],
            parameters: ast::FunctionArguments::None,
            uses_odbc_syntax: false,
        }))
    }
}

#[derive(Default)]
pub struct DuckDBDialect {
    custom_scalar_fn_overrides: HashMap<String, ScalarFnToSqlHandler>,
}

impl DuckDBDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {
            custom_scalar_fn_overrides: HashMap::new(),
        }
    }
}

impl Dialect for DuckDBDialect {
    fn array_type_style(&self) -> ArrayTypeStyle {
        ArrayTypeStyle::SquareBracket
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('"')
    }

    fn character_length_style(&self) -> CharacterLengthStyle {
        CharacterLengthStyle::Length
    }

    fn division_operator(&self) -> BinaryOperator {
        BinaryOperator::DuckIntegerDivide
    }

    fn with_custom_scalar_overrides(
        mut self,
        handlers: Vec<(&str, ScalarFnToSqlHandler)>,
    ) -> Self {
        for (func_name, handler) in handlers {
            self.custom_scalar_fn_overrides
                .insert(func_name.to_string(), handler);
        }
        self
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        if let Some(handler) = self.custom_scalar_fn_overrides.get(func_name) {
            return handler(unparser, args);
        }

        if func_name == "character_length" {
            return character_length_to_sql(
                unparser,
                self.character_length_style(),
                args,
            );
        }

        Ok(None)
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        DistinctFromStyle::FullText
    }
}

pub struct MySqlDialect {}

impl Dialect for MySqlDialect {
    fn supports_qualify(&self) -> bool {
        false
    }

    /// MySQL `FLOAT` and `DOUBLE` cannot hold infinity or NaN, so a non-finite float literal
    /// does not unparse.
    fn non_finite_float_to_sql(&self, value: f64) -> Result<Option<ast::Expr>> {
        not_impl_err!("MySQL has no literal for the float {value}")
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('`')
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        false
    }

    fn interval_style(&self) -> IntervalStyle {
        IntervalStyle::MySQL
    }

    fn utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Char(None)
    }

    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Char(None)
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        DateFieldExtractStyle::Extract
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        DistinctFromStyle::Spaceship
    }

    fn int64_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("SIGNED")]), vec![])
    }

    fn int32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("SIGNED")]), vec![])
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("SIGNED")]), vec![])
    }

    fn int16_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("SIGNED")]), vec![])
    }

    fn uint8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("UNSIGNED")]), vec![])
    }

    fn uint16_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("UNSIGNED")]), vec![])
    }

    fn uint32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("UNSIGNED")]), vec![])
    }

    fn uint64_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Custom(ObjectName::from(vec![Ident::new("UNSIGNED")]), vec![])
    }

    fn timestamp_cast_dtype(
        &self,
        time_unit: &TimeUnit,
        _tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        let precision = match time_unit {
            TimeUnit::Second => None,
            TimeUnit::Millisecond => Some(3),
            TimeUnit::Microsecond | TimeUnit::Nanosecond => Some(6),
        };
        ast::DataType::Datetime(precision)
    }

    fn requires_derived_table_alias(&self) -> bool {
        true
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        if func_name == "date_part" {
            return date_part_to_sql(unparser, self.date_field_extract_style(), args);
        }

        // https://dev.mysql.com/doc/refman/9.7/en/mathematical-functions.html#function_rand
        if func_name == "random" {
            return Ok(Some(unparser.scalar_function_to_sql("rand", args)?));
        }

        Ok(None)
    }
}

pub struct SqliteDialect {}

impl Dialect for SqliteDialect {
    fn supports_qualify(&self) -> bool {
        false
    }

    /// SQLite casts a string that is not a number to `0.0`, so `CAST('Infinity' AS REAL)` is
    /// `0.0`. A literal that overflows a double is infinity in SQLite. SQLite has no literal
    /// for NaN, so a NaN literal does not unparse.
    fn non_finite_float_to_sql(&self, value: f64) -> Result<Option<ast::Expr>> {
        if value.is_nan() {
            return not_impl_err!("SQLite has no literal for a NaN float");
        }
        let overflow = if value.is_sign_positive() {
            "9e999"
        } else {
            "-9e999"
        };
        Ok(Some(ast::Expr::value(ast::Value::Number(
            overflow.to_string(),
            false,
        ))))
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('`')
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        DateFieldExtractStyle::Strftime
    }

    fn date32_cast_dtype(&self) -> ast::DataType {
        ast::DataType::Text
    }

    fn character_length_style(&self) -> CharacterLengthStyle {
        CharacterLengthStyle::Length
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        DistinctFromStyle::FullText
    }

    fn supports_column_alias_in_table_alias(&self) -> bool {
        false
    }

    fn timestamp_cast_dtype(
        &self,
        _time_unit: &TimeUnit,
        _tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        ast::DataType::Text
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        match func_name {
            "date_part" => {
                date_part_to_sql(unparser, self.date_field_extract_style(), args)
            }
            "character_length" => {
                character_length_to_sql(unparser, self.character_length_style(), args)
            }
            "from_unixtime" => sqlite_from_unixtime_to_sql(unparser, args),
            "date_trunc" => sqlite_date_trunc_to_sql(unparser, args),
            _ => Ok(None),
        }
    }
}

#[derive(Default)]
pub struct BigQueryDialect {}

impl Dialect for BigQueryDialect {
    fn supports_nested_arrays(&self) -> bool {
        false
    }

    fn array_type_style(&self) -> ArrayTypeStyle {
        ArrayTypeStyle::AngleBracket
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('`')
    }

    fn table_version_style(&self) -> TableVersionStyle {
        TableVersionStyle::ForSystemTime
    }

    fn col_alias_overrides(&self, alias: &str) -> Result<Option<String>> {
        // Check if alias contains any special characters not supported by BigQuery col names
        // https://cloud.google.com/bigquery/docs/schemas#flexible-column-names
        let special_chars: [char; 20] = [
            '!', '"', '$', '(', ')', '*', ',', '.', '/', ';', '?', '@', '[', '\\', ']',
            '^', '`', '{', '}', '~',
        ];

        if alias.chars().any(|c| special_chars.contains(&c)) {
            let mut encoded_name = String::new();
            for c in alias.chars() {
                if special_chars.contains(&c) {
                    write!(encoded_name, "_{}", c as u32).ok();
                } else {
                    encoded_name.push(c);
                }
            }
            Ok(Some(encoded_name))
        } else {
            Ok(Some(alias.to_string()))
        }
    }

    fn unnest_as_table_factor(&self) -> bool {
        true
    }

    fn supports_column_alias_in_table_alias(&self) -> bool {
        false
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        ast::DataType::Float64
    }

    fn utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::String(None)
    }

    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::String(None)
    }

    fn timestamp_cast_dtype(
        &self,
        _time_unit: &TimeUnit,
        _tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        ast::DataType::Timestamp(None, TimezoneInfo::None)
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        DateFieldExtractStyle::Extract
    }

    fn interval_style(&self) -> IntervalStyle {
        IntervalStyle::SQLStandard
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        if func_name == "date_part" {
            return date_part_to_sql(unparser, self.date_field_extract_style(), args);
        }

        // https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/mathematical_functions#rand
        if func_name == "random" {
            return Ok(Some(unparser.scalar_function_to_sql("rand", args)?));
        }

        Ok(None)
    }
}

impl BigQueryDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

/// Dialect for Snowflake SQL.
///
/// Key differences from the default dialect:
/// - Uses double-quote identifier quoting
/// - Supports `NULLS FIRST`/`NULLS LAST` in `ORDER BY`
/// - Does not support empty select lists (`SELECT FROM t`)
/// - Does not support column aliases in table alias definitions
///   (Snowflake accepts the syntax but silently ignores the renames in join contexts)
/// - Unparses `UNNEST` plans as `LATERAL FLATTEN(INPUT => expr, ...)`
pub struct SnowflakeDialect {}

#[expect(clippy::new_without_default)]
impl SnowflakeDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

impl Dialect for SnowflakeDialect {
    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('"')
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        true
    }

    fn supports_empty_select_list(&self) -> bool {
        false
    }

    fn supports_column_alias_in_table_alias(&self) -> bool {
        false
    }

    fn timestamp_cast_dtype(
        &self,
        _time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        if tz.is_some() {
            ast::DataType::Timestamp(None, TimezoneInfo::WithTimeZone)
        } else {
            ast::DataType::Timestamp(None, TimezoneInfo::None)
        }
    }

    fn unnest_as_lateral_flatten(&self) -> bool {
        true
    }
}

pub struct CustomDialect {
    identifier_quote_style: Option<char>,
    supports_nulls_first_in_sort: bool,
    use_timestamp_for_date64: bool,
    interval_style: IntervalStyle,
    float64_ast_dtype: ast::DataType,
    utf8_cast_dtype: ast::DataType,
    large_utf8_cast_dtype: ast::DataType,
    date_field_extract_style: DateFieldExtractStyle,
    character_length_style: CharacterLengthStyle,
    table_version_style: TableVersionStyle,
    int8_cast_dtype: ast::DataType,
    int64_cast_dtype: ast::DataType,
    int32_cast_dtype: ast::DataType,
    int16_cast_dtype: ast::DataType,
    uint8_cast_dtype: ast::DataType,
    uint16_cast_dtype: ast::DataType,
    uint32_cast_dtype: ast::DataType,
    uint64_cast_dtype: ast::DataType,
    timestamp_cast_dtype: ast::DataType,
    timestamp_tz_cast_dtype: ast::DataType,
    date32_cast_dtype: ast::DataType,
    supports_column_alias_in_table_alias: bool,
    requires_derived_table_alias: bool,
    division_operator: BinaryOperator,
    window_func_support_window_frame: bool,
    full_qualified_col: bool,
    unnest_as_table_factor: bool,
    unnest_as_lateral_flatten: bool,
    array_type_style: ArrayTypeStyle,
    supports_nested_arrays: bool,
}

impl Default for CustomDialect {
    fn default() -> Self {
        Self {
            identifier_quote_style: None,
            supports_nulls_first_in_sort: true,
            use_timestamp_for_date64: false,
            interval_style: IntervalStyle::SQLStandard,
            float64_ast_dtype: ast::DataType::Double(ast::ExactNumberInfo::None),
            utf8_cast_dtype: ast::DataType::Varchar(None),
            large_utf8_cast_dtype: ast::DataType::Text,
            date_field_extract_style: DateFieldExtractStyle::DatePart,
            character_length_style: CharacterLengthStyle::CharacterLength,
            table_version_style: TableVersionStyle::At,
            int8_cast_dtype: ast::DataType::TinyInt(None),
            int64_cast_dtype: ast::DataType::BigInt(None),
            int32_cast_dtype: ast::DataType::Integer(None),
            int16_cast_dtype: ast::DataType::SmallInt(None),
            uint8_cast_dtype: ast::DataType::TinyIntUnsigned(None),
            uint16_cast_dtype: ast::DataType::SmallIntUnsigned(None),
            uint32_cast_dtype: ast::DataType::IntegerUnsigned(None),
            uint64_cast_dtype: ast::DataType::BigIntUnsigned(None),
            timestamp_cast_dtype: ast::DataType::Timestamp(None, TimezoneInfo::None),
            timestamp_tz_cast_dtype: ast::DataType::Timestamp(
                None,
                TimezoneInfo::WithTimeZone,
            ),
            date32_cast_dtype: ast::DataType::Date,
            supports_column_alias_in_table_alias: true,
            requires_derived_table_alias: false,
            division_operator: BinaryOperator::Divide,
            window_func_support_window_frame: true,
            full_qualified_col: false,
            unnest_as_table_factor: false,
            unnest_as_lateral_flatten: false,
            array_type_style: ArrayTypeStyle::Unsupported,
            supports_nested_arrays: true,
        }
    }
}

impl Dialect for CustomDialect {
    fn supports_nested_arrays(&self) -> bool {
        self.supports_nested_arrays
    }

    fn array_type_style(&self) -> ArrayTypeStyle {
        self.array_type_style
    }

    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        self.identifier_quote_style
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        self.supports_nulls_first_in_sort
    }

    fn use_timestamp_for_date64(&self) -> bool {
        self.use_timestamp_for_date64
    }

    fn interval_style(&self) -> IntervalStyle {
        self.interval_style
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        self.float64_ast_dtype.clone()
    }

    fn utf8_cast_dtype(&self) -> ast::DataType {
        self.utf8_cast_dtype.clone()
    }

    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        self.large_utf8_cast_dtype.clone()
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        self.date_field_extract_style
    }

    fn character_length_style(&self) -> CharacterLengthStyle {
        self.character_length_style
    }

    fn table_version_style(&self) -> TableVersionStyle {
        self.table_version_style
    }

    fn int64_cast_dtype(&self) -> ast::DataType {
        self.int64_cast_dtype.clone()
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        self.int8_cast_dtype.clone()
    }

    fn int32_cast_dtype(&self) -> ast::DataType {
        self.int32_cast_dtype.clone()
    }

    fn int16_cast_dtype(&self) -> ast::DataType {
        self.int16_cast_dtype.clone()
    }

    fn uint8_cast_dtype(&self) -> ast::DataType {
        self.uint8_cast_dtype.clone()
    }

    fn uint16_cast_dtype(&self) -> ast::DataType {
        self.uint16_cast_dtype.clone()
    }

    fn uint32_cast_dtype(&self) -> ast::DataType {
        self.uint32_cast_dtype.clone()
    }

    fn uint64_cast_dtype(&self) -> ast::DataType {
        self.uint64_cast_dtype.clone()
    }

    fn timestamp_cast_dtype(
        &self,
        _time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        if tz.is_some() {
            self.timestamp_tz_cast_dtype.clone()
        } else {
            self.timestamp_cast_dtype.clone()
        }
    }

    fn date32_cast_dtype(&self) -> ast::DataType {
        self.date32_cast_dtype.clone()
    }

    fn supports_column_alias_in_table_alias(&self) -> bool {
        self.supports_column_alias_in_table_alias
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        match func_name {
            "date_part" => {
                date_part_to_sql(unparser, self.date_field_extract_style(), args)
            }
            "character_length" => {
                character_length_to_sql(unparser, self.character_length_style(), args)
            }
            _ => Ok(None),
        }
    }

    fn requires_derived_table_alias(&self) -> bool {
        self.requires_derived_table_alias
    }

    fn division_operator(&self) -> BinaryOperator {
        self.division_operator.clone()
    }

    fn window_func_support_window_frame(
        &self,
        _func_name: &str,
        _start_bound: &WindowFrameBound,
        _end_bound: &WindowFrameBound,
    ) -> bool {
        self.window_func_support_window_frame
    }

    fn full_qualified_col(&self) -> bool {
        self.full_qualified_col
    }

    fn unnest_as_table_factor(&self) -> bool {
        self.unnest_as_table_factor
    }

    fn unnest_as_lateral_flatten(&self) -> bool {
        self.unnest_as_lateral_flatten
    }
}

/// `CustomDialectBuilder` to build `CustomDialect` using builder pattern
///
///
/// # Examples
///
/// Building a custom dialect with all default options set in CustomDialectBuilder::new()
/// but with `use_timestamp_for_date64` overridden to `true`
///
/// ```
/// use datafusion_sql::unparser::dialect::CustomDialectBuilder;
/// let dialect = CustomDialectBuilder::new()
///     .with_use_timestamp_for_date64(true)
///     .build();
/// ```
pub struct CustomDialectBuilder {
    identifier_quote_style: Option<char>,
    supports_nulls_first_in_sort: bool,
    use_timestamp_for_date64: bool,
    interval_style: IntervalStyle,
    float64_ast_dtype: ast::DataType,
    utf8_cast_dtype: ast::DataType,
    large_utf8_cast_dtype: ast::DataType,
    date_field_extract_style: DateFieldExtractStyle,
    character_length_style: CharacterLengthStyle,
    table_version_style: TableVersionStyle,
    int8_cast_dtype: ast::DataType,
    int64_cast_dtype: ast::DataType,
    int32_cast_dtype: ast::DataType,
    int16_cast_dtype: ast::DataType,
    uint8_cast_dtype: ast::DataType,
    uint16_cast_dtype: ast::DataType,
    uint32_cast_dtype: ast::DataType,
    uint64_cast_dtype: ast::DataType,
    timestamp_cast_dtype: ast::DataType,
    timestamp_tz_cast_dtype: ast::DataType,
    date32_cast_dtype: ast::DataType,
    supports_column_alias_in_table_alias: bool,
    requires_derived_table_alias: bool,
    division_operator: BinaryOperator,
    window_func_support_window_frame: bool,
    full_qualified_col: bool,
    unnest_as_table_factor: bool,
    unnest_as_lateral_flatten: bool,
    array_type_style: ArrayTypeStyle,
    supports_nested_arrays: bool,
}

impl Default for CustomDialectBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl CustomDialectBuilder {
    pub fn new() -> Self {
        Self {
            identifier_quote_style: None,
            supports_nulls_first_in_sort: true,
            use_timestamp_for_date64: false,
            interval_style: IntervalStyle::PostgresVerbose,
            float64_ast_dtype: ast::DataType::Double(ast::ExactNumberInfo::None),
            utf8_cast_dtype: ast::DataType::Varchar(None),
            large_utf8_cast_dtype: ast::DataType::Text,
            date_field_extract_style: DateFieldExtractStyle::DatePart,
            character_length_style: CharacterLengthStyle::CharacterLength,
            table_version_style: TableVersionStyle::At,
            int8_cast_dtype: ast::DataType::TinyInt(None),
            int64_cast_dtype: ast::DataType::BigInt(None),
            int32_cast_dtype: ast::DataType::Integer(None),
            int16_cast_dtype: ast::DataType::SmallInt(None),
            uint8_cast_dtype: ast::DataType::TinyIntUnsigned(None),
            uint16_cast_dtype: ast::DataType::SmallIntUnsigned(None),
            uint32_cast_dtype: ast::DataType::IntegerUnsigned(None),
            uint64_cast_dtype: ast::DataType::BigIntUnsigned(None),
            timestamp_cast_dtype: ast::DataType::Timestamp(None, TimezoneInfo::None),
            timestamp_tz_cast_dtype: ast::DataType::Timestamp(
                None,
                TimezoneInfo::WithTimeZone,
            ),
            date32_cast_dtype: ast::DataType::Date,
            supports_column_alias_in_table_alias: true,
            requires_derived_table_alias: false,
            division_operator: BinaryOperator::Divide,
            window_func_support_window_frame: true,
            full_qualified_col: false,
            unnest_as_table_factor: false,
            unnest_as_lateral_flatten: false,
            array_type_style: ArrayTypeStyle::Unsupported,
            supports_nested_arrays: true,
        }
    }

    pub fn build(self) -> CustomDialect {
        CustomDialect {
            identifier_quote_style: self.identifier_quote_style,
            supports_nulls_first_in_sort: self.supports_nulls_first_in_sort,
            use_timestamp_for_date64: self.use_timestamp_for_date64,
            interval_style: self.interval_style,
            float64_ast_dtype: self.float64_ast_dtype,
            utf8_cast_dtype: self.utf8_cast_dtype,
            large_utf8_cast_dtype: self.large_utf8_cast_dtype,
            date_field_extract_style: self.date_field_extract_style,
            character_length_style: self.character_length_style,
            table_version_style: self.table_version_style,
            int8_cast_dtype: self.int8_cast_dtype,
            int64_cast_dtype: self.int64_cast_dtype,
            int32_cast_dtype: self.int32_cast_dtype,
            int16_cast_dtype: self.int16_cast_dtype,
            uint8_cast_dtype: self.uint8_cast_dtype,
            uint16_cast_dtype: self.uint16_cast_dtype,
            uint32_cast_dtype: self.uint32_cast_dtype,
            uint64_cast_dtype: self.uint64_cast_dtype,
            timestamp_cast_dtype: self.timestamp_cast_dtype,
            timestamp_tz_cast_dtype: self.timestamp_tz_cast_dtype,
            date32_cast_dtype: self.date32_cast_dtype,
            supports_column_alias_in_table_alias: self
                .supports_column_alias_in_table_alias,
            requires_derived_table_alias: self.requires_derived_table_alias,
            division_operator: self.division_operator,
            window_func_support_window_frame: self.window_func_support_window_frame,
            full_qualified_col: self.full_qualified_col,
            unnest_as_table_factor: self.unnest_as_table_factor,
            unnest_as_lateral_flatten: self.unnest_as_lateral_flatten,
            array_type_style: self.array_type_style,
            supports_nested_arrays: self.supports_nested_arrays,
        }
    }

    /// Customize the dialect with a specific identifier quote style, e.g. '`', '"'
    pub fn with_identifier_quote_style(mut self, identifier_quote_style: char) -> Self {
        self.identifier_quote_style = Some(identifier_quote_style);
        self
    }

    /// Customize the dialect to support `NULLS FIRST` in `ORDER BY` clauses
    pub fn with_supports_nulls_first_in_sort(
        mut self,
        supports_nulls_first_in_sort: bool,
    ) -> Self {
        self.supports_nulls_first_in_sort = supports_nulls_first_in_sort;
        self
    }

    /// Customize the dialect to uses TIMESTAMP when casting Date64 rather than DATETIME
    pub fn with_use_timestamp_for_date64(
        mut self,
        use_timestamp_for_date64: bool,
    ) -> Self {
        self.use_timestamp_for_date64 = use_timestamp_for_date64;
        self
    }

    /// Customize the dialect with a specific interval style listed in `IntervalStyle`
    pub fn with_interval_style(mut self, interval_style: IntervalStyle) -> Self {
        self.interval_style = interval_style;
        self
    }

    /// Customize the dialect with a specific character_length_style listed in `CharacterLengthStyle`
    pub fn with_character_length_style(
        mut self,
        character_length_style: CharacterLengthStyle,
    ) -> Self {
        self.character_length_style = character_length_style;
        self
    }

    /// Customize the dialect with a specific time travel syntax listed in [`TableVersionStyle`]
    pub fn with_table_version_style(
        mut self,
        table_version_style: TableVersionStyle,
    ) -> Self {
        self.table_version_style = table_version_style;
        self
    }

    /// Customize the dialect with a specific SQL type for Int8 casting: TinyInt, SmallInt, etc.
    pub fn with_int8_cast_dtype(mut self, int8_cast_dtype: ast::DataType) -> Self {
        self.int8_cast_dtype = int8_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for Float64 casting: DOUBLE, DOUBLE PRECISION, etc.
    pub fn with_float64_ast_dtype(mut self, float64_ast_dtype: ast::DataType) -> Self {
        self.float64_ast_dtype = float64_ast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for Utf8 casting: VARCHAR, CHAR, etc.
    pub fn with_utf8_cast_dtype(mut self, utf8_cast_dtype: ast::DataType) -> Self {
        self.utf8_cast_dtype = utf8_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for LargeUtf8 casting: TEXT, CHAR, etc.
    pub fn with_large_utf8_cast_dtype(
        mut self,
        large_utf8_cast_dtype: ast::DataType,
    ) -> Self {
        self.large_utf8_cast_dtype = large_utf8_cast_dtype;
        self
    }

    /// Customize the dialect with a specific date field extract style listed in `DateFieldExtractStyle`
    pub fn with_date_field_extract_style(
        mut self,
        date_field_extract_style: DateFieldExtractStyle,
    ) -> Self {
        self.date_field_extract_style = date_field_extract_style;
        self
    }

    /// Customize the dialect with a specific SQL type for Int64 casting: BigInt, SIGNED, etc.
    pub fn with_int64_cast_dtype(mut self, int64_cast_dtype: ast::DataType) -> Self {
        self.int64_cast_dtype = int64_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for Int32 casting: Integer, SIGNED, etc.
    pub fn with_int32_cast_dtype(mut self, int32_cast_dtype: ast::DataType) -> Self {
        self.int32_cast_dtype = int32_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for Int16 casting: SmallInt, SIGNED, etc.
    pub fn with_int16_cast_dtype(mut self, int16_cast_dtype: ast::DataType) -> Self {
        self.int16_cast_dtype = int16_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for UInt8 casting: TinyIntUnsigned, UNSIGNED, etc.
    pub fn with_uint8_cast_dtype(mut self, uint8_cast_dtype: ast::DataType) -> Self {
        self.uint8_cast_dtype = uint8_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for UInt16 casting: SmallIntUnsigned, UNSIGNED, etc.
    pub fn with_uint16_cast_dtype(mut self, uint16_cast_dtype: ast::DataType) -> Self {
        self.uint16_cast_dtype = uint16_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for UInt32 casting: IntegerUnsigned, UNSIGNED, etc.
    pub fn with_uint32_cast_dtype(mut self, uint32_cast_dtype: ast::DataType) -> Self {
        self.uint32_cast_dtype = uint32_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for UInt64 casting: BigIntUnsigned, UNSIGNED, etc.
    pub fn with_uint64_cast_dtype(mut self, uint64_cast_dtype: ast::DataType) -> Self {
        self.uint64_cast_dtype = uint64_cast_dtype;
        self
    }

    /// Customize the dialect with a specific SQL type for Timestamp casting: Timestamp, Datetime, etc.
    pub fn with_timestamp_cast_dtype(
        mut self,
        timestamp_cast_dtype: ast::DataType,
        timestamp_tz_cast_dtype: ast::DataType,
    ) -> Self {
        self.timestamp_cast_dtype = timestamp_cast_dtype;
        self.timestamp_tz_cast_dtype = timestamp_tz_cast_dtype;
        self
    }

    pub fn with_date32_cast_dtype(mut self, date32_cast_dtype: ast::DataType) -> Self {
        self.date32_cast_dtype = date32_cast_dtype;
        self
    }

    /// Customize the syntax for Arrow list types in casts
    pub fn with_array_type_style(mut self, array_type_style: ArrayTypeStyle) -> Self {
        self.array_type_style = array_type_style;
        self
    }

    /// Customize whether the dialect allows an array whose elements are arrays
    pub fn with_supports_nested_arrays(mut self, supports_nested_arrays: bool) -> Self {
        self.supports_nested_arrays = supports_nested_arrays;
        self
    }

    /// Customize the dialect to support column aliases as part of alias table definition
    pub fn with_supports_column_alias_in_table_alias(
        mut self,
        supports_column_alias_in_table_alias: bool,
    ) -> Self {
        self.supports_column_alias_in_table_alias = supports_column_alias_in_table_alias;
        self
    }

    pub fn with_requires_derived_table_alias(
        mut self,
        requires_derived_table_alias: bool,
    ) -> Self {
        self.requires_derived_table_alias = requires_derived_table_alias;
        self
    }

    pub fn with_division_operator(mut self, division_operator: BinaryOperator) -> Self {
        self.division_operator = division_operator;
        self
    }

    pub fn with_window_func_support_window_frame(
        mut self,
        window_func_support_window_frame: bool,
    ) -> Self {
        self.window_func_support_window_frame = window_func_support_window_frame;
        self
    }

    /// Customize the dialect to allow full qualified column names
    pub fn with_full_qualified_col(mut self, full_qualified_col: bool) -> Self {
        self.full_qualified_col = full_qualified_col;
        self
    }

    pub fn with_unnest_as_table_factor(mut self, unnest_as_table_factor: bool) -> Self {
        self.unnest_as_table_factor = unnest_as_table_factor;
        self
    }

    pub fn with_unnest_as_lateral_flatten(
        mut self,
        unnest_as_lateral_flatten: bool,
    ) -> Self {
        self.unnest_as_lateral_flatten = unnest_as_lateral_flatten;
        self
    }
}
