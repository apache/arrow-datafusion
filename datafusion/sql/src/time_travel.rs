// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Time travel queries, such as `SELECT * FROM t VERSION AS OF 3`, built on
//! [`TableRequestPlanner`].

use arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{Result, ScalarValue, TableReference, internal_err, plan_err};
use datafusion_expr::planner::{TableRequestContext, TableRequestPlanner};
use datafusion_expr::{TableRequest, TimeTravel};
use sqlparser::ast::{
    Expr as SQLExpr, FunctionArg, FunctionArgExpr, FunctionArguments, TableFactor,
    TableVersion,
};

/// Maps the time travel clause of a table factor to a [`TimeTravel`] request
/// entry.
///
/// The different syntaxes used by SQL dialects are normalized to either a
/// version or a timestamp:
///
/// | SQL                                          | [`TimeTravel`]    |
/// |----------------------------------------------|-------------------|
/// | `t VERSION AS OF 3`                          | [`AsOfVersion`]   |
/// | `t AT (VERSION => 'v1')`                     | [`AsOfVersion`]   |
/// | `t TIMESTAMP AS OF '2024-01-01'`             | [`AsOfTimestamp`] |
/// | `t FOR SYSTEM_TIME AS OF now()`              | [`AsOfTimestamp`] |
/// | `t AT (TIMESTAMP => now() - INTERVAL '1 h')` | [`AsOfTimestamp`] |
///
/// The expressions in these clauses are evaluated during planning and are
/// required to be constant expressions. Other clauses, such as Snowflake's
/// `BEFORE (...)`, `AT (OFFSET => ...)` or `CHANGES (...)`, are left to other
/// planners.
///
/// [`AsOfVersion`]: TimeTravel::AsOfVersion
/// [`AsOfTimestamp`]: TimeTravel::AsOfTimestamp
#[derive(Debug, Default)]
pub struct TimeTravelPlanner;

impl TimeTravelPlanner {
    /// Creates a new [`TimeTravelPlanner`]
    pub fn new() -> Self {
        Self
    }
}

impl TableRequestPlanner for TimeTravelPlanner {
    fn plan_table_request(
        &self,
        _table: &TableReference,
        relation: &TableFactor,
        context: &dyn TableRequestContext,
        request: &mut TableRequest,
    ) -> Result<()> {
        if let Some(time_travel) = time_travel(relation, context)? {
            request.insert(time_travel);
        }
        Ok(())
    }
}

fn time_travel(
    relation: &TableFactor,
    context: &dyn TableRequestContext,
) -> Result<Option<TimeTravel>> {
    let TableFactor::Table {
        version: Some(version),
        ..
    } = relation
    else {
        return Ok(None);
    };
    let (is_timestamp, expr) = match version {
        TableVersion::VersionAsOf(expr) => (false, expr),
        TableVersion::TimestampAsOf(expr) | TableVersion::ForSystemTimeAsOf(expr) => {
            (true, expr)
        }
        TableVersion::Function(func) => match at_clause_argument(func) {
            Some((name, expr)) if name.eq_ignore_ascii_case("VERSION") => (false, expr),
            Some((name, expr)) if name.eq_ignore_ascii_case("TIMESTAMP") => (true, expr),
            _ => return Ok(None),
        },
        TableVersion::Changes { .. } => return Ok(None),
    };
    let value = context.evaluate_const_expr(expr.clone())?;
    if value.is_null() {
        let kind = if is_timestamp { "timestamp" } else { "version" };
        return plan_err!(
            "The {kind} of a time travel clause must not be NULL: {relation}"
        );
    }
    if !is_timestamp {
        return Ok(Some(TimeTravel::AsOfVersion(value)));
    }

    let timestamp_type = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    match value.cast_to(&timestamp_type)? {
        ScalarValue::TimestampNanosecond(Some(ns), _) => {
            Ok(Some(TimeTravel::AsOfTimestamp(ns)))
        }
        value => internal_err!("Expected a timestamp, got: {value:?}"),
    }
}

/// Returns the argument name and value of an `AT (<name> => <expr>)` time
/// travel clause, or `None` if `func` has any other form.
fn at_clause_argument(func: &SQLExpr) -> Option<(&str, &SQLExpr)> {
    let SQLExpr::Function(func) = func else {
        return None;
    };
    let is_at = matches!(
        func.name.0.as_slice(),
        [part] if part.as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case("AT"))
    );
    let FunctionArguments::List(list) = &func.args else {
        return None;
    };
    if !is_at || list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    match list.args.as_slice() {
        [
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(expr),
                ..
            },
        ]
        | [
            FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::Expr(expr),
                ..
            },
        ] => Some((name.value.as_str(), expr)),
        _ => None,
    }
}
