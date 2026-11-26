// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::{Display, Formatter};

use arrow::temporal_conversions::timestamp_ns_to_datetime;
use chrono::SecondsFormat;
use datafusion_common::ScalarValue;

use crate::{TableReadIdentity, TableRequestEntry};

/// The state of a table to read in a time travel query, such as
/// `SELECT * FROM t VERSION AS OF 3`.
///
/// It is used both as a [`TableRequestEntry`], for what a query asks for,
/// and as a [`TableReadIdentity`], for the state a table provider reads.
/// These may differ: a [`TimeTravel::AsOfTimestamp`] request may be served
/// by the [`TimeTravel::AsOfVersion`] of the latest snapshot committed at or
/// before it.
///
/// [`TimeTravelPlanner`] maps time travel clauses to this entry, and a
/// catalog that supports time travel reads it from the request it is passed:
///
/// ```
/// # use datafusion_expr::{TableRequest, TimeTravel};
/// fn requested_state(request: &TableRequest) -> Option<&TimeTravel> {
///     request.get::<TimeTravel>()
/// }
/// ```
///
/// [`TimeTravelPlanner`]: https://docs.rs/datafusion-sql/latest/datafusion_sql/time_travel/struct.TimeTravelPlanner.html
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TimeTravel {
    /// The state of the table as of a version: a catalog specific version
    /// identifier, such as a snapshot id, a version number, a tag or a branch
    /// name. It may identify the state of the whole catalog, such as a commit
    /// hash.
    ///
    /// As a request, a name such as a tag or a branch selects the version it
    /// points to when the query is planned. As an identity, it is exactly the
    /// version that is read.
    AsOfVersion(ScalarValue),
    /// The state of the table as of a point in time, in nanoseconds since the
    /// Unix epoch (UTC).
    ///
    /// As a request, it selects the latest state committed at or before this
    /// time, so a commit made exactly at this time is included. As an
    /// identity, it is the state of the table at this time.
    AsOfTimestamp(i64),
}

impl Display for TimeTravel {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            // Strings are quoted, to tell them apart from numbers and
            // timestamps
            TimeTravel::AsOfVersion(v) => match v.try_as_str() {
                Some(Some(s)) => write!(f, "{s:?}"),
                _ => write!(f, "{v}"),
            },
            TimeTravel::AsOfTimestamp(ns) => match timestamp_ns_to_datetime(*ns) {
                Some(dt) => write!(
                    f,
                    "{}",
                    dt.and_utc().to_rfc3339_opts(SecondsFormat::AutoSi, true)
                ),
                None => write!(f, "{ns}"),
            },
        }
    }
}

impl TableRequestEntry for TimeTravel {}

impl TableReadIdentity for TimeTravel {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(
            TimeTravel::AsOfVersion(ScalarValue::Int64(Some(3))).to_string(),
            "3"
        );
        assert_eq!(
            TimeTravel::AsOfVersion(ScalarValue::from("v1")).to_string(),
            "\"v1\""
        );
        assert_eq!(
            TimeTravel::AsOfTimestamp(1_704_067_200_000_000_000).to_string(),
            "2024-01-01T00:00:00Z"
        );
        assert_eq!(
            TimeTravel::AsOfVersion(ScalarValue::from("a \"quoted\" tag")).to_string(),
            r#""a \"quoted\" tag""#
        );
        assert_eq!(
            TimeTravel::AsOfVersion(ScalarValue::Utf8View(Some("3".into()))).to_string(),
            "\"3\""
        );
    }
}
