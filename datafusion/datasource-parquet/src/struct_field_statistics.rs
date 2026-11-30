// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Statistics for struct field accesses, read from Parquet leaf column
//! statistics.
//!
//! ```text
//! PruningPredicate                         Parquet scan, one file
//!   asks the matcher: is `expr` a key? --> StructFieldMatcher::bind
//!     keeps the binding in StatsExpr  <--    -> StructFieldLeaf { leaf, field }
//!   min_values_for_expr(stats_expr) ----> RowGroupPruningStatistics / PagesPruningStatistics
//!                                            -> reads the statistics of `leaf`
//! ```

use std::any::Any;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion_common::ScalarValue;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_pruning::{StatisticsExprMatcher, StatsExpr};
use parquet::schema::types::{SchemaDescPtr, SchemaDescriptor};

/// The [`StatisticsExprMatcher`] of the pruning predicates for one file.
///
/// It binds `get_field(column, 'a', 'b', ...)` to the Parquet leaf of that
/// struct field. The predicate stores the [`StructFieldLeaf`] in the key's
/// [`StatsExpr`], and the pruning statistics read it back with
/// [`struct_field_leaf`]. So nothing looks the expression up again.
#[derive(Debug)]
pub(crate) struct StructFieldMatcher {
    arrow_schema: SchemaRef,
    parquet_schema: SchemaDescPtr,
}

impl StructFieldMatcher {
    /// Expressions refer to the columns of `arrow_schema`.
    pub(crate) fn new(arrow_schema: SchemaRef, parquet_schema: SchemaDescPtr) -> Self {
        Self {
            arrow_schema,
            parquet_schema,
        }
    }
}

impl StatisticsExprMatcher for StructFieldMatcher {
    fn bind(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn Any + Send + Sync>> {
        let (leaf, field) = leaf(expr, &self.arrow_schema, &self.parquet_schema)?;
        Some(Arc::new(StructFieldLeaf {
            leaf,
            field: field.clone(),
        }))
    }
}

/// The Parquet leaf of a struct field.
///
/// The leaf holds every non-null value of the field with no conversion, so
/// its min/max, null counts, page index and bloom filter all apply to the
/// field.
#[derive(Debug)]
pub(crate) struct StructFieldLeaf {
    pub(crate) leaf: usize,
    pub(crate) field: Field,
}

/// The leaf that [`StructFieldMatcher`] bound to `expr`, or `None` when
/// another matcher created the key.
pub(crate) fn struct_field_leaf(expr: &StatsExpr) -> Option<&StructFieldLeaf> {
    expr.binding::<StructFieldLeaf>()
}

/// Returns the index of the Parquet leaf column at `path`, such as
/// `["s", "a"]` for the field `a` of the struct column `s`.
pub(crate) fn leaf_index_by_path(
    parquet_schema: &SchemaDescriptor,
    path: &[&str],
) -> Option<usize> {
    parquet_schema.columns().iter().position(|descr| {
        let parts = descr.path().parts();
        parts.len() == path.len() && parts.iter().zip(path).all(|(a, b)| a == b)
    })
}

/// The root column and field path of `expr`, including chained calls
/// such as `get_field(get_field(s, 'a'), 'b')`.
fn path(expr: &Arc<dyn PhysicalExpr>) -> Option<(&Column, Vec<&str>)> {
    let func = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())?;
    let (base, keys) = func.args().split_first()?;
    let (column, mut path) = match base.downcast_ref::<Column>() {
        Some(column) => (column, vec![]),
        None => path(base)?,
    };
    for key in keys {
        match key.downcast_ref::<Literal>()?.value() {
            ScalarValue::Utf8(Some(name))
            | ScalarValue::LargeUtf8(Some(name))
            | ScalarValue::Utf8View(Some(name)) => path.push(name.as_str()),
            _ => return None,
        }
    }
    (!path.is_empty()).then_some((column, path))
}

/// The Parquet leaf index and Arrow field of `expr`.
///
/// Only struct paths are supported. A path through a map is a runtime key
/// lookup, and a field below a list has statistics per element, not per row.
fn leaf<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    arrow_schema: &'a Schema,
    parquet_schema: &SchemaDescriptor,
) -> Option<(usize, &'a Field)> {
    let (column, path) = path(expr)?;
    let mut field = arrow_schema.field_with_name(column.name()).ok()?;
    for name in &path {
        let DataType::Struct(fields) = field.data_type() else {
            return None;
        };
        field = fields.iter().find(|f| f.name() == name)?;
    }
    if field.data_type().is_nested() {
        return None;
    }
    let mut parts = vec![column.name()];
    parts.extend(path);
    let leaf = leaf_index_by_path(parquet_schema, &parts)?;
    (parquet_schema.column(leaf).max_rep_level() == 0).then_some((leaf, field))
}
