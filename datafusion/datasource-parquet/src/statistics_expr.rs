// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Finds the Parquet leaf column that holds the statistics of an expression.
//!
//! Parquet keeps min/max values, null counts, a page index and a bloom filter
//! for each leaf column. An expression has these statistics when its values
//! are the values of one leaf column:
//!
//! | Expression                                  | Leaf column     |
//! |---------------------------------------------|-----------------|
//! | A column of a non-nested type               | The column      |
//! | `get_field(s, 'a')`, for a struct column `s` | The field `s.a` |
//!
//! A struct field is null in the rows where the struct is null, and the leaf
//! column stores a null for those rows too. So the null count of the leaf is
//! the null count of the expression.
//!
//! Two resolvers inspect an expression. No other code does.
//!
//! | Resolver                      | Used when                    | Target                        |
//! |-------------------------------|------------------------------|-------------------------------|
//! | [`ParquetStatisticsResolver`] | A file is open               | [`ParquetStatisticsTarget`]   |
//! | [`ArrowStatisticsResolver`]   | The plan is shown, no file   | The Arrow field of the values |
//!
//! The predicate keeps the target of each expression, and the statistics
//! sources read by target:
//!
//! ```text
//! expression ---resolve---> ParquetStatisticsTarget --+--> row group statistics
//!  (build the predicate)     (leaf index, field)      +--> bloom filter
//!                                                     +--> page index
//! ```

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_pruning::StatisticsResolver;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::parquet_column;
use parquet::schema::types::SchemaDescriptor;

/// Names the Parquet statistics of one expression of a pruning predicate:
/// the statistics of one leaf column of one file.
///
/// The target owns its data, so a predicate does not borrow the schemas of
/// the file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParquetStatisticsTarget {
    /// The Arrow field of the values. For a column, this is the field of the
    /// file schema.
    field: FieldRef,
    /// The index of the leaf column that holds the values.
    leaf: usize,
}

impl ParquetStatisticsTarget {
    /// Returns the index of the leaf column that holds the values.
    pub(crate) fn leaf(&self) -> usize {
        self.leaf
    }

    /// Returns a converter for the statistics of this target. `parquet_schema`
    /// is the schema of the file that the target was resolved for.
    pub(crate) fn statistics_converter<'a>(
        &'a self,
        parquet_schema: &'a SchemaDescriptor,
    ) -> Option<StatisticsConverter<'a>> {
        StatisticsConverter::from_column_index(self.leaf, &self.field, parquet_schema)
            .ok()
    }
}

/// Resolves the expressions of a predicate to the leaf columns of one Parquet
/// file.
pub(crate) struct ParquetStatisticsResolver<'a> {
    arrow_schema: &'a Schema,
    parquet_schema: &'a SchemaDescriptor,
}

impl<'a> ParquetStatisticsResolver<'a> {
    /// Returns a resolver for the file with these schemas.
    pub(crate) fn new(
        arrow_schema: &'a Schema,
        parquet_schema: &'a SchemaDescriptor,
    ) -> Self {
        Self {
            arrow_schema,
            parquet_schema,
        }
    }
}

impl StatisticsResolver for ParquetStatisticsResolver<'_> {
    type Target = ParquetStatisticsTarget;

    fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<ParquetStatisticsTarget> {
        let (column, path, field) = statistics_field(self.arrow_schema, expr)?;
        let leaf = if path.is_empty() {
            // `None` for a column of a nested type: it has no single leaf.
            parquet_column(self.parquet_schema, self.arrow_schema, column.name())?.0
        } else {
            struct_field_leaf(column, &path, self.parquet_schema)?
        };
        Some(ParquetStatisticsTarget {
            field: Arc::clone(field),
            leaf,
        })
    }
}

/// Resolves the expressions that can have statistics in a file with an Arrow
/// schema. The target is the Arrow field of the values.
///
/// A predicate built with it shows which statistics a scan can read. No
/// statistics source prunes with it, because no file is open.
pub(crate) struct ArrowStatisticsResolver<'a> {
    arrow_schema: &'a Schema,
}

impl<'a> ArrowStatisticsResolver<'a> {
    /// Returns a resolver for the files with this schema.
    pub(crate) fn new(arrow_schema: &'a Schema) -> Self {
        Self { arrow_schema }
    }
}

impl StatisticsResolver for ArrowStatisticsResolver<'_> {
    type Target = FieldRef;

    fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<FieldRef> {
        let (_, _, field) = statistics_field(self.arrow_schema, expr)?;
        Some(Arc::clone(field))
    }
}

/// Returns the column that `expr` reads, the names of the struct fields that
/// it reads below the column, and the Arrow field of its values.
///
/// Returns `None` if a file with `arrow_schema` cannot have statistics for
/// `expr`.
fn statistics_field<'e, 's>(
    arrow_schema: &'s Schema,
    expr: &'e Arc<dyn PhysicalExpr>,
) -> Option<(&'e Column, Vec<&'e str>, &'s FieldRef)> {
    // A column is a path with no field names.
    let (column, path) = match expr.downcast_ref::<Column>() {
        Some(column) => (column, vec![]),
        None => struct_field_path(expr)?,
    };
    let (_, mut field) = arrow_schema.fields().find(column.name())?;
    // Every step is a field of a struct. A path through a map is a key
    // lookup, and a field below a list has statistics for each element,
    // not for each row.
    for name in &path {
        let DataType::Struct(fields) = field.data_type() else {
            return None;
        };
        (_, field) = fields.find(name)?;
    }
    if !path.is_empty() && field.data_type().is_nested() {
        return None;
    }
    Some((column, path, field))
}

/// Returns the struct column and the field path that `expr` reads, including
/// chained calls such as `get_field(get_field(s, 'a'), 'b')`.
///
/// This is the only code in this crate that knows which function reads a
/// field with statistics.
fn struct_field_path(expr: &Arc<dyn PhysicalExpr>) -> Option<(&Column, Vec<&str>)> {
    let func = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())?;
    let (base, names) = func.args().split_first()?;
    let (column, mut path) = match base.downcast_ref::<Column>() {
        Some(column) => (column, vec![]),
        None => struct_field_path(base)?,
    };
    for name in names {
        path.push(name.downcast_ref::<Literal>()?.value().try_as_str()??);
    }
    (!path.is_empty()).then_some((column, path))
}

/// Returns the index of the leaf column at `path` in the struct column
/// `column`.
fn struct_field_leaf(
    column: &Column,
    path: &[&str],
    parquet_schema: &SchemaDescriptor,
) -> Option<usize> {
    parquet_schema.columns().iter().position(|leaf| {
        let parts = leaf.path().parts();
        // A leaf below a list repeats within a row, and its statistics are
        // for each element.
        leaf.max_rep_level() == 0
            && parts.len() == path.len() + 1
            && parts[0] == column.name()
            && parts[1..].iter().zip(path).all(|(part, name)| part == name)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Fields};
    use datafusion_expr::{Expr, col};
    use datafusion_functions::core::expr_fn::get_field;
    use datafusion_physical_expr::planner::logical2physical;
    use parquet::arrow::ArrowSchemaConverter;

    /// The leaf columns, in order: `s.a`, `s.inner.b`, `s.l.list.element`,
    /// `m.key_value.key`, `m.key_value.value`, `c`.
    fn schema() -> Schema {
        let int = |name: &str| Field::new(name, DataType::Int32, true);
        let inner = DataType::Struct(Fields::from(vec![int("b")]));
        let list = DataType::List(Arc::new(int("element")));
        let s = DataType::Struct(Fields::from(vec![
            int("a"),
            Field::new("inner", inner, true),
            Field::new("l", list, true),
        ]));
        let entries = DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            int("value"),
        ]));
        let map = DataType::Map(Arc::new(Field::new("key_value", entries, false)), false);
        Schema::new(vec![
            Field::new("s", s, true),
            Field::new("m", map, true),
            int("c"),
        ])
    }

    /// The result of resolving one expression.
    #[derive(Debug, PartialEq)]
    struct Resolved {
        /// The target of [`ParquetStatisticsResolver`]: the name of its
        /// field, its leaf, and the leaf of its converter.
        parquet: Option<(String, usize, Option<usize>)>,
        /// The name of the target of [`ArrowStatisticsResolver`]
        arrow: Option<String>,
    }

    fn resolve(expr: &Expr) -> Resolved {
        let arrow_schema = schema();
        let parquet_schema = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let expr = logical2physical(expr, &arrow_schema);
        let parquet =
            ParquetStatisticsResolver::new(&arrow_schema, &parquet_schema).resolve(&expr);
        let arrow = ArrowStatisticsResolver::new(&arrow_schema).resolve(&expr);
        Resolved {
            parquet: parquet.map(|target| {
                let converter = target.statistics_converter(&parquet_schema);
                (
                    target.field.name().clone(),
                    target.leaf(),
                    converter.and_then(|converter| converter.parquet_column_index()),
                )
            }),
            arrow: arrow.map(|field| field.name().clone()),
        }
    }

    fn leaf(field: &str, leaf: usize) -> Resolved {
        Resolved {
            parquet: Some((field.to_string(), leaf, Some(leaf))),
            arrow: Some(field.to_string()),
        }
    }

    #[test]
    fn struct_field_resolves_to_its_leaf() {
        assert_eq!(resolve(&get_field(col("s"), "a")), leaf("a", 0));
        let b = get_field(get_field(col("s"), "inner"), "b");
        assert_eq!(resolve(&b), leaf("b", 1));
    }

    #[test]
    fn column_resolves_to_its_leaf() {
        assert_eq!(resolve(&col("c")), leaf("c", 5));
    }

    #[test]
    fn equal_expressions_resolve_to_equal_targets() {
        let arrow_schema = schema();
        let parquet_schema = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let resolver = ParquetStatisticsResolver::new(&arrow_schema, &parquet_schema);
        let resolve = |expr: Expr| {
            resolver
                .resolve(&logical2physical(&expr, &arrow_schema))
                .unwrap()
        };
        // Each expression is built two times.
        let a = resolve(get_field(col("s"), "a"));
        assert_eq!(a, resolve(get_field(col("s"), "a")));
        let c = resolve(col("c"));
        assert_eq!(c, resolve(col("c")));
        assert_ne!(a, c);
    }

    #[test]
    fn nested_column_has_no_leaf() {
        // A file can hold `s`, but no single leaf column describes it.
        let nested = Resolved {
            parquet: None,
            arrow: Some("s".to_string()),
        };
        assert_eq!(resolve(&col("s")), nested);
    }

    #[test]
    fn expressions_without_statistics_have_no_target() {
        for expr in [
            // A struct
            get_field(col("s"), "inner"),
            // A list
            get_field(col("s"), "l"),
            // A key lookup in a map
            get_field(col("m"), "k"),
            // Not a field access
            col("c") + col("c"),
        ] {
            let none = Resolved {
                parquet: None,
                arrow: None,
            };
            assert_eq!(resolve(&expr), none, "{expr}");
        }
    }
}
