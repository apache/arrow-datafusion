// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shared predicate construction for row-group and page-index pruning.

use std::sync::Arc;

use crate::statistics_expr::{ParquetStatisticsResolver, ParquetStatisticsTarget};
use arrow::datatypes::Schema;
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};
use parquet::schema::types::SchemaDescriptor;

/// A pruning predicate that reads the statistics of the leaf columns of one
/// Parquet file (see [`crate::statistics_expr`]).
pub(crate) type ParquetPruningPredicate = PruningPredicate<ParquetStatisticsTarget>;

/// Builds the predicate of `predicate` again, for the file with these schemas.
///
/// A predicate with column targets is not bound to a file. The public entry
/// points of this crate take such a predicate, and call this function one
/// time for each file. The result also reads the statistics of struct fields.
pub(crate) fn bind_to_file(
    predicate: &PruningPredicate,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
) -> Option<ParquetPruningPredicate> {
    PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(predicate.schema()))
        .with_resolver(ParquetStatisticsResolver::new(arrow_schema, parquet_schema))
        .with_max_in_list_size(predicate.max_in_list_size())
        .try_build(Arc::clone(predicate.orig_expr()))
        .ok()
}

/// Returns the predicate that proves that every row of a container passes
/// `predicate`, see [`PruningPredicateBuilder::try_build_inverse`].
///
/// `parquet_schema` is the schema of the file that `predicate` was built for.
pub(crate) fn build_inverted_predicate(
    predicate: &ParquetPruningPredicate,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
) -> Option<ParquetPruningPredicate> {
    PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(predicate.schema()))
        .with_resolver(ParquetStatisticsResolver::new(arrow_schema, parquet_schema))
        .with_max_in_list_size(predicate.max_in_list_size())
        .try_build_inverse(Arc::clone(predicate.orig_expr()))
        .ok()
        .flatten()
}
