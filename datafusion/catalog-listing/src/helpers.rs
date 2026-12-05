// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Helper functions for the table implementation

use std::borrow::Cow;
use std::sync::Arc;

use datafusion_catalog::Session;
use datafusion_common::{
    HashMap, Result, ScalarValue, TableReference, assert_or_internal_err, internal_err,
    plan_err,
};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::{FileExtensions, ListingTableUrl};
use datafusion_expr::{BinaryExpr, Operator, lit, utils};

use arrow::{
    array::{Array, AsArray},
    datatypes::{DataType, Field, Metadata},
    record_batch::RecordBatch,
};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use log::{debug, trace};

use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema};
use datafusion_expr::{Expr, Volatility};
use datafusion_physical_expr::create_physical_expr;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};

const PARTITION_VALUE_ENCODE_SET: &AsciiSet =
    &CONTROLS.add(b' ').add(b'%').add(b'/').add(b'?').add(b'#');

/// Check whether the given expression can be resolved using only the columns `col_names`.
/// This means that if this function returns true:
/// - the table provider can filter the table partition values with this expression
/// - the expression can be marked as `TableProviderFilterPushDown::Exact` once this filtering
///   was performed
pub fn expr_applicable_for_cols(col_names: &[&str], expr: &Expr) -> bool {
    let mut is_applicable = true;
    expr.apply(|expr| match expr {
        Expr::Column(Column { name, .. }) => {
            is_applicable &= col_names.contains(&name.as_str());
            if is_applicable {
                Ok(TreeNodeRecursion::Jump)
            } else {
                Ok(TreeNodeRecursion::Stop)
            }
        }
        Expr::Literal(_, _)
        | Expr::Alias(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::ScalarVariable(_, _)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::BinaryExpr(_)
        | Expr::Between(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::InList(_)
        | Expr::Exists(_)
        | Expr::InSubquery(_)
        | Expr::ScalarSubquery(_)
        | Expr::SetComparison(_)
        | Expr::GroupingSet(_)
        | Expr::Case(_)
        | Expr::Lambda(_)
        | Expr::LambdaVariable(_) => Ok(TreeNodeRecursion::Continue),

        Expr::ScalarFunction(scalar_function) => {
            match scalar_function.func.signature().volatility {
                Volatility::Immutable => Ok(TreeNodeRecursion::Continue),
                // TODO: Stable functions could be `applicable`, but that would require access to the context
                // https://github.com/apache/datafusion/issues/21690
                Volatility::Stable | Volatility::Volatile => {
                    is_applicable = false;
                    Ok(TreeNodeRecursion::Stop)
                }
            }
        }
        Expr::HigherOrderFunction(hof) => {
            match hof.func.signature().volatility {
                Volatility::Immutable => Ok(TreeNodeRecursion::Continue),
                // TODO: Stable functions could be `applicable`, but that would require access to the context
                // https://github.com/apache/datafusion/issues/21690
                Volatility::Stable | Volatility::Volatile => {
                    is_applicable = false;
                    Ok(TreeNodeRecursion::Stop)
                }
            }
        }

        // TODO other expressions are not handled yet:
        // - AGGREGATE and WINDOW should not end up in filter conditions, except maybe in some edge cases
        // - Can `Wildcard` be considered as a `Literal`?
        // - ScalarVariable could be `applicable`, but that would require access to the context
        //   https://github.com/apache/datafusion/issues/21690
        Expr::AggregateFunction { .. }
        | Expr::WindowFunction { .. }
        | Expr::Unnest { .. }
        | Expr::Placeholder(_) => {
            is_applicable = false;
            Ok(TreeNodeRecursion::Stop)
        }
    })
    .unwrap();
    is_applicable
}

/// The maximum number of concurrent listing requests
const CONCURRENCY_LIMIT: usize = 100;

#[derive(Debug)]
pub struct Partition {
    /// The path to the partition, including the table prefix
    path: Path,
    /// How many path segments below the table prefix `path` contains
    /// or equivalently the number of partition values in `path`
    depth: usize,
    /// The files contained as direct children of this `Partition` if known
    files: Option<Vec<ObjectMeta>>,
}

impl Partition {
    /// List the direct children of this partition updating `self.files` with
    /// any child files, and returning a list of child "directories"
    async fn list(mut self, store: &dyn ObjectStore) -> Result<(Self, Vec<Path>)> {
        trace!("Listing partition {}", self.path);
        let prefix = Some(&self.path).filter(|p| !p.as_ref().is_empty());
        let result = store.list_with_delimiter(prefix).await?;
        self.files = Some(
            result
                .objects
                .into_iter()
                .filter(|object_meta| object_meta.size > 0)
                .collect(),
        );
        Ok((self, result.common_prefixes))
    }
}

/// Returns a recursive list of the partitions in `table_path` up to `max_depth`
pub async fn list_partitions(
    store: &dyn ObjectStore,
    table_path: &ListingTableUrl,
    max_depth: usize,
    partition_prefix: Option<Path>,
) -> Result<Vec<Partition>> {
    let partition = Partition {
        path: match partition_prefix {
            Some(prefix) => Path::from_iter(
                Path::from(table_path.prefix().as_ref())
                    .parts()
                    .chain(Path::from(prefix.as_ref()).parts()),
            ),
            None => table_path.prefix().clone(),
        },
        depth: 0,
        files: None,
    };

    let mut out = Vec::with_capacity(64);

    let mut pending = vec![];
    let mut futures = FuturesUnordered::new();
    futures.push(partition.list(store));

    while let Some((partition, paths)) = futures.next().await.transpose()? {
        // If pending contains a future it implies prior to this iteration
        // `futures.len == CONCURRENCY_LIMIT`. We can therefore add a single
        // future from `pending` to the working set
        if let Some(next) = pending.pop() {
            futures.push(next)
        }

        let depth = partition.depth;
        out.push(partition);
        for path in paths {
            let child = Partition {
                path,
                depth: depth + 1,
                files: None,
            };
            match depth < max_depth {
                true => match futures.len() < CONCURRENCY_LIMIT {
                    true => futures.push(child.list(store)),
                    false => pending.push(child.list(store)),
                },
                false => out.push(child),
            }
        }
    }
    Ok(out)
}

#[derive(Debug)]
enum PartitionValue {
    Single(String),
    Multi,
}

fn populate_partition_values<'a>(
    partition_values: &mut HashMap<&'a str, PartitionValue>,
    filter: &'a Expr,
) {
    if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = filter {
        match op {
            Operator::Eq => match (left.as_ref(), right.as_ref()) {
                (Expr::Column(Column { name, .. }), Expr::Literal(val, _))
                | (Expr::Literal(val, _), Expr::Column(Column { name, .. }))
                    if partition_values
                        .insert(name, PartitionValue::Single(val.to_string()))
                        .is_some() =>
                {
                    partition_values.insert(name, PartitionValue::Multi);
                }
                (Expr::Column(Column { .. }), Expr::Literal(_, _))
                | (Expr::Literal(_, _), Expr::Column(Column { .. })) => {}
                _ => {}
            },
            Operator::And => {
                populate_partition_values(partition_values, left);
                populate_partition_values(partition_values, right);
            }
            _ => {}
        }
    }
}

pub fn evaluate_partition_prefix<'a>(
    partition_cols: &'a [(String, DataType)],
    filters: &'a [Expr],
) -> Option<Path> {
    let mut partition_values = HashMap::new();
    for filter in filters {
        populate_partition_values(&mut partition_values, filter);
    }

    if partition_values.is_empty() {
        return None;
    }

    let mut parts = Vec::with_capacity(partition_cols.len());
    for (p, data_type) in partition_cols {
        // Only string partition values have a unique path spelling for prefix pruning.
        let is_string = match data_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
            DataType::Dictionary(_, value_type) => matches!(
                value_type.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ),
            _ => false,
        };
        if !is_string {
            break;
        }
        match partition_values.get(p.as_str()) {
            Some(PartitionValue::Single(val)) => {
                // if a partition only has a single literal value, then it can be added to the
                // prefix
                let encoded = encode_partition_value(val);
                if encoded != val.as_str() {
                    // The same decoded value can be represented by both raw and
                    // percent-encoded partition directories. Prefix pruning is
                    // an optimization, so stop before this partition rather
                    // than listing only one spelling and potentially skipping
                    // valid rows.
                    break;
                }
                parts.push(format!("{p}={encoded}"));
            }
            _ => {
                // break on the first unconstrainted partition to create a common prefix
                // for all covered partitions.
                break;
            }
        }
    }

    if parts.is_empty() {
        None
    } else {
        Some(Path::from_iter(parts))
    }
}

fn encode_partition_value(value: &str) -> Cow<'_, str> {
    utf8_percent_encode(value, PARTITION_VALUE_ENCODE_SET).into()
}

pub fn filter_partitioned_file(
    pf: PartitionedFile,
    filters: &[Expr],
    df_schema: &DFSchema,
) -> Result<Option<PartitionedFile>> {
    if pf.partition_values.is_empty() && !filters.is_empty() {
        return Ok(None);
    } else if filters.is_empty() {
        return Ok(Some(pf));
    }

    let arrays = pf
        .partition_values
        .iter()
        .map(|v| v.to_array())
        .collect::<Result<_, _>>()?;

    let batch = RecordBatch::try_new(Arc::clone(df_schema.inner()), arrays)?;

    let filter = utils::conjunction(filters.iter().cloned()).unwrap_or_else(|| lit(true));
    let props = ExecutionProps::new();
    let expr = create_physical_expr(
        &filter,
        df_schema,
        &props,
        &PhysicalPlanningContext::default(),
    )?;

    // Since we're only operating on a single file, our batch and resulting "array" holds only one
    // value indicating if the input file matches the provided filters. A NULL is not a match:
    // a null partition value makes that reachable, as `part = 1` is NULL for a null partition.
    let matches = expr.evaluate(&batch)?.into_array(1)?;
    let matches = matches.as_boolean();
    if matches.is_valid(0) && matches.value(0) {
        return Ok(Some(pf));
    }

    Ok(None)
}

/// Returns `Ok(None)` when the file is not inside a valid partition path
/// (e.g. a stale file in the table root directory), as there is no value to
/// assign for non-partitioned files.
///
/// A partition directory named `null_partition_name` is read as NULL; see
/// [`ExecutionOptions::listing_table_hive_default_partition_name`].
///
/// [`ExecutionOptions::listing_table_hive_default_partition_name`]: datafusion_common::config::ExecutionOptions::listing_table_hive_default_partition_name
fn try_into_partitioned_file(
    object_meta: ObjectMeta,
    partition_cols: &[(String, DataType)],
    table_path: &ListingTableUrl,
    null_partition_name: &str,
    strict: bool,
) -> Result<Option<PartitionedFile>> {
    if strict {
        check_partition_directories(table_path, &object_meta.location, partition_cols)?;
    }

    let cols = partition_cols.iter().map(|(name, _)| name.as_str());
    let parsed = parse_partitions_for_path(table_path, &object_meta.location, cols);

    let Some(parsed) = parsed else {
        // parse_partitions_for_path already logs a debug message
        return Ok(None);
    };

    let partition_values = parsed
        .into_iter()
        .zip(partition_cols)
        .map(|(parsed, (_, datatype))| {
            if !null_partition_name.is_empty() && parsed == null_partition_name {
                return ScalarValue::try_new_null(datatype);
            }
            ScalarValue::try_from_string(parsed.into_owned(), datatype)
        })
        .collect::<Result<Vec<_>>>()?;

    let mut pf: PartitionedFile = object_meta.into();
    pf.partition_values = partition_values;
    pf.table_reference.clone_from(table_path.get_table_ref());

    Ok(Some(pf))
}

/// Discover the partitions on the given path and prune out files
/// that belong to irrelevant partitions using `filters` expressions.
/// `filters` should only contain expressions that can be evaluated
/// using only the partition columns.
pub async fn pruned_partition_list<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    file_extension: &'a str,
    partition_cols: &'a [(String, DataType)],
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let strict = ctx
        .config_options()
        .execution
        .listing_table_strict_partitions;
    let prefix = if !partition_cols.is_empty() {
        evaluate_partition_prefix(partition_cols, filters)
    } else {
        None
    };

    let objects = table_path
        .list_prefixed_files(ctx, store, prefix, file_extension)
        .await?
        .try_filter(|object_meta| futures::future::ready(object_meta.size > 0));

    if partition_cols.is_empty() {
        assert_or_internal_err!(
            filters.is_empty(),
            "Got partition filters for unpartitioned table {}",
            table_path
        );

        // if no partition col => list all the files
        Ok(objects
            .try_filter_map(move |object_meta| {
                let checked = if strict {
                    check_partition_directories(
                        table_path,
                        &object_meta.location,
                        partition_cols,
                    )
                } else {
                    Ok(())
                };
                futures::future::ready(checked.and_then(|()| {
                    object_meta_to_partitioned_file(
                        object_meta,
                        table_path.get_table_ref().as_ref(),
                    )
                }))
            })
            .boxed())
    } else {
        let df_schema = DFSchema::from_unqualified_fields(
            partition_cols
                .iter()
                .map(|(n, d)| Field::new(n, d.clone(), true))
                .collect(),
            Metadata::new(),
        )?;

        let null_partition_name = ctx
            .config_options()
            .execution
            .listing_table_hive_default_partition_name
            .as_str();

        Ok(objects
            .try_filter_map(move |object_meta| {
                futures::future::ready(try_into_partitioned_file(
                    object_meta,
                    partition_cols,
                    table_path,
                    null_partition_name,
                    strict,
                ))
            })
            .try_filter_map(move |pf| {
                futures::future::ready(filter_partitioned_file(pf, filters, &df_schema))
            })
            .boxed())
    }
}

fn check_partition_directories(
    table_path: &ListingTableUrl,
    file_path: &Path,
    partition_cols: &[(String, DataType)],
) -> Result<()> {
    let Some(segments) = table_path.strip_prefix(file_path) else {
        return internal_err!(
            "File '{file_path}' is not under table path '{table_path}'"
        );
    };
    let mut dirs: Vec<&str> = segments.collect();
    dirs.pop();
    let mut dirs = dirs.into_iter();
    for (col, _) in partition_cols {
        let reason = match dirs.next() {
            Some(dir) if dir.split_once('=').is_some_and(|(name, _)| name == col) => {
                continue;
            }
            Some(dir) => {
                format!("directory '{dir}' does not match partition column '{col}'")
            }
            None => format!("it is not under a directory for partition column '{col}'"),
        };
        return strict_partitions_err(table_path, file_path, partition_cols, &reason);
    }
    match dirs.find(|d| d.contains('=')) {
        Some(dir) => strict_partitions_err(
            table_path,
            file_path,
            partition_cols,
            &format!("directory '{dir}' is not a declared partition column"),
        ),
        None => Ok(()),
    }
}

fn strict_partitions_err<T>(
    table_path: &ListingTableUrl,
    file_path: &Path,
    partition_cols: &[(String, DataType)],
    reason: &str,
) -> Result<T> {
    let cols: Vec<&str> = partition_cols
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    plan_err!(
        "File '{file_path}' in table '{table_path}' does not match partition columns {cols:?}: {reason}. \
        Set datafusion.execution.listing_table_strict_partitions = false to skip such files"
    )
}

fn object_meta_to_partitioned_file(
    object_meta: ObjectMeta,
    table_ref: Option<&TableReference>,
) -> Result<Option<PartitionedFile>> {
    Ok(Some(PartitionedFile {
        object_meta,
        arrow_schema: None,
        partition_values: vec![],
        range: None,
        statistics: None,
        ordering: None,
        extensions: FileExtensions::new(),
        metadata_size_hint: None,
        table_reference: table_ref.cloned(),
    }))
}

/// Extract the partition values for the given `file_path` (in the given `table_path`)
/// associated to the partitions defined by `table_partition_cols`.
///
/// Partition values are percent-decoded to match Hive-style object-store paths
/// that encode special characters in path segments.
///
/// The final path component is always treated as a filename, even if it contains
/// `=`. Each requested partition column must match a `name=value` directory in
/// order; this returns `None` if any of those directories is missing or mismatched,
/// or if `file_path` is outside `table_path`.
///
/// For example, columns `year` and `month` match `year=2024/month=01/data.parquet`,
/// but not `year=2024/month=01.parquet`: the latter is missing the month directory.
/// A `key=value` filename inside a complete partition path remains valid.
pub fn parse_partitions_for_path<'a, I>(
    table_path: &ListingTableUrl,
    file_path: &'a Path,
    table_partition_cols: I,
) -> Option<Vec<Cow<'a, str>>>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut subpath = table_path.strip_prefix(file_path)?.peekable();

    let mut part_values = vec![];
    for expected_partition in table_partition_cols {
        let part = subpath.next()?;
        // A partition value must come from a directory, never the filename.
        if subpath.peek().is_none() {
            debug!(
                "Ignoring file: file_path='{file_path}', table_path='{table_path}', missing partition directory '{expected_partition}'",
            );
            return None;
        }
        match part.split_once('=') {
            Some((name, val)) if name == expected_partition => {
                // Preserve the original value if percent-decoding produces invalid UTF-8.
                let decoded = percent_decode_str(val)
                    .decode_utf8()
                    .unwrap_or(Cow::Borrowed(val));
                part_values.push(decoded);
            }
            _ => {
                debug!(
                    "Ignoring file: file_path='{file_path}', table_path='{table_path}', part='{part}', partition_col='{expected_partition}'",
                );
                return None;
            }
        }
    }
    Some(part_values)
}
/// Describe a partition as a (path, depth, files) tuple for easier assertions
pub fn describe_partition(partition: &Partition) -> (&str, usize, Vec<&str>) {
    (
        partition.path.as_ref(),
        partition.depth,
        partition
            .files
            .as_ref()
            .map(|f| f.iter().map(|f| f.location.filename().unwrap()).collect())
            .unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use datafusion_common::config::HIVE_DEFAULT_PARTITION_NAME;
    use datafusion_datasource::file_groups::FileGroup;
    use std::ops::Not;

    use super::*;
    use datafusion_expr::{case, col};

    #[test]
    fn test_split_files() {
        let new_partitioned_file = |path: &str| PartitionedFile::new(path.to_owned(), 10);
        let files = FileGroup::new(vec![
            new_partitioned_file("a"),
            new_partitioned_file("b"),
            new_partitioned_file("c"),
            new_partitioned_file("d"),
            new_partitioned_file("e"),
        ]);

        let chunks = files.clone().split_files(1);
        assert_eq!(1, chunks.len());
        assert_eq!(5, chunks[0].len());

        let chunks = files.clone().split_files(2);
        assert_eq!(2, chunks.len());
        assert_eq!(3, chunks[0].len());
        assert_eq!(2, chunks[1].len());

        let chunks = files.clone().split_files(5);
        assert_eq!(5, chunks.len());
        assert_eq!(1, chunks[0].len());
        assert_eq!(1, chunks[1].len());
        assert_eq!(1, chunks[2].len());
        assert_eq!(1, chunks[3].len());
        assert_eq!(1, chunks[4].len());

        let chunks = files.clone().split_files(123);
        assert_eq!(5, chunks.len());
        assert_eq!(1, chunks[0].len());
        assert_eq!(1, chunks[1].len());
        assert_eq!(1, chunks[2].len());
        assert_eq!(1, chunks[3].len());
        assert_eq!(1, chunks[4].len());

        let empty_group = FileGroup::default();
        let chunks = empty_group.split_files(2);
        assert_eq!(0, chunks.len());
    }

    #[test]
    fn test_parse_partitions_for_path_with_too_few_directories() {
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/otherpartition=v2.csv"),
                vec!["mypartition", "otherpartition", "thirdpartition"]
            )
        );
    }

    #[test]
    fn test_parse_partitions_for_path() {
        assert_eq!(
            Some(vec![] as Vec<Cow<'_, str>>),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/file.csv"),
                vec![]
            )
        );
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/othertable").unwrap(),
                &Path::from("bucket/mytable/file.csv"),
                vec![]
            )
        );
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/file.csv"),
                vec!["mypartition"]
            )
        );
        assert_eq!(
            Some(vec![Cow::Borrowed("v1")]),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/file.csv"),
                vec!["mypartition"]
            )
        );
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1.csv"),
                vec!["mypartition"]
            )
        );
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/otherpartition=v2.csv"),
                vec!["mypartition", "otherpartition"]
            )
        );
        assert_eq!(
            Some(vec![Cow::Borrowed("v1")]),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/mypartition=ignored.csv"),
                vec!["mypartition"]
            )
        );
        for (path, column, expected) in [
            (
                "bucket/mytable/mypartition=v%2F1/file.csv",
                "mypartition",
                "v/1",
            ),
            (
                "bucket/mytable/name=John%20Doe/file.csv",
                "name",
                "John Doe",
            ),
            (
                "bucket/mytable/mypartition=test%20dir%2Ffile/file.csv",
                "mypartition",
                "test dir/file",
            ),
            (
                "bucket/mytable/mypartition=%C3%A9/file.csv",
                "mypartition",
                "é",
            ),
            (
                "bucket/mytable/mypartition=%FF/file.csv",
                "mypartition",
                "%FF",
            ),
        ] {
            assert_eq!(
                Some(vec![Cow::Borrowed(expected)]),
                parse_partitions_for_path(
                    &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                    &Path::parse(path).unwrap(),
                    vec![column]
                )
            );
        }
        assert_eq!(
            Some(vec![Cow::Borrowed("v1")]),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable/").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/file.csv"),
                vec!["mypartition"]
            )
        );
        // Only hive style partitioning supported for now:
        assert_eq!(
            None,
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/v1/file.csv"),
                vec!["mypartition"]
            )
        );
        assert_eq!(
            Some(vec![Cow::Borrowed("v1"), Cow::Borrowed("v2")]),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/otherpartition=v2/file.csv"),
                vec!["mypartition", "otherpartition"]
            )
        );
        assert_eq!(
            Some(vec![Cow::Borrowed("v1")]),
            parse_partitions_for_path(
                &ListingTableUrl::parse("file:///bucket/mytable").unwrap(),
                &Path::from("bucket/mytable/mypartition=v1/otherpartition=v2/file.csv"),
                vec!["mypartition"]
            )
        );
    }

    #[test]
    fn test_try_into_partitioned_file_valid_partition() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![("year_month".to_string(), DataType::Utf8)];
        let meta = ObjectMeta {
            location: Path::from("bucket/mytable/year_month=2024-01/data.parquet"),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let result = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap();
        assert!(result.is_some());
        let pf = result.unwrap();
        assert_eq!(pf.partition_values.len(), 1);
        assert_eq!(
            pf.partition_values[0],
            ScalarValue::Utf8(Some("2024-01".to_string()))
        );
    }

    #[test]
    fn test_try_into_partitioned_file_decodes_partition_value() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![("category".to_string(), DataType::Utf8)];
        let meta = ObjectMeta {
            location: Path::parse(
                "bucket/mytable/category=Electronics%2FComputers/data.parquet",
            )
            .unwrap(),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let result = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap();
        assert!(result.is_some());
        let pf = result.unwrap();
        assert_eq!(pf.partition_values.len(), 1);
        assert_eq!(
            pf.partition_values[0],
            ScalarValue::Utf8(Some("Electronics/Computers".to_string()))
        );
    }

    #[test]
    fn test_try_into_partitioned_file_null_partition() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        // A type the placeholder cannot be parsed as, which is how this used to fail.
        let partition_cols = vec![("day".to_string(), DataType::Date32)];
        let meta = ObjectMeta {
            location: Path::from(
                "bucket/mytable/day=__HIVE_DEFAULT_PARTITION__/data.parquet",
            ),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let pf = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap()
        .expect("file should be listed");

        assert_eq!(pf.partition_values, vec![ScalarValue::Date32(None)]);
    }

    #[test]
    fn test_try_into_partitioned_file_null_partition_name_not_matched() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![("category".to_string(), DataType::Utf8)];
        let meta = ObjectMeta {
            location: Path::from(
                "bucket/mytable/category=__HIVE_DEFAULT_PARTITION__/data.parquet",
            ),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        // The empty name turns the mapping off, leaving the directory name as the value.
        let pf = try_into_partitioned_file(meta, &partition_cols, &table_path, "", false)
            .unwrap()
            .expect("file should be listed");

        assert_eq!(
            pf.partition_values,
            vec![ScalarValue::Utf8(Some(
                "__HIVE_DEFAULT_PARTITION__".to_string()
            ))]
        );
    }

    #[test]
    fn test_try_into_partitioned_file_root_file_skipped() {
        // File in root directory (not inside any partition path) should be
        // skipped — this is the case where a stale file exists from before
        // hive partitioning was added.
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![("year_month".to_string(), DataType::Utf8)];
        let meta = ObjectMeta {
            location: Path::from("bucket/mytable/data.parquet"),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let result = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap();
        assert!(
            result.is_none(),
            "Files outside partition structure should be skipped"
        );
    }

    #[test]
    fn test_try_into_partitioned_file_wrong_partition_name() {
        // File in a directory that doesn't match the expected partition column
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![("year_month".to_string(), DataType::Utf8)];
        let meta = ObjectMeta {
            location: Path::from("bucket/mytable/wrong_col=2024-01/data.parquet"),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let result = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap();
        assert!(
            result.is_none(),
            "Files with wrong partition column name should be skipped"
        );
    }

    #[test]
    fn test_try_into_partitioned_file_multiple_partitions() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![
            ("year".to_string(), DataType::Utf8),
            ("month".to_string(), DataType::Utf8),
        ];
        let meta = ObjectMeta {
            location: Path::from("bucket/mytable/year=2024/month=01/data.parquet"),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };

        let result = try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            false,
        )
        .unwrap();
        assert!(result.is_some());
        let pf = result.unwrap();
        assert_eq!(pf.partition_values.len(), 2);
        assert_eq!(
            pf.partition_values[0],
            ScalarValue::Utf8(Some("2024".to_string()))
        );
        assert_eq!(
            pf.partition_values[1],
            ScalarValue::Utf8(Some("01".to_string()))
        );
    }

    #[test]
    fn test_try_into_partitioned_file_partial_partition_skipped() {
        // File has first partition but not second — should be skipped
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols = vec![
            ("year".to_string(), DataType::Utf8),
            ("month".to_string(), DataType::Utf8),
        ];
        for filename in ["data.parquet", "month=02.parquet"] {
            let meta = ObjectMeta {
                location: Path::from(format!("bucket/mytable/year=2024/{filename}")),
                last_modified: chrono::Utc::now(),
                size: 100,
                e_tag: None,
                version: None,
            };

            let result = try_into_partitioned_file(
                meta,
                &partition_cols,
                &table_path,
                HIVE_DEFAULT_PARTITION_NAME,
                false,
            )
            .unwrap();
            assert!(
                result.is_none(),
                "A filename must not supply the missing month partition: {filename}"
            );
        }
    }

    fn strict_partitioned_file(
        location: &str,
        partition_cols: &[&str],
    ) -> Result<Option<PartitionedFile>> {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let partition_cols: Vec<_> = partition_cols
            .iter()
            .map(|name| (name.to_string(), DataType::Utf8))
            .collect();
        let meta = ObjectMeta {
            location: Path::from(location),
            last_modified: chrono::Utc::now(),
            size: 100,
            e_tag: None,
            version: None,
        };
        try_into_partitioned_file(
            meta,
            &partition_cols,
            &table_path,
            HIVE_DEFAULT_PARTITION_NAME,
            true,
        )
    }

    #[test]
    fn test_try_into_partitioned_file_strict_valid_partition() {
        let pf = strict_partitioned_file(
            "bucket/mytable/year=2024/month=01/data.parquet",
            &["year", "month"],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            pf.partition_values,
            vec![
                ScalarValue::Utf8(Some("2024".to_string())),
                ScalarValue::Utf8(Some("01".to_string()))
            ]
        );
    }

    #[test]
    fn test_try_into_partitioned_file_strict_errors_instead_of_skipping() {
        for (location, partition_cols, reason) in [
            (
                "bucket/mytable/data.parquet",
                &["year_month"][..],
                "it is not under a directory for partition column 'year_month'",
            ),
            (
                "bucket/mytable/wrong_col=2024-01/data.parquet",
                &["year_month"][..],
                "directory 'wrong_col=2024-01' does not match partition column 'year_month'",
            ),
            (
                "bucket/mytable/year=2024/data.parquet",
                &["year", "month"][..],
                "it is not under a directory for partition column 'month'",
            ),
            (
                "bucket/mytable/year=2024/month=02.parquet",
                &["year", "month"][..],
                "it is not under a directory for partition column 'month'",
            ),
            (
                "bucket/mytable/month=01/year=2024/data.parquet",
                &["year", "month"][..],
                "directory 'month=01' does not match partition column 'year'",
            ),
            (
                "bucket/mytable/year=2024/month=01/data.parquet",
                &["year"][..],
                "directory 'month=01' is not a declared partition column",
            ),
        ] {
            let err = strict_partitioned_file(location, partition_cols).unwrap_err();
            let message = err.to_string();
            assert!(message.contains(location), "{message}");
            assert!(message.contains(reason), "{message}");
            assert!(
                message.contains("datafusion.execution.listing_table_strict_partitions"),
                "{message}"
            );
        }
    }

    #[test]
    fn test_check_partition_directories() {
        let table_path = ListingTableUrl::parse("file:///bucket/mytable").unwrap();
        let year = [("year".to_string(), DataType::Utf8)];
        for (location, partition_cols, ok) in [
            ("bucket/mytable/data.parquet", &[][..], true),
            ("bucket/mytable/subdir/data.parquet", &[][..], true),
            ("bucket/mytable/year=2024/data.parquet", &[][..], false),
            ("bucket/mytable/year=2024/data.parquet", &year[..], true),
            ("bucket/mytable/month=01/data.parquet", &year[..], false),
            ("bucket/mytable/2024/data.parquet", &year[..], false),
            (
                "bucket/mytable/year=2024/subdir/data.parquet",
                &year[..],
                true,
            ),
            (
                "bucket/mytable/year=2024/month=01/data.parquet",
                &year[..],
                false,
            ),
            ("bucket/mytable/year=2024/a=b.parquet", &year[..], true),
        ] {
            let result = check_partition_directories(
                &table_path,
                &Path::from(location),
                partition_cols,
            );
            assert_eq!(result.is_ok(), ok, "{location}: {result:?}");
        }
    }

    #[test]
    fn test_expr_applicable_for_cols() {
        assert!(expr_applicable_for_cols(
            &["c1"],
            &Expr::eq(col("c1"), lit("value"))
        ));
        assert!(!expr_applicable_for_cols(
            &["c1"],
            &Expr::eq(col("c2"), lit("value"))
        ));
        assert!(!expr_applicable_for_cols(
            &["c1"],
            &Expr::eq(col("c1"), col("c2"))
        ));
        assert!(expr_applicable_for_cols(
            &["c1", "c2"],
            &Expr::eq(col("c1"), col("c2"))
        ));
        assert!(expr_applicable_for_cols(
            &["c1", "c2"],
            &(Expr::eq(col("c1"), col("c2").alias("c2_alias"))).not()
        ));
        assert!(expr_applicable_for_cols(
            &["c1", "c2"],
            &(case(col("c1"))
                .when(lit("v1"), lit(true))
                .otherwise(lit(false))
                .expect("valid case expr"))
        ));
        // static expression not relevant in this context but we
        // test it as an edge case anyway in case we want to generalize
        // this helper function
        assert!(expr_applicable_for_cols(&[], &lit(true)));
    }

    #[test]
    fn test_evaluate_partition_prefix() {
        let partitions = &[
            ("a".to_string(), DataType::Utf8),
            ("b".to_string(), DataType::Int16),
            ("c".to_string(), DataType::Boolean),
        ];

        assert_eq!(
            evaluate_partition_prefix(partitions, &[col("a").eq(lit("foo"))]),
            Some(Path::from("a=foo")),
        );

        assert_eq!(
            evaluate_partition_prefix(partitions, &[lit("foo").eq(col("a"))]),
            Some(Path::from("a=foo")),
        );

        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[col("a").eq(lit("Electronics/Computers"))],
            ),
            None,
        );

        assert_eq!(
            evaluate_partition_prefix(partitions, &[col("a").eq(lit("John Doe"))]),
            None,
        );

        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[col("a").eq(lit("foo")).and(col("b").eq(lit("John Doe")))],
            ),
            Some(Path::from("a=foo")),
        );

        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[col("a").eq(lit("foo")).and(col("b").eq(lit("bar")))],
            ),
            Some(Path::from("a=foo")),
        );

        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                // list of filters should be evaluated as AND
                &[col("a").eq(lit("foo")), col("b").eq(lit("bar")),],
            ),
            Some(Path::from("a=foo")),
        );

        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[col("a")
                    .eq(lit("foo"))
                    .and(col("b").eq(lit("1")))
                    .and(col("c").eq(lit("true")))],
            ),
            Some(Path::from("a=foo")),
        );

        // no prefix when filter is empty
        assert_eq!(evaluate_partition_prefix(partitions, &[]), None);

        // b=foo results in no prefix because a is not restricted
        assert_eq!(
            evaluate_partition_prefix(partitions, &[Expr::eq(col("b"), lit("foo"))]),
            None,
        );

        // a=foo and c=baz only results in preifx a=foo because b is not restricted
        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[col("a").eq(lit("foo")).and(col("c").eq(lit("baz")))],
            ),
            Some(Path::from("a=foo")),
        );

        // partition with multiple values results in no prefix
        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[Expr::and(col("a").eq(lit("foo")), col("a").eq(lit("bar")))],
            ),
            None,
        );

        // no prefix because partition a is not restricted to a single literal
        assert_eq!(
            evaluate_partition_prefix(
                partitions,
                &[Expr::or(col("a").eq(lit("foo")), col("a").eq(lit("bar")))],
            ),
            None,
        );
        assert_eq!(
            evaluate_partition_prefix(partitions, &[col("b").lt(lit(5))],),
            None,
        );
    }

    #[test]
    fn test_non_string_partition_prefixes_are_not_pruned_by_spelling() {
        for (data_type, value) in [
            (DataType::Date32, ScalarValue::Date32(Some(3))),
            (
                DataType::Date64,
                ScalarValue::Date64(Some(4 * 24 * 60 * 60 * 1000)),
            ),
            (DataType::Int32, ScalarValue::Int32(Some(1))),
            (DataType::Float64, ScalarValue::Float64(Some(1.0))),
            (
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                ScalarValue::TimestampMicrosecond(Some(0), None),
            ),
        ] {
            let partitions = &[("p".to_string(), data_type)];
            assert_eq!(
                evaluate_partition_prefix(
                    partitions,
                    &[col("p").eq(Expr::Literal(value, None))]
                ),
                None,
            );
        }
    }

    #[test]
    fn test_string_partition_prefixes() {
        for data_type in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        ] {
            let partitions = &[("a".to_string(), data_type)];
            assert_eq!(
                evaluate_partition_prefix(partitions, &[col("a").eq(lit("foo"))]),
                Some(Path::from("a=foo")),
            );
        }
    }
}
