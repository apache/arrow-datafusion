<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Upgrade Guide

For released versions, see [Past Upgrade Guides](#past-upgrade-guides).

## DataFusion 57.0.0

**Note:** DataFusion `57.0.0` has not been released yet. The information provided
in this section pertains to features and changes that have already been merged
to the main branch and are awaiting release in this version.

### Removed temporary aggregation migration flag

The `datafusion.execution.enable_migration_aggregate` flag and the old
aggregation implementation it selected have been removed ([#27743](https://github.com/apache/datafusion/pull/27743)). Remove
any explicit setting of the flag, including the
`ExecutionOptions::enable_migration_aggregate` Rust field. No replacement is
needed: the new implementation was already the default.

```sql
-- Remove statements like this one
SET datafusion.execution.enable_migration_aggregate = false;
```

### `ParquetSink`s created by `ParquetFormat` no longer retain written file metadata

The `ParquetSink`s that `ParquetFormat::create_writer_physical_plan` builds for
`COPY` and `INSERT` no longer keep the `ParquetMetaData` of the files they
write, so that memory does not grow with the number of files written
([#27027](https://github.com/apache/datafusion/pull/27027)). `ParquetSink::written()` is empty for those sinks. If you
downcast the sink of such a plan to call `written()`, construct the
`ParquetSink` yourself instead: a sink you construct retains the metadata unless
you call `ParquetSink::with_retain_written_metadata(false)`.

The setting is not part of the protobuf encoding, so a sink decoded with
`datafusion-proto` retains the metadata again.

### Range partitioning accepts equal split points

`datafusion_common::validate_range_split_points` and the logical and physical
`RangePartitioning` constructors now accept equal adjacent split points, which
describe empty partitions ([#27384](https://github.com/apache/datafusion/pull/27384)). Split points must be non-decreasing
under the supplied sort options, instead of strictly ordered.

Callers that relied on duplicate rejection must additionally reject adjacent
points that compare equal under those sort options.

### New field `dictionary_read_max_distinct_values` added to `ParquetOptions`

`ParquetOptions` has a new field, `dictionary_read_max_distinct_values`, which
caps the number of distinct values for which string and binary columns are read
as dictionaries ([#27500](https://github.com/apache/datafusion/pull/27500)). See
`datafusion.execution.parquet.dictionary_read_max_distinct_values` in the
[configuration settings](../../user-guide/configs.md) for details.

Exhaustive Rust and generated protobuf `ParquetOptions` literals must set the
field to `None` or use `..Default::default()`. The wire format is compatible.

```rust
# use datafusion::common::config::ParquetOptions;
let options = ParquetOptions {
    dictionary_read_max_distinct_values: None,
    ..Default::default()
};
```

### Substrait consumers use explicit scope context

Custom relation and expression callbacks on `SubstraitConsumer` take a final
`&SubstraitConsumerContext` argument, which replaces the push and pop scope
methods ([#26890](https://github.com/apache/datafusion/pull/26890)). Forward it when calling conversion helpers or consuming
child relations and expressions:

<!-- Not run as a doctest: `datafusion-substrait` is not a dependency of the `datafusion` crate, which runs the examples on this page -->

```rust,ignore
// Before
async fn consume_filter(&self, rel: &FilterRel) -> Result<LogicalPlan> {
    let input = self.consume_rel(rel.input.as_deref().unwrap()).await?;
    // ...
}

// After
async fn consume_filter(
    &self,
    rel: &FilterRel,
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let input = self.consume_rel(rel.input.as_deref().unwrap(), context).await?;
    // ...
}
```

- Remove implementations of `push_outer_schema`, `pop_outer_schema`,
  `get_outer_schema`, `push_lambda_parameters`, `pop_lambda_parameters`, and
  `lambda_variable`, and remove embedded `DefaultSubstraitLambdaConsumer` values.
- Resolve outer references and lambda parameters with the context's
  `get_outer_schema` and `lambda_variable` methods.
- To enter a scope, pass `context.with_outer_schema(...)` or
  `context.with_lambda_parameters(...)` to nested conversions. No pop operation
  is needed.
- For a new conversion started directly through a helper, pass
  `&SubstraitConsumerContext::default()`.
- Store custom scoped values with `context.with_extension(Arc::new(value))` and
  read them with `context.get_extension::<MyScope>()`.
- Update logical-plan snapshots if needed: generated lambda parameter names are
  local to lexical scopes, so sibling lambdas may reuse names.

### NULL results of set-monotonic aggregate UDFs

A UDAF that returns `SetMonotonicity::Increasing` or `Decreasing` must return a
non-NULL result once it has seen a non-NULL input, and must not go back to NULL
as more inputs are added, because window ordering inference now relies on this
([#27439](https://github.com/apache/datafusion/pull/27439)). See `SetMonotonicity` for details.

`AggregateFunctionExpr::get_result_ordering` now describes an ever-expanding
frame with `NULLS FIRST`.

### `GroupClusteringMode::Full` no longer implies sorted input

`AggregateExec` can now select `GroupClusteringMode::Full` when the input is
grouped by the complete `GROUP BY` tuple (contiguous within each partition) but
not sorted ([#24497](https://github.com/apache/datafusion/pull/24497)).

Code that used `group_clustering_mode() == GroupClusteringMode::Full` to infer
sorted input or output should use `properties().output_ordering()` on the input
or aggregate plan, respectively.

### `datafusion-spark` moved to its own repository

The `datafusion-spark` crate is now developed and released in
[apache/datafusion-spark](https://github.com/apache/datafusion-spark), starting
with `57.0.0` ([#27337](https://github.com/apache/datafusion/pull/27337)). The crate name is unchanged.

`datafusion-cli` no longer has a `--spark` flag. The Spark SQL dialect is still
available without the Spark function library:

```sql
SET datafusion.sql_parser.dialect = 'spark';
```

### `SparkOptions`, `MapKeyDedupPolicy`, and `ConfigOptions::spark` removed

`SparkOptions` and `MapKeyDedupPolicy` have been removed from
`datafusion_common::config`, along with the `ConfigOptions::spark` field and the
built-in `datafusion.spark.map_key_dedup_policy` key ([#27371](https://github.com/apache/datafusion/pull/27371)). The
[datafusion-spark](https://github.com/apache/datafusion-spark) extension now
defines `SparkOptions` as a `ConfigExtension` with the prefix `spark`.

`SessionStateBuilder::with_spark_features()` registers the extension. To
register it manually, use
`SessionConfig::with_option_extension(SparkOptions::default())`. Once
registered, use the new key:

```sql
SET spark.map_key_dedup_policy = 'LAST_WIN';
```

### `ParquetFileReaderFactory` adds `Any` as a supertrait

The `ParquetFileReaderFactory` trait now has `Any` as a supertrait, so that a
`dyn ParquetFileReaderFactory` can be downcast to a concrete factory type
([#26635](https://github.com/apache/datafusion/pull/26635)):

```diff
- pub trait ParquetFileReaderFactory: Debug + Send + Sync + 'static
+ pub trait ParquetFileReaderFactory: Any + Debug + Send + Sync
```

The trait already required `'static`, which `Any` implies, so existing
implementations need no changes.

### `COPY TO` ordering

`COPY TO` no longer guarantees preservation of its input's ordering. Add an
explicit `ORDER BY` when output order matters.

Previously, if `t` had an existing output ordering of `ORDER BY c1`, the `COPY TO`
statement could infer and maintain that order in the written file.

```txt
COPY (SELECT * FROM t) TO 'ordered.parquet';
```

Now, an explicit `ORDER BY c1` clause is required to preserve this behavior. In
this case, no extra sorting is needed during execution; this is a syntax change
that aligns with the SQL specification.

```txt
COPY (SELECT * FROM t ORDER BY c1) TO 'ordered.parquet';
```

### `PARTITIONED BY` column names are normalized like other identifiers

`PARTITIONED BY` column names in `COPY TO` and `CREATE EXTERNAL TABLE` are now
normalized the same way as other SQL identifiers ([#27808](https://github.com/apache/datafusion/pull/27808)): unquoted names
are lowercased when `datafusion.sql_parser.enable_ident_normalization` is
enabled (the default), and quoted names keep their exact spelling without the
quotes.

Quote partition column names that contain uppercase letters:

```sql
-- Before
CREATE EXTERNAL TABLE t STORED AS PARQUET PARTITIONED BY (Year) LOCATION 'data/';
-- After
CREATE EXTERNAL TABLE t STORED AS PARQUET PARTITIONED BY ("Year") LOCATION 'data/';
```

The Rust fields `CopyToStatement::partitioned_by` and
`CreateExternalTable::table_partition_cols` in `datafusion_sql::parser` changed
from `Vec<String>` to `Vec<Ident>`. Use `Ident::new("p")` to build an unquoted
name, or `Ident::with_quote('"', "P")` to build a quoted one.

### Deprecated `Expr::Wildcard` has been removed

`Expr::Wildcard`, deprecated since version 46.0.0, has been removed, including
from the Protobuf and Substrait serialization ([#27380](https://github.com/apache/datafusion/pull/27380)). For counting rows,
use `count_all()` or `count_all_window()`.

### Statistics must have one `ColumnStatistics` per schema field

Planning now fails with an error if an `ExecutionPlan` or `StatisticsProvider`
reports a different number of `Statistics::column_statistics` than its schema
has fields ([#25694](https://github.com/apache/datafusion/pull/25694)). Before, this could panic or return another column's
values.

Start from `Statistics::new_unknown`, or project a child's statistics with
`Statistics::project` if the plan changes its columns:

```rust
# use datafusion::arrow::datatypes::SchemaRef;
# use datafusion::common::{Statistics, stats::Precision};
# struct MyExec { schema: SchemaRef }
# impl MyExec {
# fn schema(&self) -> SchemaRef { self.schema.clone() }
# fn statistics(&self, num_rows: usize) -> Statistics {
let statistics = Statistics::new_unknown(&self.schema())
    .with_num_rows(Precision::Exact(num_rows));
# statistics
# }
# }
```

### Materialized CTE scans have a projection

The fields of `MaterializedCte` and `MaterializedCteScan` are now private, and
each scan has a `projection` that lists the columns of the CTE body it reads, so
that `OptimizeProjections` can remove the body columns that no scan reads
([#26274](https://github.com/apache/datafusion/pull/26274)). Replace the 56.0.0 API as follows:

| 56.0.0                                                                            | 57.0.0                                                            |
| --------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| Read a field of `MaterializedCte`                                                 | `id()`, `name()`, `body()`, `continuation()`                      |
| Read a field of `MaterializedCteScan`                                             | `id()`, `name()`, `schema()`                                      |
| `MaterializedCteId::next`, `MaterializedCteScan::new`, `MaterializedCte::try_new` | `MaterializedCteBuilder::new`, `scan`, `build`                    |
| `MaterializedCte::with_new_inputs`, struct update                                 | `map_continuation`, `map_body`, `coerce_inputs`, `map_inputs_mut` |

Build a node with `MaterializedCteBuilder`, which allocates the id that binds
the scans to the node:

```rust,ignore
let builder = MaterializedCteBuilder::new("c", body);
// One scan for each reference to the CTE.
let continuation = LogicalPlan::from(builder.scan());
let plan = LogicalPlan::from(builder.build(continuation)?);
```

A custom optimizer rule that changes the schema of the body of a
`MaterializedCte` must also change the `projection` of every scan of that CTE,
because a scan reads the columns of the body by position. Use
`MaterializedCte::coerce_inputs` or `MaterializedCte::prune_body_columns`, which
change the body and the scans together. See the documentation of the
`datafusion_expr::logical_plan::materialized_cte` module for details.

### Null-aware sort-merge joins add a protobuf field

The generated protobuf `SortMergeJoinExecNode` type has a new `null_aware`
field, added to support null-aware (`NOT IN`) sort-merge joins ([#26090](https://github.com/apache/datafusion/pull/26090)).
Exhaustive struct literals must initialize it; `false` preserves the previous
behavior:

<!-- Not run as a doctest: `datafusion-proto` is not a dependency of the `datafusion` crate, which runs the examples on this page -->

```rust,ignore
let node = SortMergeJoinExecNode {
    left,
    right,
    on,
    join_type,
    filter,
    sort_options,
    null_equality,
    projection,
    null_aware: false,
};
```

A 56.x reader ignores the field and executes a plain anti join, which can
return incorrect results for a null-aware plan. Upgrade all plan readers before
sending plans with `null_aware = true`.

### `CreateFunction` argument and return types are `FieldRef`s

`OperateFunctionArg::data_type` is replaced by `OperateFunctionArg::field`, and
`CreateFunction::return_type` by `CreateFunction::return_field` ([#27102](https://github.com/apache/datafusion/pull/27102)).
Both are now `FieldRef`s instead of `DataType`s, so that `CREATE FUNCTION` can
declare argument and return types that need field metadata, such as extension
types.

<!-- Not run as a doctest: the "Before" code uses fields that were removed and so does not compile -->

```rust,ignore
// Before
let arg_types: Vec<DataType> = args.iter().map(|a| a.data_type.clone()).collect();
let return_type: Option<DataType> = definition.return_type;
```

<!-- But can run the after -->

```rust
# use datafusion::arrow::datatypes::DataType;
# use datafusion::logical_expr::{CreateFunction, OperateFunctionArg};
# fn example(args: &[OperateFunctionArg], definition: CreateFunction) {
// After
let arg_types: Vec<DataType> = args.iter().map(|a| a.field.data_type().clone()).collect();
let return_type: Option<DataType> = definition
    .return_field
    .map(|field| field.data_type().clone());
# }
```

`CreateFunction::try_new` takes `Option<FieldRef>` for the return type.

### New `match_columns_by_header` field on CSV options

`datafusion_common::config::CsvOptions` and `datafusion::prelude::CsvReadOptions`
have a new public field, `match_columns_by_header`, which maps CSV file columns
to the table schema by header name instead of by position ([#27021](https://github.com/apache/datafusion/pull/27021)). The
protobuf messages `CsvOptions` and `CsvScanExecNode` gained the same field.

Code that constructs these structs with an exhaustive struct literal must add
the field or use `..Default::default()`. Builder methods are unaffected:

```rust
# use datafusion::prelude::CsvReadOptions;
// 56.0.0
let options = CsvReadOptions {
    has_header: true,
    ..Default::default()
};

// 57.0.0
let options = CsvReadOptions::new()
    .has_header(true)
    .match_columns_by_header(true);
```

### `DataFrame`s built from arrays derive field nullability from the data

`DataFrame::from_columns` and the `dataframe!` macro now mark a field as
nullable only when its array may contain nulls (`Array::is_nullable`), instead
of marking every field as nullable ([#26934](https://github.com/apache/datafusion/pull/26934)).

Row values are unchanged, but code that compares the resulting schema against a
hand-written one with `nullable: true` for every field needs to be updated.

### `CatalogProvider` and `SchemaProvider` lookup methods now return `Result`

The following methods now return `Result`, so that implementations backed by a
remote catalog can report a failed request ([#27644](https://github.com/apache/datafusion/pull/27644)):

| Trait             | Method           | 56.0.0                            | 57.0.0                                    |
| ----------------- | ---------------- | --------------------------------- | ----------------------------------------- |
| `CatalogProvider` | `schema_names()` | `Vec<String>`                     | `Result<Vec<String>>`                     |
| `CatalogProvider` | `schema()`       | `Option<Arc<dyn SchemaProvider>>` | `Result<Option<Arc<dyn SchemaProvider>>>` |
| `SchemaProvider`  | `table_names()`  | `Vec<String>`                     | `Result<Vec<String>>`                     |
| `SchemaProvider`  | `table_exist()`  | `bool`                            | `Result<bool>`                            |

Implementations that cannot fail can wrap their existing return value in `Ok`:

<!-- Not run as a doctest: the 56.0.0 code is a trait method with a signature that no longer exists -->

```rust,ignore
// 56.0.0
fn table_exist(&self, name: &str) -> bool {
    self.tables.contains_key(name)
}
```

```rust
# use datafusion::error::Result;
# use std::collections::HashMap;
# struct MySchema { tables: HashMap<String, ()> }
# impl MySchema {
// 57.0.0
fn table_exist(&self, name: &str) -> Result<bool> {
    Ok(self.tables.contains_key(name))
}
# }
```

Callers need to handle the error, typically with `?`:

<!-- Not run as a doctest: the 56.0.0 code does not compile now that the methods return `Result` -->

```rust,ignore
// 56.0.0
if let Some(schema) = catalog.schema("public") {
    for table in schema.table_names() { /* ... */ }
}
```

```rust
# use datafusion::catalog::CatalogProvider;
# use datafusion::error::Result;
# fn example(catalog: &dyn CatalogProvider) -> Result<()> {
// 57.0.0
if let Some(schema) = catalog.schema("public")? {
    for table in schema.table_names()? { /* ... */ }
}
# Ok(())
# }
```

The FFI wrappers (`FFI_CatalogProvider` and `FFI_SchemaProvider`) carry these
errors across the FFI boundary instead of dropping them.

### `DataSource`, `FileSource` and `DataSink` serialize only their own state

This change affects you if you serialize physical plans with `datafusion-proto`
and you have your own `DataSource`, `FileSource` or `DataSink` ([#26824](https://github.com/apache/datafusion/pull/26824)).
See [issue #27941](https://github.com/apache/datafusion/issues/27941) for the
use case and the design.

Replace each whole-plan hook with the hook for its level, and return only your
own state. DataFusion writes the wrappers
(`DataSourceExec`, `FileScanConfig`, `DataSinkExec`). A type that DataFusion
does not define uses the `extension` arm, which carries a name and an opaque
payload.

| Removed                                                    | Replacement                                                    |
| ---------------------------------------------------------- | -------------------------------------------------------------- |
| `DataSource::try_to_proto` → `PhysicalPlanNode`            | `DataSource::try_to_proto_source` → `DataSourceNode`           |
| `FileSource::try_to_proto(base, ctx)` → `PhysicalPlanNode` | `FileSource::try_to_proto_file_source(ctx)` → `FileSourceNode` |
| `DataSink::try_to_proto(exec, ctx)` → `PhysicalPlanNode`   | `DataSink::try_to_proto_sink(ctx)` → `DataSinkNode`            |

Before:

```rust,ignore
impl FileSource for MySource {
    fn try_to_proto(
        &self,
        base: &FileScanConfig,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<PhysicalPlanNode>> {
        let my_msg = MyScan {
            base_conf: Some(base.try_to_proto(ctx)?),
            predicate: self.encode_predicate(ctx)?,
        };
        Ok(Some(PhysicalPlanNode { /* a plan-level extension node */ }))
    }
}
```

After:

```rust,ignore
impl FileSource for MySource {
    fn try_to_proto_file_source(
        &self,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<FileSourceNode>> {
        Ok(Some(FileSourceNode {
            file_source_type: Some(FileSourceType::Extension(
                ExtensionFileSourceNode {
                    name: "my_source".into(),
                    payload: self.encode_predicate(ctx)?,
                },
            )),
        }))
    }
}
```

To decode the `extension` arm, implement
`datafusion_datasource::source::ExtensionDataSourceFromProto` (for a
`DataSource`) or `datafusion_datasource::file::ExtensionFileSourceFromProto`
(for a `FileSource`), and register it in the decoding session's
`ProtoDecoderRegistry`. The decoder receives the payload. A file source decoder
also receives the scan's `TableSchema`. DataFusion rebuilds `DataSourceExec`
and `FileScanConfig` around the decoded source.

```rust,ignore
impl ExtensionFileSourceFromProto for MySource {
    const NAME: &'static str = "my_crate.MySource";

    fn try_from_proto(
        payload: &[u8],
        table_schema: &TableSchema,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn FileSource>> {
        MySource::decode(payload, table_schema.clone(), ctx)
    }
}

let mut config = SessionConfig::new();
config.update_extension(MySource::register_proto)?;
```

To decode the `DataSink` `extension` arm, implement
`datafusion_datasource::sink::ExtensionDataSinkFromProto` and register it in
the decoding session's `ProtoDecoderRegistry`. DataFusion rebuilds
`DataSinkExec` around the decoded sink:

```rust,ignore
let mut config = SessionConfig::new();
config.update_extension(MySink::register_proto)?;
```

### Missing Parquet null counts from older parquet-rs writers mean zero again

DataFusion reads an omitted Parquet `null_count` as zero again, instead of
unknown as in 56.0.0, for files whose `created_by` names parquet-rs before
53.1.0 (including DataFusion before 42.1.0), because those writers omitted only
zero counts ([#27546](https://github.com/apache/datafusion/pull/27546)). No change is needed: optimizations that rely on null
counts, such as `IS NULL` row-group pruning, work again for these files. Files
from other writers keep the 56.0.0 behavior.

## Past Upgrade Guides

The upgrade guides for released versions can be found here:

- [DataFusion 56.0.0](https://datafusion.apache.org/versions/56.0.0/library-user-guide/upgrading/56.0.0.html)
- [DataFusion 55.0.0](https://datafusion.apache.org/versions/55.2.0/library-user-guide/upgrading/55.0.0.html)
- [DataFusion 54.0.0](https://datafusion.apache.org/versions/54.1.0/library-user-guide/upgrading/54.0.0.html)
- [DataFusion 53.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/53.0.0.html)
- [DataFusion 52.0.0](https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#datafusion-52-0-0)
- [DataFusion 51.0.0](https://datafusion.apache.org/versions/51.0.0/library-user-guide/upgrading.html#datafusion-51-0-0)
- [DataFusion 50.0.0](https://datafusion.apache.org/versions/50.0.0/library-user-guide/upgrading.html#datafusion-50-0-0)
- [DataFusion 49.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/49.0.0.html)
- [DataFusion 48.0.1](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.1.html)
- [DataFusion 48.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.0.html)
- [DataFusion 47.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/47.0.0.html)
- [DataFusion 46.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/46.0.0.html)
