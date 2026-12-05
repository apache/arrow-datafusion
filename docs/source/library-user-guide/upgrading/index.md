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

### File caches include the object store URL

File listing, statistics, and Parquet metadata caches now include the registered
object store URL in their keys. This prevents identical paths in different buckets
from sharing cached results. Statistics and Parquet metadata validation requires matching size and
modification time, plus strong ETags when both metadata values provide them,
otherwise versions when both provide them. Weak HTTP ETags are treated
as missing. ETags remain opaque: differences such as quoted versus unquoted values
cause a cache miss.

`RuntimeEnv::register_object_store` and `deregister_object_store` invalidate
cached entries for that registry URL, including entries for named and anonymous
tables. Other stores retain their entries. Before changing a registration, finish
queries using that URL and discard plans or readers that retain the old store.
They can repopulate the shared caches after the registration changes. Direct changes to `RuntimeEnv::object_store_registry` bypass invalidation.

`FileFormat` inference signatures are unchanged. Formats can opt into a scoped
metadata cache through the default `with_file_metadata_cache` method. Parquet
inference without a configured scope reads fresh metadata.

**Migration guide:**

- `TableScopedPath` contains a `store_path: StoreScopedPath` field alongside its
  optional `table`, replacing the previous `path` field. Use
  `TableScopedPath::new(table, object_store_url, path)` to construct a key and
  `path()` to access its relative path. Store URLs are shared through `Arc`.
- `FileMetadataCache` uses `StoreScopedPath` instead of `object_store::path::Path`
  as its key. Construct keys with
  `datafusion_execution::cache::StoreScopedPath::new(object_store_url, path)`.
- `CachedParquetFileReaderFactory::new` now takes
  `(store, object_store_url, metadata_cache)`.
- `DFParquetMetadata::with_file_metadata_cache` and
  `ParquetFileReader::with_metadata_cache` take
  `Option<(Arc<FileMetadataCache>, Arc<ObjectStoreUrl>)>`. Use `Some((cache, url))`
  to enable scoped caching and `None` to disable it.

The CLI's `metadata_cache()`, `statistics_cache()`, and `list_files_cache()`
functions append an `object_store_url` column, preserving the existing column
positions. Their `path` columns remain relative to that store.

See [issue #25841](https://github.com/apache/datafusion/issues/25841) for details.

### Removed temporary aggregation migration flag

The `datafusion.execution.enable_migration_aggregate` flag provided a temporary
fallback during the aggregation refactor: setting it to `false` selected the old
implementation if users encountered a bug in the new one. As previously documented,
the flag and old implementation have now been removed after the 56.0.0 release.
See [tracking issue #25902](https://github.com/apache/datafusion/issues/25902) for
background.

Remove any explicit setting of this flag from your configuration, including any
use of the `ExecutionOptions::enable_migration_aggregate` Rust field. No replacement
is needed. The new implementation was already enabled by default, so default query
behavior is unchanged.

### `ParquetSink`s created by `ParquetFormat` no longer retain written file metadata

`ParquetSink` keeps the `ParquetMetaData` of every file it writes so that it can
be read back with `ParquetSink::written()`. That is unchanged for sinks you
construct yourself. Retention can now be turned off with
`ParquetSink::with_retain_written_metadata(false)`, and the sinks that
`ParquetFormat::create_writer_physical_plan` builds for `COPY` and `INSERT` do
so: nothing on that path reads the metadata, and keeping it made the memory of a
statement grow with the number of files written (see [#27026]). If you relied on
downcasting the sink of such a plan to call `written()`, construct the
`ParquetSink` yourself instead.

The retention setting is not part of the protobuf encoding of a `ParquetSink`.
A sink decoded with `datafusion-proto`, for example on a remote executor of a
distributed engine, is built with `ParquetSink::new` and retains metadata again,
even if the sink that was encoded had turned it off.

[#27026]: https://github.com/apache/datafusion/issues/27026

### Range partitioning accepts equal split points

`datafusion_common::validate_range_split_points` and the logical and physical
`RangePartitioning` constructors now accept equal adjacent split points.
Previously, split points had to be strictly ordered; they must now be
non-decreasing according to the supplied sort options. Equal adjacent split
points describe empty partitions. Keys equal to a repeated split point go to the
partition after its last occurrence.

Callers that relied on duplicate rejection must additionally reject adjacent
points that compare equal under those sort options.

### New field `dictionary_read_max_distinct_values` added to `ParquetOptions`

`ParquetOptions` gained `dictionary_read_max_distinct_values: Option<usize>`.
`Some(cap)` enables dictionary inference and promotes eligible top-level string
and binary columns only when every data page is dictionary encoded and
the per-file sum of row-group cardinality upper bounds is at most `cap`. Missing
NDVs use the non-null row count when available and otherwise use the row count.
The cap takes precedence over `enable_rle_to_dictionary`. It does not demote a
dictionary type declared by a file's embedded Arrow schema; a field that is
dictionary in one file and plain in another is still merged as plain.

Large row-group dictionaries can be slower because each output batch can retain
the whole dictionary. Benchmark representative data before setting a high cap.

Exhaustive Rust and generated protobuf `ParquetOptions` literals must add this
field as `None` or use `..Default::default()`. The wire format is compatible.

### Substrait consumers use explicit scope context

Add a final `&SubstraitConsumerContext` argument to custom relation and expression
callbacks on `SubstraitConsumer`. Forward it when calling conversion helpers or
consuming child relations and expressions.

Remove implementations of `push_outer_schema`, `pop_outer_schema`,
`get_outer_schema`, `push_lambda_parameters`, `pop_lambda_parameters`, and
`lambda_variable`, and remove embedded `DefaultSubstraitLambdaConsumer` values.
Use the context's `get_outer_schema` and `lambda_variable` methods to resolve
outer references and lambda parameters. To enter a scope, derive a child with
`context.with_outer_schema(...)` or `context.with_lambda_parameters(...)` and pass
it to nested conversions. No pop operation is needed; the parent stays unchanged.

`from_substrait_plan` and `from_substrait_plan_with_consumer` create the root
context. For a new conversion started directly through a helper, pass
`&SubstraitConsumerContext::default()`. Nested conversions must receive the current
context.

Custom scoped values can be stored with `context.with_extension(Arc::new(value))`
and retrieved with `context.get_extension::<MyScope>()`. Pass the returned child
context to nested conversions. Children inherit values; replacing a value leaves
parents and siblings unchanged. The values themselves are shared through `Arc`.

Update logical-plan snapshots if needed: generated lambda parameter names are
local to lexical scopes, so sibling lambdas may reuse names.

### NULL results of set-monotonic aggregate UDFs

A UDAF that returns `SetMonotonicity::Increasing` or `Decreasing` must return a
non-NULL result once it has seen a non-NULL input, and must not go back to NULL as
more inputs are added. Window ordering inference relies on this; see `SetMonotonicity`.

`AggregateFunctionExpr::get_result_ordering` now describes an ever-expanding
frame with `NULLS FIRST`. `PlainAggregateWindowExpr::add_equal_orderings` is
deprecated because it does not check the frame bounds or FILTER predicate;
inspect the window execution plan's equivalence properties instead.

### `GroupClusteringMode::Full` no longer implies sorted input

`AggregateExec` can now select `GroupClusteringMode::Full` when the input's
equivalence properties declare the complete `GROUP BY` tuple as grouped
(contiguous within each partition), even if the input is not sorted.

`Full` describes group contiguity only. Code that previously used
`group_clustering_mode() == GroupClusteringMode::Full` to infer sorted input or
output should use `properties().output_ordering()` on the input or aggregate
plan, respectively.

### `datafusion-spark` moved to its own repository

The `datafusion-spark` crate is now developed and released in
[apache/datafusion-spark](https://github.com/apache/datafusion-spark), starting
with `57.0.0`. The crate name is unchanged.

`datafusion-cli` no longer has a `--spark` flag. The Spark SQL dialect is still
available without the Spark function library:

```sql
SET datafusion.sql_parser.dialect = 'spark';
```

### `SparkOptions`, `MapKeyDedupPolicy`, and `ConfigOptions::spark` removed

`SparkOptions` and `MapKeyDedupPolicy` have been removed from
`datafusion_common::config`, along with the `ConfigOptions::spark` field and the
built-in `datafusion.spark.map_key_dedup_policy` key. The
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

To enable downcasting of `dyn ParquetFileReaderFactory` to concrete factory
types (via `is::<T>()` / `downcast_ref::<T>()`), the
`ParquetFileReaderFactory` trait now has `Any` as a supertrait:

```diff
- pub trait ParquetFileReaderFactory: Debug + Send + Sync + 'static
+ pub trait ParquetFileReaderFactory: Any + Debug + Send + Sync
```

The trait already required `'static`, which `Any` implies, so existing
implementations need no changes. `ParquetSource::parquet_file_reader_factory`
returns the trait object to downcast.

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
normalized the same way as other SQL identifiers. Unquoted names are lowercased
when `datafusion.sql_parser.enable_ident_normalization` is enabled (the default),
and quoted names keep their exact spelling without the quotes. Previously, a
quoted name such as `"'p'"` kept its quotes, so it did not match the column `'p'`,
and an unquoted name such as `P` was not lowercased. See
[#9714](https://github.com/apache/datafusion/issues/9714) for details.

Quote partition column names that contain uppercase letters, for example
`PARTITIONED BY ("Year")` for a `Year=2024/` directory layout, or
`COPY t TO ... PARTITIONED BY ("Year")` for a source column named `"Year"`.

The Rust fields `CopyToStatement::partitioned_by` and
`CreateExternalTable::table_partition_cols` in `datafusion_sql::parser` changed
from `Vec<String>` to `Vec<Ident>`. Use `Ident::new("p")` to build an unquoted
name, or `Ident::with_quote('"', "P")` to build a quoted one.

### Deprecated `Expr::Wildcard` has been removed

`Expr::Wildcard` has been deprecated since version 46.0.0, and has been removed.
For counting rows, use `count_all()` or `count_all_window()`.

It has also been removed from the Protobuf and Substrait based serialization.

### Statistics must have one `ColumnStatistics` per schema field

Planning now fails with an error if an `ExecutionPlan` or `StatisticsProvider`
reports a different number of `Statistics::column_statistics` than its schema
has fields. Before, this could panic or return another column's values.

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

`MaterializedCteScan` and `MaterializedCteScanExec` have a `projection`. It gives
the indexes of the columns of the CTE body that the scan outputs. `None` means all
the columns. `OptimizeProjections` uses it to remove from the body the columns
that no scan reads.

A custom optimizer rule that changes the schema of the body of a
`MaterializedCte` must also change the `projection` of every scan of that CTE,
because a scan reads the columns of the body by position. Use the methods of
`MaterializedCte` below, which change the body and the scans together.

The `schema` and `projection` fields of `MaterializedCteScan` are private, so
that the two always match. Read them with `MaterializedCteScan::schema` and
`MaterializedCteScan::projection`. Narrow a scan with
`MaterializedCteScan::with_projection`. To build a physical scan with a
projection, use `MaterializedCteScanExec::with_body_projection`. It returns an
error if the projection does not have one index for each column of the scan
schema.

The fields of `MaterializedCte` and `MaterializedCteScan`, which were public in
56.0.0, are private. Replace the 56.0.0 API as follows:

| 56.0.0                                                                            | 57.0.0                                         |
| --------------------------------------------------------------------------------- | ---------------------------------------------- |
| Read a field of `MaterializedCte`                                                 | `id()`, `name()`, `body()`, `continuation()`   |
| Read a field of `MaterializedCteScan`                                             | `id()`, `name()`, `schema()`                   |
| `MaterializedCteId::next`, `MaterializedCteScan::new`, `MaterializedCte::try_new` | `MaterializedCteBuilder::new`, `scan`, `build` |
| `MaterializedCte::with_new_inputs`, struct update                                 | A method in the table below                    |

`MaterializedCte::scans` and `MaterializedCteScan::find_in` do not change.

Build a node with
`MaterializedCteBuilder`, which allocates the id that binds the scans to the
node:

```rust,ignore
let builder = MaterializedCteBuilder::new("c", body);
// One scan for each reference to the CTE.
let continuation = LogicalPlan::from(builder.scan());
let plan = LogicalPlan::from(builder.build(continuation)?);
```

Use these methods to change a node:

| API                                   | What it does                                                                         |
| ------------------------------------- | ------------------------------------------------------------------------------------ |
| `MaterializedCte::map_continuation`   | Replaces the continuation with the result of a closure.                              |
| `MaterializedCte::map_body`           | Replaces the body with the result of a closure. The scans do not change.             |
| `MaterializedCte::coerce_inputs`      | Replaces the body, gives its new types to the scans, then replaces the continuation. |
| `MaterializedCte::prune_body_columns` | Removes the body columns that no scan reads. The scans read the new positions.       |
| `MaterializedCte::map_inputs_mut`     | Calls a closure that changes the body, then the continuation, in place.              |
| `renumber_materialized_ctes`          | Gives each `MaterializedCte` in a plan, and its scans, a new id.                     |

`map_continuation`, `map_body`, `coerce_inputs` and `prune_body_columns` check
that the scans have the names and types of the columns that they read from the
body. A new id does not change a schema.

`map_inputs_mut`, `LogicalPlan::with_new_exprs` and `TreeNode::map_children`
replace the inputs without this check. A bottom-up rule can change the body
when it visits a child, and repair the scans when it visits the
`MaterializedCte`. `LogicalPlan::check_invariants` checks the scans of every
`MaterializedCte`. The optimizer runs it after each rule in debug builds and
after all rules in release builds, so a rule that leaves the scans broken fails
with an error.

A rule that changes the body must keep the scans valid:

| Change to the body                             | What the scans need                                                                                                                                            |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Removes columns that no scan reads             | Nothing if the removed columns come after every read column. Otherwise, remove them with `prune_body_columns`, which remaps the positions that the scans read. |
| Reorders columns or removes a read column      | New positions. Rebuild the scans with `MaterializedCteBuilder`.                                                                                                |
| Changes the type of a column that a scan reads | New schemas. Use `coerce_inputs`.                                                                                                                              |

The closure of `coerce_inputs` runs on the body and then on the continuation.
After the scans get new types, the closure must recompute the schemas of the
continuation from its leaves, because the plans above a scan keep their old
schemas until it does.

### Null-aware sort-merge joins add a protobuf field

`SortMergeJoinExec` now supports null-aware (`NOT IN`) semantics for
uncorrelated, single-key `LeftAnti` joins without a join filter.
The existing seven-argument `SortMergeJoinExec::try_new` continues
to create a non-null-aware join. Enable null-aware semantics with
`.with_null_aware(true)?`:

```rust
# use std::sync::Arc;
# use datafusion::arrow::compute::SortOptions;
# use datafusion::arrow::datatypes::{DataType, Field, Schema};
# use datafusion::common::{JoinType, NullEquality};
# use datafusion::error::Result;
# use datafusion::physical_expr::expressions::Column;
# use datafusion::physical_plan::ExecutionPlan;
# use datafusion::physical_plan::empty::EmptyExec;
# use datafusion::physical_plan::joins::SortMergeJoinExec;
# use datafusion::physical_plan::joins::utils::JoinOn;
# fn main() -> Result<()> {
# let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
# let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
# let right: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
# let on: JoinOn = vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))];
let exec = SortMergeJoinExec::try_new(
    left,
    right,
    on,
    None,
    JoinType::LeftAnti,
    vec![SortOptions::new(false, true)], // ASC NULLS FIRST
    NullEquality::NullEqualsNothing,
)?
.with_null_aware(true)?;
# Ok(())
# }
```

Both inputs must have a single partition when executed.

The generated protobuf `SortMergeJoinExecNode` type has a new
`null_aware` field. Exhaustive struct literals must initialize it;
`false` preserves the previous behavior:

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

A binary protobuf payload without this field decodes with
`null_aware = false`. A 56.x reader ignores the field and executes a plain
anti join, which can return incorrect results for a null-aware plan. Upgrade
all plan readers before sending plans with `null_aware = true`.

### `aggregate_functional_dependencies` is deprecated

`aggregate_functional_dependencies` is deprecated; use
`aggregate_functional_dependencies_with_computed_inputs` instead. Its new
`computed_input_indices: &[Option<Vec<usize>>]` parameter lists, for each GROUP
BY expression, the input fields that a deterministic computed expression reads,
or is `None` for a column reference or a volatile expression. A computed
expression is determined by a key when every field it reads is, so the key
stays a key of the aggregate output. The deprecated function treats every
computed expression as not determined.

**Migration guide:**

```rust
# use datafusion::common::{
#     DFSchema, aggregate_functional_dependencies,
#     aggregate_functional_dependencies_with_computed_inputs,
# };
# let (input_schema, aggr_schema) = (&DFSchema::empty(), &DFSchema::empty());
# let group_by_input_indices: Vec<Option<usize>> = vec![];
# let computed_input_indices: Vec<Option<Vec<usize>>> = vec![];
// Before
# #[expect(deprecated)]
let deps = aggregate_functional_dependencies(input_schema, &group_by_input_indices, aggr_schema);

// After
let deps = aggregate_functional_dependencies_with_computed_inputs(
    input_schema,
    &group_by_input_indices,
    &computed_input_indices,
    aggr_schema,
);
```

See [issue #27112](https://github.com/apache/datafusion/issues/27112) for details.

### `CreateFunction` argument and return types are `FieldRef`s

`OperateFunctionArg::data_type` is replaced by `OperateFunctionArg::field`, and
`CreateFunction::return_type` by `CreateFunction::return_field`. Both are now
`FieldRef`s instead of `DataType`s, so `CREATE FUNCTION` can declare argument
and return types that need field metadata, such as extension types
(`CREATE FUNCTION f(id UUID) RETURNS UUID ...`). The argument field is named
after the argument, or `""` if the argument has no name. The return field has
the name `""`.

**Migration guide:**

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

See [issue #18235](https://github.com/apache/datafusion/issues/18235) for details.

### New `match_columns_by_header` field on CSV options

`datafusion_common::config::CsvOptions` and `datafusion::prelude::CsvReadOptions`
have a new public field, `match_columns_by_header`, which maps CSV file columns
to the table schema by header name instead of by position. The protobuf
messages `CsvOptions` and `CsvScanExecNode` gained the same field.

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

`DataFrame::from_columns` and the `dataframe!` macro used to mark every field
as nullable. They now mark a field as nullable only when its array may contain
nulls (`Array::is_nullable`); the new `DataFrame::from_arrays` follows the same
rule. Columns without nulls get a non-nullable schema, which lets the optimizer
simplify expressions such as `col IS NULL` on them.

Row values are unchanged, but schema inspection can differ: code that compares
the resulting schema against a hand-written one with `nullable: true` for
every field needs to be updated.

### `CatalogProvider` and `SchemaProvider` lookup methods now return `Result`

The following methods could not report errors, so implementations backed by a
remote catalog had to return an empty list, `None`, or `false` when a request
failed. That was indistinguishable from "no schemas", "schema not found", or
"table not found". They now return `Result`:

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
and you have your own `DataSource`, `FileSource` or `DataSink`. See
[issue #27941](https://github.com/apache/datafusion/issues/27941) for the use
case and the design.

**Migration guide:** replace each whole-plan hook with the hook for its level,
and return only your own state. DataFusion writes the wrappers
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

[Issue #27941](https://github.com/apache/datafusion/issues/27941) tracks the
decoder work.

### Missing Parquet null counts from older parquet-rs writers mean zero again

DataFusion 56.0.0 started treating an omitted Parquet `null_count` as unknown.
parquet-rs before 53.1.0, including DataFusion before 42.1.0, omitted only zero
counts, so DataFusion now reads a missing count as zero for files whose
`created_by` names one of those writers. `IS NULL` row-group pruning,
`COUNT(column)` from metadata, sort elimination and `NULLS FIRST` TopK pruning
return for these files without rewriting them. Files from other writers keep
the 56.0.0 behavior.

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
