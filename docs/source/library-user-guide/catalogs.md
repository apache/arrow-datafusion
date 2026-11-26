<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Catalogs, Schemas, and Tables

This section describes how to create and manage catalogs, schemas, and tables in DataFusion. For those wanting to dive into the code quickly please see the [example](https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/data_io/catalog.rs).

## General Concepts

Catalog providers, catalogs, schemas, and tables are organized in a hierarchy. A `CatalogProviderList` contains `CatalogProvider`s, a `CatalogProvider` contains `SchemaProviders` and a `SchemaProvider` contains `TableProvider`s.

DataFusion comes with a basic in memory catalog functionality in the [`catalog` module]. You can use these in memory implementations as is, or extend DataFusion with your own catalog implementations, for example based on local files or files on remote object storage.

DataFusion supports DDL queries (e.g. `CREATE TABLE`) using the catalog API described in this section. See the [TableProvider] section for information on DML queries (e.g. `INSERT INTO`).

[`catalog` module]: https://docs.rs/datafusion/latest/datafusion/catalog/index.html
[tableprovider]: ./custom-table-providers.md

Similarly to other concepts in DataFusion, you'll implement various traits to create your own catalogs, schemas, and tables. The following sections describe the traits you'll need to implement.

The `CatalogProviderList` trait has methods to register new catalogs, get a catalog by name and list all catalogs. The `CatalogProvider` trait has methods to set a schema to a name, get a schema by name, and list all schemas. The `SchemaProvider`, which can be registered with a `CatalogProvider`, has methods to set a table to a name, get a table by name, list all tables, deregister a table, and check for a table's existence. The `TableProvider` trait has methods to scan underlying data and use it in DataFusion. The `TableProvider` trait is covered in more detail [here](./custom-table-providers.md).

In the following example, we'll implement an in memory catalog, starting with the `SchemaProvider` trait as we need one to register with the `CatalogProvider`. Finally we will implement `CatalogProviderList` to register the `CatalogProvider`.

## Implementing `MemorySchemaProvider`

The `MemorySchemaProvider` is a simple implementation of the `SchemaProvider` trait. It stores state (i.e. tables) in a `DashMap`, which then underlies the `SchemaProvider` trait.

```rust
use std::sync::Arc;
use dashmap::DashMap;
use datafusion::catalog::{TableProvider, SchemaProvider};

#[derive(Debug)]
pub struct MemorySchemaProvider {
    tables: DashMap<String, Arc<dyn TableProvider>>,
}
```

`tables` is the key-value pair described above. The underlying state could also be another data structure or other storage mechanism such as a file or transactional database.

Then we implement the `SchemaProvider` trait for `MemorySchemaProvider`.

```rust
# use std::sync::Arc;
# use dashmap::DashMap;
# use datafusion::catalog::TableProvider;
#
# #[derive(Debug)]
# pub struct MemorySchemaProvider {
#     tables: DashMap<String, Arc<dyn TableProvider>>,
# }

use std::any::Any;
use datafusion::catalog::SchemaProvider;
use async_trait::async_trait;
use datafusion::common::{Result, exec_err};

#[async_trait]
impl SchemaProvider for MemorySchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.tables
            .iter()
            .map(|table| table.key().clone())
            .collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.get(name).map(|table| table.value().clone()))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.table_exist(name.as_str()) {
            return exec_err!(
                "The table {name} already exists"
            );
        }
        Ok(self.tables.insert(name, table))
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.remove(name).map(|(_, table)| table))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }
}
```

Without getting into a `CatalogProvider` implementation, we can create a `MemorySchemaProvider` and register `TableProvider`s with it.

```rust
# use std::sync::Arc;
# use dashmap::DashMap;
# use datafusion::catalog::TableProvider;
#
# #[derive(Debug)]
# pub struct MemorySchemaProvider {
#     tables: DashMap<String, Arc<dyn TableProvider>>,
# }
#
# use std::any::Any;
# use datafusion::catalog::SchemaProvider;
# use async_trait::async_trait;
# use datafusion::common::{Result, exec_err};
#
# #[async_trait]
# impl SchemaProvider for MemorySchemaProvider {
#     fn table_names(&self) -> Vec<String> {
#         self.tables
#             .iter()
#             .map(|table| table.key().clone())
#             .collect()
#     }
#
#     async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
#         Ok(self.tables.get(name).map(|table| table.value().clone()))
#     }
#
#     fn register_table(
#         &self,
#         name: String,
#         table: Arc<dyn TableProvider>,
#     ) -> Result<Option<Arc<dyn TableProvider>>> {
#         if self.table_exist(name.as_str()) {
#             return exec_err!(
#                 "The table {name} already exists"
#             );
#         }
#         Ok(self.tables.insert(name, table))
#     }
#
#     fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
#         Ok(self.tables.remove(name).map(|(_, table)| table))
#     }
#
#     fn table_exist(&self, name: &str) -> bool {
#         self.tables.contains_key(name)
#     }
# }

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use arrow::array::{self, Array, ArrayRef, Int32Array};

impl MemorySchemaProvider {
    /// Instantiates a new MemorySchemaProvider with an empty collection of tables.
    pub fn new() -> Self {
        Self {
            tables: DashMap::new(),
        }
    }
}

let schema_provider = Arc::new(MemorySchemaProvider::new());

let table_provider = {
    let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, true)]));
    let arr = Arc::new(Int32Array::from((1..=1).collect::<Vec<_>>()));
    let partitions = vec![vec![RecordBatch::try_new(schema.clone(), vec![arr as ArrayRef]).unwrap()]];
    Arc::new(MemTable::try_new(schema, partitions).unwrap())
};

schema_provider.register_table("users".to_string(), table_provider);

let table = schema_provider.table("users");
```

### Asynchronous `SchemaProvider`

It's often useful to fetch metadata about which tables are in a schema, from a remote source. For example, a schema provider could fetch metadata from a remote database. To support this, the `SchemaProvider` trait has an asynchronous `table` method.

The trait is roughly the same except for the `table` method, and the addition of the `#[async_trait]` attribute.

```rust
# use async_trait::async_trait;
# use std::sync::Arc;
# use datafusion::catalog::{TableProvider, SchemaProvider};
# use datafusion::common::Result;
#
# type OriginSchema = arrow::datatypes::Schema;
#
# #[derive(Debug)]
# struct Schema(OriginSchema);

#[async_trait]
impl SchemaProvider for Schema {
    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
#       todo!();
    }

#    fn table_names(&self) -> Vec<std::string::String> { todo!() }
#    fn table_exist(&self, _: &str) -> bool { todo!() }
}
```

### Table requests and time travel

A query can ask more of a table than its name. For example, time travel queries
such as `SELECT * FROM t VERSION AS OF 3` or
`SELECT * FROM t TIMESTAMP AS OF '2024-01-01'` read a table as it existed at an
earlier version or point in time. DataFusion collects what a query asks of a
table in a [`TableRequest`], and passes it to
`SchemaProvider::table_with_request`, so the catalog can return a table that
serves it.

A `TableRequest` holds at most one `TableRequestEntry` of each type.
DataFusion maps time travel clauses to a [`TimeTravel`] entry, which is one of:

- an `AsOfVersion`, holding any `ScalarValue` such as a snapshot id, a tag, a
  branch name or a commit hash, or
- an `AsOfTimestamp` in nanoseconds since the Unix epoch (UTC). It selects the
  latest state committed at or before that time, so a commit made exactly at
  that time is included.

The default implementation of `table_with_request` returns the table for an
empty request, and a "not implemented" error otherwise, so a catalog never
silently ignores a request. The schema of the table may differ between
versions, for example after the schema of the table evolved.

The returned provider reports what it reads from `TableProvider::read_identity`,
as a [`TableReadIdentity`]. This may differ from the request: a tag or a
timestamp typically resolves to a snapshot id. A provider that reads different
data than `SchemaProvider::table` would must report an identity, otherwise
scans of different versions of the table could be merged. The built-in
providers, such as `ListingTable` and `MemTable`, report the
identity set with `with_read_identity`:

```rust
# use async_trait::async_trait;
# use std::sync::Arc;
# use arrow::datatypes::DataType;
# use datafusion::catalog::{MemTable, TableProvider, SchemaProvider};
# use datafusion::common::{not_impl_err, Result, ScalarValue};
# use datafusion::logical_expr::{TableRequest, TimeTravel};
#
# #[derive(Debug)]
# struct Schema {}
#
# impl Schema {
#     fn snapshot(&self, _name: &str, _id: i64) -> Result<Option<MemTable>> { todo!() }
#     fn latest_snapshot_at(&self, _nanos: i64) -> Result<i64> { todo!() }
# }
#
#[async_trait]
impl SchemaProvider for Schema {
    async fn table_with_request(
        &self,
        name: &str,
        request: &TableRequest,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if request.is_empty() {
            return self.table(name).await;
        }
        let Some(time_travel) = request.get::<TimeTravel>() else {
            return not_impl_err!("Unsupported request for table '{name}': {request}");
        };
        // Resolve the requested state to a snapshot id
        let id = match time_travel {
            TimeTravel::AsOfVersion(value) => {
                i64::try_from(value.cast_to(&DataType::Int64)?)?
            }
            TimeTravel::AsOfTimestamp(nanos) => self.latest_snapshot_at(*nanos)?,
        };
        let Some(table) = self.snapshot(name, id)? else {
            return Ok(None);
        };
        // Report the snapshot that is read
        let identity = TimeTravel::AsOfVersion(ScalarValue::from(id));
        let table = table.with_read_identity(Some(Arc::new(identity)));
        Ok(Some(Arc::new(table)))
    }

#    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> { todo!() }
#    fn table_names(&self) -> Vec<std::string::String> { todo!() }
#    fn table_exist(&self, _: &str) -> bool { todo!() }
}
```

EXPLAIN shows the identity of the data that each table scan reads. Scans of the
same table with equal identities are assumed to read the same data, and
compare equal however it was requested:

```text
TableScan: t@3 projection=[id, name]
```

Providers returned by `SchemaProvider::table` may also report an identity, such
as the id of the current snapshot.

Time travel is built on extension points that are also available to other
crates:

- A `TableRequestPlanner`, registered with
  `SessionContext::register_table_request_planner`, adds entries to the request
  of a table from its SQL syntax, such as a table hint. DataFusion registers a
  `TimeTravelPlanner` for time travel clauses by default. Planners are applied
  in registration order, so a planner can also replace or remove the entries
  of the planners registered before it. Time travel syntax that no planner
  maps to an entry, such as Snowflake's `AT (OFFSET => ...)`, is currently
  ignored.
- A `TableRequestEntry` defined outside DataFusion can carry other requests,
  such as reading the changes between two versions.
- A `TableReadIdentity` defined outside DataFusion identifies other reads.
  Plans with such identities are serialized with
  `LogicalExtensionCodec::try_encode_read_identity` and
  `try_decode_read_identity`, and unparsed to SQL with
  `Dialect::read_identity_to_sql`.

[`tablerequest`]: https://docs.rs/datafusion/latest/datafusion/logical_expr/struct.TableRequest.html
[`timetravel`]: https://docs.rs/datafusion/latest/datafusion/logical_expr/enum.TimeTravel.html
[`tablereadidentity`]: https://docs.rs/datafusion/latest/datafusion/logical_expr/trait.TableReadIdentity.html

## Implementing `MemoryCatalogProvider`

As mentioned, the `CatalogProvider` can manage the schemas in a catalog, and the `MemoryCatalogProvider` is a simple implementation of the `CatalogProvider` trait. It stores schemas in a `DashMap`. With that the `CatalogProvider` trait can be implemented.

```rust
use std::any::Any;
use std::sync::Arc;
use dashmap::DashMap;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::Result;

#[derive(Debug)]
pub struct MemoryCatalogProvider {
    schemas: DashMap<String, Arc<dyn SchemaProvider>>,
}

impl CatalogProvider for MemoryCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.schemas.iter().map(|s| s.key().clone()).collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.get(name).map(|s| s.value().clone())
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.insert(name.into(), schema))
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        /// `cascade` is not used here, but can be used to control whether
        /// to delete all tables in the schema or not.
        if let Some(schema) = self.schema(name) {
            let (_, removed) = self.schemas.remove(name).unwrap();
            Ok(Some(removed))
        } else {
            Ok(None)
        }
    }
}
```

Again, this is fairly straightforward, as there's an underlying data structure to store the state, via key-value pairs. With that the `CatalogProviderList` trait can be implemented.

## Implementing `MemoryCatalogProviderList`

```rust

use std::any::Any;
use std::sync::Arc;
use dashmap::DashMap;
use datafusion::catalog::{CatalogProviderList, CatalogProvider};
use datafusion::common::Result;

#[derive(Debug)]
pub struct MemoryCatalogProviderList {
    /// Collection of catalogs containing schemas and ultimately TableProviders
    pub catalogs: DashMap<String, Arc<dyn CatalogProvider>>,
}

impl CatalogProviderList for MemoryCatalogProviderList {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.catalogs.insert(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.catalogs.iter().map(|c| c.key().clone()).collect()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        self.catalogs.get(name).map(|c| c.value().clone())
    }
}
```

Like other traits, it also maintains the mapping of the Catalog's name to the CatalogProvider.

## Catalog Provider Factories

The catalogs above are all registered programmatically, ahead of time,
before a query ever runs. Sometimes it is useful to let users attach a
catalog dynamically from SQL instead — for example, a catalog backed by a
remote catalog service such as an Iceberg REST catalog. This is exactly
analogous to how [`TableProviderFactory`] lets `CREATE EXTERNAL TABLE`
create a `TableProvider` "on the fly": `CatalogProviderFactory` lets
`CREATE EXTERNAL CATALOG ... STORED AS <catalog_type> ...` create a
`CatalogProvider` on the fly.

To support `CREATE EXTERNAL CATALOG`, implement `CatalogProviderFactory`:

```rust
use std::sync::Arc;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, CatalogProviderFactory, MemoryCatalogProvider, Session};
use datafusion::common::Result;
use datafusion::logical_expr::CreateExternalCatalog;

#[derive(Debug)]
struct MyCatalogProviderFactory {}

#[async_trait]
impl CatalogProviderFactory for MyCatalogProviderFactory {
    async fn create(
        &self,
        _state: &dyn Session,
        cmd: &CreateExternalCatalog,
    ) -> Result<Arc<dyn CatalogProvider>> {
        // `cmd.location` and `cmd.options` carry whatever was supplied in the
        // `LOCATION` and `OPTIONS` clauses of the SQL statement; a real
        // implementation would use them to connect to the remote catalog
        // service. This example just returns an empty in-memory catalog.
        Ok(Arc::new(MemoryCatalogProvider::new()))
    }
}
```

Then register it on the `SessionState`, keyed by the `STORED AS` value that
should resolve to it:

```rust,ignore
use datafusion::execution::session_state::SessionStateBuilder;

let state = SessionStateBuilder::new()
    .with_default_features()
    .with_catalog_factory("MY_CATALOG_TYPE".to_string(), Arc::new(MyCatalogProviderFactory {}))
    .build();
```

With the factory registered, users can attach and detach the catalog from
SQL:

```sql
CREATE EXTERNAL CATALOG my_catalog
STORED AS MY_CATALOG_TYPE
LOCATION 's3://bucket/warehouse'
OPTIONS ('warehouse' 'my_catalog');

DROP CATALOG my_catalog;
```

See [DDL: `CREATE EXTERNAL CATALOG`](../user-guide/sql/ddl.md#create-external-catalog)
for the full SQL syntax.

[`tableproviderfactory`]: https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProviderFactory.html

## Recap

To recap, you need to:

1. Implement the `TableProvider` trait to create a table provider, or use an existing one.
2. Implement the `SchemaProvider` trait to create a schema provider, or use an existing one.
3. Implement the `CatalogProvider` trait to create a catalog provider, or use an existing one.
4. Implement the `CatalogProviderList` trait to create a CatalogProviderList, or use an existing one.
