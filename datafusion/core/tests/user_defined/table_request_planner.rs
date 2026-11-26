// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for the TableRequestPlanner extension point

use std::fmt::{self, Display, Formatter};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::memory::MemTable;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::prelude::*;
use datafusion_common::{Result, ScalarValue, TableReference, not_impl_err, plan_err};
use datafusion_expr::planner::{TableRequestContext, TableRequestPlanner};
use datafusion_expr::{TableReadIdentity, TableRequest, TableRequestEntry, TimeTravel};
use datafusion_sql::sqlparser::ast::{
    Expr as SQLExpr, FunctionArg, FunctionArgExpr, FunctionArguments, TableFactor,
    TableVersion,
};
use insta::assert_snapshot;

/// A schema with a single table `t`, which counts how often `t` is looked up
/// by name and with a request, and records the last request.
#[derive(Debug)]
pub(super) struct CountingSchema {
    table: Arc<dyn TableProvider>,
    /// Whether `table_with_request` is implemented, or returns "not
    /// implemented" like catalogs that predate it
    supports_requests: bool,
    pub(super) table_calls: AtomicUsize,
    pub(super) table_with_request_calls: AtomicUsize,
    pub(super) last_request: Mutex<Option<TableRequest>>,
}

#[async_trait]
impl SchemaProvider for CountingSchema {
    fn table_names(&self) -> Vec<String> {
        vec!["t".to_string()]
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.table_calls.fetch_add(1, Ordering::SeqCst);
        Ok((name == "t").then(|| Arc::clone(&self.table)))
    }

    async fn table_with_request(
        &self,
        name: &str,
        request: &TableRequest,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.table_with_request_calls.fetch_add(1, Ordering::SeqCst);
        *self.last_request.lock().unwrap() = Some(request.clone());
        if !self.supports_requests {
            return not_impl_err!("Table requests are not supported");
        }
        if name != "t" {
            return Ok(None);
        }
        // Read the requested state as is, and identify it. Other entries,
        // such as scan hints, do not change the data that is read.
        let identity: Option<Arc<dyn TableReadIdentity>> =
            if let Some(time_travel) = request.get::<TimeTravel>() {
                Some(Arc::new(time_travel.clone()))
            } else if let Some(version) = request.get::<HintedVersion>() {
                Some(Arc::new(version.clone()))
            } else {
                request
                    .get::<BeforeStatement>()
                    .map(|before| Arc::new(before.clone()) as _)
            };
        let table = MemTable::try_new(self.table.schema(), vec![vec![]])?
            .with_read_identity(identity);
        Ok(Some(Arc::new(table)))
    }

    fn table_exist(&self, name: &str) -> bool {
        name == "t"
    }
}

/// Registers a [`CountingSchema`] named `counting` in `ctx`, with a table
/// `t` that has the schema of table `unused`
pub(super) async fn register_counting_schema(
    ctx: &SessionContext,
    supports_requests: bool,
) -> Arc<CountingSchema> {
    let table = ctx.table_provider("unused").await.unwrap();
    let schema = Arc::new(CountingSchema {
        table,
        supports_requests,
        table_calls: AtomicUsize::new(0),
        table_with_request_calls: AtomicUsize::new(0),
        last_request: Mutex::new(None),
    });
    ctx.catalog("datafusion")
        .unwrap()
        .register_schema("counting", Arc::clone(&schema) as _)
        .unwrap();
    schema
}

/// Creates a SessionContext with a table `unused`, with an Int64 column `id`
/// and a Utf8 column `name`, and the given table request planners, which are
/// registered after the default ones
fn create_context(planners: Vec<Arc<dyn TableRequestPlanner>>) -> SessionContext {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("unused", Arc::new(table)).unwrap();
    for planner in planners {
        ctx.register_table_request_planner(planner).unwrap();
    }
    ctx
}

/// A version of a table given by a table hint, both as a request entry and
/// as a read identity
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HintedVersion(ScalarValue);

impl Display for HintedVersion {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl TableRequestEntry for HintedVersion {}

impl TableReadIdentity for HintedVersion {}

/// Example planner that reads a specific version of a table in the `counting`
/// schema, given by a table hint that is not an identifier, such as
/// `t WITH (1 + 1)`
#[derive(Debug)]
struct VersionHintPlanner;

impl TableRequestPlanner for VersionHintPlanner {
    fn plan_table_request(
        &self,
        table: &TableReference,
        relation: &TableFactor,
        context: &dyn TableRequestContext,
        request: &mut TableRequest,
    ) -> Result<()> {
        if table.schema() != Some("counting") {
            return Ok(());
        }
        let TableFactor::Table { with_hints, .. } = relation else {
            return Ok(());
        };
        if let Some(hint) = with_hints
            .iter()
            .find(|hint| !matches!(hint, SQLExpr::Identifier(_)))
        {
            let version = context.evaluate_const_expr(hint.clone())?;
            request.insert(HintedVersion(version));
        }
        Ok(())
    }
}

/// A request entry for the `NOLOCK` table hint, which changes how a table is
/// read, but not which data
#[derive(Debug, PartialEq, Eq, Hash)]
struct NoLock;

impl Display for NoLock {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "NOLOCK")
    }
}

impl TableRequestEntry for NoLock {}

/// Example planner that maps the `NOLOCK` table hint to a [`NoLock`] entry
#[derive(Debug)]
struct NoLockPlanner;

impl TableRequestPlanner for NoLockPlanner {
    fn plan_table_request(
        &self,
        _table: &TableReference,
        relation: &TableFactor,
        _context: &dyn TableRequestContext,
        request: &mut TableRequest,
    ) -> Result<()> {
        let TableFactor::Table { with_hints, .. } = relation else {
            return Ok(());
        };
        if with_hints.iter().any(|hint| {
            matches!(hint, SQLExpr::Identifier(i) if i.value.eq_ignore_ascii_case("NOLOCK"))
        }) {
            request.insert(NoLock);
        }
        Ok(())
    }
}

/// Example planner that removes the time travel entry of the default planner,
/// which handles the time travel clause, to read the table as returned by the
/// catalog instead
#[derive(Debug)]
struct IgnoreTimeTravelPlanner;

impl TableRequestPlanner for IgnoreTimeTravelPlanner {
    fn plan_table_request(
        &self,
        _table: &TableReference,
        _relation: &TableFactor,
        _context: &dyn TableRequestContext,
        request: &mut TableRequest,
    ) -> Result<()> {
        request.remove::<TimeTravel>();
        Ok(())
    }
}

/// The state of a table before a statement was executed, both as a request
/// entry and as a read identity
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BeforeStatement(String);

impl Display for BeforeStatement {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "before statement {:?}", self.0)
    }
}

impl TableRequestEntry for BeforeStatement {}

impl TableReadIdentity for BeforeStatement {}

/// Example planner that maps Snowflake's `BEFORE (STATEMENT => <id>)` clause,
/// which DataFusion does not support, to a [`BeforeStatement`] entry
#[derive(Debug)]
struct BeforeStatementPlanner;

impl TableRequestPlanner for BeforeStatementPlanner {
    fn plan_table_request(
        &self,
        _table: &TableReference,
        relation: &TableFactor,
        context: &dyn TableRequestContext,
        request: &mut TableRequest,
    ) -> Result<()> {
        let TableFactor::Table {
            version: Some(TableVersion::Function(SQLExpr::Function(func))),
            ..
        } = relation
        else {
            return Ok(());
        };
        let FunctionArguments::List(list) = &func.args else {
            return Ok(());
        };
        let [
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(statement),
                ..
            },
        ] = list.args.as_slice()
        else {
            return Ok(());
        };
        if !func.name.to_string().eq_ignore_ascii_case("BEFORE")
            || !name.value.eq_ignore_ascii_case("STATEMENT")
        {
            return Ok(());
        }
        let statement = context.evaluate_const_expr(statement.clone())?;
        let Some(Some(statement)) = statement.try_as_str() else {
            return plan_err!("The statement must be a string: {relation}");
        };
        request.insert(BeforeStatement(statement.to_string()));
        Ok(())
    }
}

// A TableRequestPlanner can add an entry for the table hints of a table,
// which the catalog receives to look up the table, and reports as the
// identity of the data it reads
#[tokio::test]
async fn planner_adds_entry_from_hint() {
    let ctx = create_context(vec![Arc::new(VersionHintPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'MsSQL'")
        .await
        .unwrap();
    let schema = register_counting_schema(&ctx, true).await;

    let plan = ctx
        .sql("SELECT * FROM counting.t WITH (1 + 1)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t@2
    ");
    assert_eq!(schema.table_with_request_calls.load(Ordering::SeqCst), 1);
    // Unlike for a `RelationPlanner`, the table is not also fetched by name
    assert_eq!(schema.table_calls.load(Ordering::SeqCst), 0);

    // The planner only handles tables in the `counting` schema, so the
    // hint of other tables is ignored
    let plan = ctx
        .sql("SELECT * FROM unused WITH (1 + 1)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: unused.id, unused.name
      TableScan: unused
    ");

    // References to CTEs are read without a request, so the planner is not
    // asked for one
    let plan = ctx
        .sql("WITH c AS (SELECT 1 AS id) SELECT * FROM c WITH (1 + 1)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: c.id
      SubqueryAlias: c
        Projection: Int64(1) AS id
          EmptyRelation: rows=1
    ");

    // Also not in prepared statements, where evaluating `now()` for a
    // request would otherwise be rejected
    ctx.sql("PREPARE p AS WITH c AS (SELECT 1 AS id) SELECT * FROM c WITH (now())")
        .await
        .unwrap();
}

// The entries of all planners are combined into one request. The provider
// decides what it reads: it identifies the hinted version, while `NOLOCK`
// does not change which data is read.
#[tokio::test]
async fn planners_combine_entries() {
    let ctx = create_context(vec![Arc::new(VersionHintPlanner), Arc::new(NoLockPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'MsSQL'")
        .await
        .unwrap();
    let schema = register_counting_schema(&ctx, true).await;

    let plan = ctx
        .sql("SELECT * FROM counting.t WITH (2, NOLOCK)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t@2
    ");
    let request = schema.last_request.lock().unwrap().clone().unwrap();
    assert_snapshot!(request, @"2, NOLOCK");

    let plan = ctx
        .sql("SELECT * FROM counting.t WITH (NOLOCK)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t
    ");

    // A catalog that does not support requests rejects them, rather than
    // ignoring them
    let ctx = create_context(vec![Arc::new(NoLockPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'MsSQL'")
        .await
        .unwrap();
    register_counting_schema(&ctx, false).await;
    let error = ctx
        .sql("SELECT * FROM counting.t WITH (NOLOCK)")
        .await
        .expect_err("table requests should not be supported");
    assert_snapshot!(error.strip_backtrace(), @"This feature is not implemented: Table requests are not supported");
}

// A TableRequestPlanner can add an entry for a time travel clause that
// DataFusion does not support itself
#[tokio::test]
async fn planner_adds_entry_from_time_travel_clause() {
    let ctx = create_context(vec![Arc::new(BeforeStatementPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'Snowflake'")
        .await
        .unwrap();
    let schema = register_counting_schema(&ctx, true).await;

    let plan = ctx
        .sql("SELECT * FROM counting.t BEFORE (STATEMENT => 'q1')")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r#"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t@before statement "q1"
    "#);
    assert_eq!(schema.table_with_request_calls.load(Ordering::SeqCst), 1);
}

// The time travel entry of the default planner combines with the entries of
// other planners
#[tokio::test]
async fn time_travel_combines_with_other_entries() {
    let ctx = create_context(vec![Arc::new(NoLockPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'MsSQL'")
        .await
        .unwrap();
    let schema = register_counting_schema(&ctx, true).await;

    let plan = ctx
        .sql("SELECT * FROM counting.t FOR SYSTEM_TIME AS OF '2024-01-01' WITH (NOLOCK)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t@2024-01-01T00:00:00Z
    ");
    let request = schema.last_request.lock().unwrap().clone().unwrap();
    assert_snapshot!(request, @"2024-01-01T00:00:00Z, NOLOCK");
}

// Planners are applied in registration order, after the default ones, so a
// planner can remove the time travel entry of the default planner, to read
// the table as returned by the catalog
#[tokio::test]
async fn planner_ignores_time_travel() {
    let ctx = create_context(vec![Arc::new(IgnoreTimeTravelPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'MsSQL'")
        .await
        .unwrap();
    let schema = register_counting_schema(&ctx, true).await;

    let plan = ctx
        .sql("SELECT * FROM counting.t FOR SYSTEM_TIME AS OF '2024-01-01'")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_snapshot!(plan, @r"
    Projection: counting.t.id, counting.t.name
      TableScan: counting.t
    ");
    assert_eq!(schema.table_calls.load(Ordering::SeqCst), 1);
    assert_eq!(schema.table_with_request_calls.load(Ordering::SeqCst), 0);
}

// Time travel clauses are rejected where the table is not read through a
// table request, even if a planner would handle them: references to CTEs and
// the targets of DELETE and UPDATE statements
#[tokio::test]
async fn time_travel_clause_is_rejected_without_request() {
    let ctx = create_context(vec![Arc::new(BeforeStatementPlanner)]);
    ctx.sql("SET datafusion.sql_parser.dialect = 'Snowflake'")
        .await
        .unwrap();
    register_counting_schema(&ctx, true).await;

    let error = |sql: &'static str| {
        let ctx = ctx.clone();
        async move {
            ctx.sql(sql)
                .await
                .expect_err("the time travel clause should be rejected")
                .strip_backtrace()
        }
    };
    assert_snapshot!(
        error("WITH c AS (SELECT 1) SELECT * FROM c BEFORE (STATEMENT => 'q1')").await,
        @"Error during planning: Time travel is not supported for CTE 'c'"
    );
    assert_snapshot!(
        error("DELETE FROM counting.t BEFORE (STATEMENT => 'q1')").await,
        @"This feature is not implemented: DELETE target time travel clauses are not supported"
    );
    assert_snapshot!(
        error("UPDATE counting.t BEFORE (STATEMENT => 'q1') SET id = 1").await,
        @"This feature is not implemented: UPDATE target time travel clauses are not supported"
    );
}
