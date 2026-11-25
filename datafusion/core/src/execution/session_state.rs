// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`SessionState`]: information required to run queries in a session

use std::any::Any;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;

use crate::catalog::{
    CatalogProviderFactory, CatalogProviderList, SchemaProvider, TableProviderFactory,
};
use crate::datasource::file_format::FileFormatFactory;
#[cfg(feature = "sql")]
use crate::datasource::provider_as_source;
use crate::execution::SessionStateDefaults;
use crate::execution::context::{EmptySerializerRegistry, FunctionFactory, QueryPlanner};
use crate::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
#[cfg(feature = "sql")]
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_schema::FieldRef;
#[cfg(feature = "sql")]
use arrow_schema::{DataType, Schema};
use datafusion_catalog::MemoryCatalogProviderList;
use datafusion_catalog::information_schema::{
    INFORMATION_SCHEMA, InformationSchemaProvider,
};
use datafusion_catalog::{TableFunction, TableFunctionImpl};
#[cfg(feature = "sql")]
use datafusion_common::ScalarValue;
use datafusion_common::alias::AliasGenerator;
#[cfg(feature = "sql")]
use datafusion_common::config::Dialect;
use datafusion_common::config::{ConfigExtension, ConfigOptions, TableOptions};
use datafusion_common::display::{PlanType, StringifiedPlan, ToStringifiedPlan};
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{
    DFSchema, DataFusionError, ResolvedTableReference, TableReference, config_err,
    exec_err, plan_datafusion_err, plan_err,
};
use datafusion_execution::TaskContext;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_expr::TableRequest;
#[cfg(feature = "sql")]
use datafusion_expr::TableSource;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr_rewriter::FunctionRewrite;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::planner::ExprPlanner;
#[cfg(feature = "sql")]
use datafusion_expr::planner::{RelationPlanner, TableRequestPlanner, TypePlanner};
use datafusion_expr::registry::{
    ExtensionTypeRegistryRef, FunctionRegistry, MemoryExtensionTypeRegistry,
    SerializerRegistry,
};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    AggregateUDF, Explain, Expr, HigherOrderUDF, LogicalPlan, ScalarUDF, WindowUDF,
};
use datafusion_optimizer::simplify_expressions::ExprSimplifier;
use datafusion_optimizer::{
    Analyzer, AnalyzerRule, Optimizer, OptimizerConfig, OptimizerRule,
};
use datafusion_physical_expr::create_physical_expr;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::operator_statistics::StatisticsRegistry;
use datafusion_session::{
    CatalogProvider, PhysicalOptimizerContext, PhysicalOptimizerRule, Session,
};
#[cfg(feature = "sql")]
use datafusion_sql::{
    parser::{DFParserBuilder, Statement},
    planner::{ContextProvider, ParserOptions, PlannerContext, SqlToRel},
    resolve::ResolvedReference,
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use itertools::Itertools;
use log::{debug, info};
use object_store::ObjectStore;
#[cfg(feature = "sql")]
use sqlparser::{
    ast::{Expr as SQLExpr, ExprWithAlias as SQLExprWithAlias},
    dialect::dialect_from_str,
};
use url::Url;
use uuid::Uuid;

/// `SessionState` contains all the necessary state to plan and execute queries,
/// such as configuration, functions, and runtime environment. Please see the
/// documentation on [`SessionContext`] for more information.
///
///
/// # Example: `SessionState` from a [`SessionContext`]
///
/// ```
/// use datafusion::prelude::*;
/// let ctx = SessionContext::new();
/// let state = ctx.state();
/// ```
///
/// # Example: `SessionState` via [`SessionStateBuilder`]
///
/// You can also use [`SessionStateBuilder`] to build a `SessionState` object
/// directly:
///
/// ```
/// use datafusion::prelude::*;
/// # use datafusion::{error::Result, assert_batches_eq};
/// # use datafusion::execution::session_state::SessionStateBuilder;
/// # use datafusion_execution::runtime_env::RuntimeEnv;
/// # use std::sync::Arc;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let state = SessionStateBuilder::new()
///     .with_config(SessionConfig::new())
///     .with_runtime_env(Arc::new(RuntimeEnv::default()))
///     .with_default_features()
///     .build();
/// Ok(())
/// # }
/// ```
///
/// Note that there is no `Default` or `new()` for SessionState,
/// to avoid accidentally running queries or other operations without passing through
/// the [`SessionConfig`] or [`RuntimeEnv`]. See [`SessionStateBuilder`] and
/// [`SessionContext`].
///
/// [`SessionContext`]: crate::execution::context::SessionContext
#[derive(Clone)]
pub struct SessionState {
    /// The actual content of the session state. This makes copying [`SessionState`] cheap.
    inner: Arc<SessionStateInner>,
    /// Execution properties. This is not part of the content as it changes for every call to
    /// [`SessionContext::state`].
    ///
    /// [`SessionContext::state`]: crate::execution::context::SessionContext::state
    execution_props: ExecutionProps,
}

/// The part of the [`SessionState`] that tends to be relatively stable (i.e., doesn't change across
/// queries). As this is a relatively large struct, we should avoid deep copies, if possible.
#[derive(Clone)]
struct SessionStateInner {
    /// A unique UUID that identifies the session
    session_id: String,
    /// Responsible for analyzing and rewrite a logical plan before optimization
    analyzer: Analyzer,
    /// Provides support for customizing the SQL planner, e.g. to add support for custom operators like `->>` or `?`
    expr_planners: Vec<Arc<dyn ExprPlanner>>,
    #[cfg(feature = "sql")]
    relation_planners: Vec<Arc<dyn RelationPlanner>>,
    /// Determine what a SQL table factor asks of its table
    #[cfg(feature = "sql")]
    table_request_planners: Vec<Arc<dyn TableRequestPlanner>>,
    /// Provides support for customizing the SQL type planning
    #[cfg(feature = "sql")]
    type_planner: Option<Arc<dyn TypePlanner>>,
    /// Responsible for optimizing a logical plan
    optimizer: Optimizer,
    /// Responsible for optimizing a physical execution plan
    physical_optimizers: PhysicalOptimizer,
    /// Responsible for planning `LogicalPlan`s, and `ExecutionPlan`
    query_planner: Arc<dyn QueryPlanner + Send + Sync>,
    /// Collection of catalogs containing schemas and ultimately TableProviders
    catalog_list: Arc<dyn CatalogProviderList>,
    /// Table Functions
    table_functions: HashMap<String, Arc<TableFunction>>,
    /// Scalar functions that are registered with the context
    scalar_functions: HashMap<String, Arc<ScalarUDF>>,
    /// Higher order functions that are registered with the context
    higher_order_functions: HashMap<String, Arc<HigherOrderUDF>>,
    /// Aggregate functions registered in the context
    aggregate_functions: HashMap<String, Arc<AggregateUDF>>,
    /// Window functions registered in the context
    window_functions: HashMap<String, Arc<WindowUDF>>,
    /// Extension types registry for extensions.
    extension_types: ExtensionTypeRegistryRef,
    /// Deserializer registry for extensions.
    serializer_registry: Arc<dyn SerializerRegistry>,
    /// Holds registered external FileFormat implementations
    file_formats: HashMap<String, Arc<dyn FileFormatFactory>>,
    /// Session configuration
    config: SessionConfig,
    /// Table options
    table_options: TableOptions,
    /// TableProviderFactories for different file formats.
    ///
    /// Maps strings like "JSON" to an instance of  [`TableProviderFactory`]
    ///
    /// This is used to create [`TableProvider`] instances for the
    /// `CREATE EXTERNAL TABLE ... STORED AS <FORMAT>` for custom file
    /// formats other than those built into DataFusion
    ///
    /// [`TableProvider`]: crate::catalog::TableProvider
    table_factories: HashMap<String, Arc<dyn TableProviderFactory>>,
    /// CatalogProviderFactories for different catalog implementations.
    ///
    /// Maps strings like "ICEBERG" to an instance of [`CatalogProviderFactory`]
    ///
    /// This is used to create [`CatalogProvider`] instances for the
    /// `CREATE EXTERNAL CATALOG ... STORED AS <TYPE>` statement, for catalogs
    /// backed by an external implementation.
    ///
    /// [`CatalogProvider`]: crate::catalog::CatalogProvider
    catalog_factories: HashMap<String, Arc<dyn CatalogProviderFactory>>,
    /// Runtime environment
    runtime_env: Arc<RuntimeEnv>,
    /// [FunctionFactory] to support pluggable user defined function handler.
    ///
    /// It will be invoked on `CREATE FUNCTION` statements.
    /// thus, changing dialect o PostgreSql is required
    function_factory: Option<Arc<dyn FunctionFactory>>,
    cache_factory: Option<Arc<dyn CacheFactory>>,
    /// Optional statistics registry for pluggable statistics providers.
    ///
    /// When set, physical optimizer rules can use this registry to obtain
    /// enhanced statistics (e.g., NDV overrides, histograms) beyond what
    /// is available from `ExecutionPlan::partition_statistics()`.
    statistics_registry: Option<StatisticsRegistry>,
    /// Cache logical plans of prepared statements for later execution.
    /// Key is the prepared statement name.
    prepared_plans: HashMap<String, Arc<PreparedPlan>>,
}

impl PhysicalOptimizerContext for SessionState {
    fn config_options(&self) -> &ConfigOptions {
        self.config_options()
    }

    fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
        self.statistics_registry()
    }
}

impl Debug for SessionState {
    /// Prefer having short fields at the top and long vector fields near the end
    /// Group fields by
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug_struct = f.debug_struct("SessionState");
        let ret = debug_struct
            .field("session_id", &self.inner.session_id)
            .field("config", &self.inner.config)
            .field("runtime_env", &self.inner.runtime_env)
            .field("catalog_list", &self.inner.catalog_list)
            .field("serializer_registry", &self.inner.serializer_registry)
            .field("file_formats", &self.inner.file_formats)
            .field("execution_props", &self.execution_props)
            .field("table_options", &self.inner.table_options)
            .field("table_factories", &self.inner.table_factories)
            .field("catalog_factories", &self.inner.catalog_factories)
            .field("function_factory", &self.inner.function_factory)
            .field("cache_factory", &self.inner.cache_factory)
            .field("expr_planners", &self.inner.expr_planners);

        #[cfg(feature = "sql")]
        let ret = ret.field("relation_planners", &self.inner.relation_planners);
        #[cfg(feature = "sql")]
        let ret = ret.field("table_request_planners", &self.inner.table_request_planners);

        #[cfg(feature = "sql")]
        let ret = ret.field("type_planner", &self.inner.type_planner);

        ret.field("query_planners", &self.inner.query_planner)
            .field("analyzer", &self.inner.analyzer)
            .field("optimizer", &self.inner.optimizer)
            .field("physical_optimizers", &self.inner.physical_optimizers)
            .field("table_functions", &self.inner.table_functions)
            .field("scalar_functions", &self.inner.scalar_functions)
            .field("higher_order_functions", &self.inner.higher_order_functions)
            .field("aggregate_functions", &self.inner.aggregate_functions)
            .field("window_functions", &self.inner.window_functions)
            .field("prepared_plans", &self.inner.prepared_plans)
            .finish()
    }
}

#[async_trait]
impl Session for SessionState {
    fn session_id(&self) -> &str {
        self.session_id()
    }

    fn config(&self) -> &SessionConfig {
        self.config()
    }

    fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
        Arc::clone(self.catalog_list())
    }

    fn query_planner(&self) -> Arc<dyn QueryPlanner + Send + Sync> {
        // Disambiguate: `SessionState` has an inherent `query_planner` (returning
        // `&Arc<...>`) with the same name as this trait method. The qualified path
        // calls the inherent one; a bare `self.query_planner()` would recurse.
        Arc::clone(SessionState::query_planner(self))
    }

    fn optimize(&self, plan: &LogicalPlan) -> datafusion_common::Result<LogicalPlan> {
        SessionState::optimize(self, plan)
    }

    fn physical_optimizers(&self) -> &[Arc<dyn PhysicalOptimizerRule + Send + Sync>] {
        SessionState::physical_optimizers(self)
    }

    fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
        SessionState::statistics_registry(self)
    }

    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn create_physical_plan<'life0, 'life1, 'async_trait>(
        &'life0 self,
        logical_plan: &'life1 LogicalPlan,
    ) -> BoxFuture<'async_trait, datafusion_common::Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.create_physical_plan_boxed(logical_plan)
    }

    fn create_physical_expr(
        &self,
        expr: Expr,
        df_schema: &DFSchema,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        self.create_physical_expr(expr, df_schema)
    }

    fn scalar_functions(&self) -> &HashMap<String, Arc<ScalarUDF>> {
        &self.inner.scalar_functions
    }

    fn higher_order_functions(&self) -> &HashMap<String, Arc<HigherOrderUDF>> {
        &self.inner.higher_order_functions
    }

    fn aggregate_functions(&self) -> &HashMap<String, Arc<AggregateUDF>> {
        &self.inner.aggregate_functions
    }

    fn window_functions(&self) -> &HashMap<String, Arc<WindowUDF>> {
        &self.inner.window_functions
    }

    fn extension_type_registry(&self) -> &ExtensionTypeRegistryRef {
        &self.inner.extension_types
    }

    fn runtime_env(&self) -> &Arc<RuntimeEnv> {
        self.runtime_env()
    }

    fn execution_props(&self) -> &ExecutionProps {
        self.execution_props()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_options(&self) -> &TableOptions {
        self.table_options()
    }

    fn table_options_mut(&mut self) -> &mut TableOptions {
        self.table_options_mut()
    }

    fn task_ctx(&self) -> Arc<TaskContext> {
        self.task_ctx()
    }
}

impl SessionState {
    fn create_physical_plan_boxed<'a>(
        &'a self,
        logical_plan: &'a LogicalPlan,
    ) -> BoxFuture<'a, datafusion_common::Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(self.create_physical_plan_inner(logical_plan))
    }

    async fn create_physical_plan_inner(
        &self,
        logical_plan: &LogicalPlan,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        self.create_physical_plan(logical_plan).await
    }
}

impl SessionState {
    pub(crate) fn resolve_table_ref(
        &self,
        table_ref: impl Into<TableReference>,
    ) -> ResolvedTableReference {
        let catalog = &self.config_options().catalog;
        table_ref
            .into()
            .resolve(&catalog.default_catalog, &catalog.default_schema)
    }

    /// Retrieve the [`SchemaProvider`] for a specific [`TableReference`], if it
    /// exists.
    pub fn schema_for_ref(
        &self,
        table_ref: impl Into<TableReference>,
    ) -> datafusion_common::Result<Arc<dyn SchemaProvider>> {
        let resolved_ref = self.resolve_table_ref(table_ref);
        let catalog_name = resolved_ref.catalog.as_ref();

        // Special case handling for `information_schema`.
        if *resolved_ref.schema == *INFORMATION_SCHEMA
            && self.inner.config.information_schema()
        {
            // Resolve catalog to ensure it exists
            let _ = self.resolve_catalog(catalog_name)?;

            // Create the global information schema
            let information_schema_provider =
                InformationSchemaProvider::new(Arc::clone(self.catalog_list()))
                    .with_information_schema_enabled(true)
                    .with_table_functions(self.inner.table_functions.clone())
                    .with_extension_type_registry(Arc::clone(
                        &self.inner.extension_types,
                    ));

            // If partitioned information schema is enabled, restrict the information schema to
            // the containing catalog
            let information_schema_provider =
                if self.config().partition_information_schema() {
                    information_schema_provider
                        .with_catalog_filter(Some(catalog_name.to_string()))
                } else {
                    information_schema_provider
                };

            return Ok(Arc::new(information_schema_provider));
        }

        let catalog = self.resolve_catalog(catalog_name)?;
        let Some(schema) = catalog.schema(&resolved_ref.schema) else {
            return plan_err!("failed to resolve schema: {}", resolved_ref.schema);
        };

        Ok(schema)
    }

    fn resolve_catalog(
        &self,
        catalog_name: &str,
    ) -> Result<Arc<dyn CatalogProvider>, DataFusionError> {
        let catalog = self
            .inner
            .catalog_list
            .catalog(catalog_name)
            .ok_or_else(|| {
                plan_datafusion_err!("failed to resolve catalog: {catalog_name}")
            })?;
        Ok(catalog)
    }

    /// Add `analyzer_rule` to the end of the list of
    /// [`AnalyzerRule`]s used to rewrite queries.
    pub fn add_analyzer_rule(
        &mut self,
        analyzer_rule: Arc<dyn AnalyzerRule + Send + Sync>,
    ) -> &Self {
        Arc::make_mut(&mut self.inner)
            .analyzer
            .rules
            .push(analyzer_rule);
        self
    }

    // the add_optimizer_rule takes an owned reference
    // it should probably be renamed to `with_optimizer_rule` to follow builder style
    // and `add_optimizer_rule` that takes &mut self added instead of this
    pub(crate) fn append_optimizer_rule(
        &mut self,
        optimizer_rule: Arc<dyn OptimizerRule + Send + Sync>,
    ) {
        Arc::make_mut(&mut self.inner)
            .optimizer
            .rules
            .push(optimizer_rule);
    }

    /// Removes an optimizer rule by name, returning `true` if it existed.
    pub(crate) fn remove_optimizer_rule(&mut self, name: &str) -> bool {
        let optimizer = &mut Arc::make_mut(&mut self.inner).optimizer;
        let original_len = optimizer.rules.len();
        optimizer.rules.retain(|r| r.name() != name);
        optimizer.rules.len() < original_len
    }

    /// Registers a [`FunctionFactory`] to handle `CREATE FUNCTION` statements
    pub fn set_function_factory(&mut self, function_factory: Arc<dyn FunctionFactory>) {
        Arc::make_mut(&mut self.inner).function_factory = Some(function_factory);
    }

    /// Get the function factory
    pub fn function_factory(&self) -> Option<&Arc<dyn FunctionFactory>> {
        self.inner.function_factory.as_ref()
    }

    /// Register a [`CacheFactory`] for custom caching strategy
    pub fn set_cache_factory(&mut self, cache_factory: Arc<dyn CacheFactory>) {
        Arc::make_mut(&mut self.inner).cache_factory = Some(cache_factory);
    }

    /// Get the cache factory
    pub fn cache_factory(&self) -> Option<&Arc<dyn CacheFactory>> {
        self.inner.cache_factory.as_ref()
    }

    /// Get the table factories
    pub fn table_factories(&self) -> &HashMap<String, Arc<dyn TableProviderFactory>> {
        &self.inner.table_factories
    }

    /// Get the table factories mutably
    pub fn table_factories_mut(
        &mut self,
    ) -> &mut HashMap<String, Arc<dyn TableProviderFactory>> {
        &mut Arc::make_mut(&mut self.inner).table_factories
    }

    /// Get the catalog factories
    pub fn catalog_factories(&self) -> &HashMap<String, Arc<dyn CatalogProviderFactory>> {
        &self.inner.catalog_factories
    }

    /// Get the catalog factories mutably
    pub fn catalog_factories_mut(
        &mut self,
    ) -> &mut HashMap<String, Arc<dyn CatalogProviderFactory>> {
        &mut Arc::make_mut(&mut self.inner).catalog_factories
    }

    /// Parse an SQL string into an DataFusion specific AST
    /// [`Statement`]. See [`SessionContext::sql`] for running queries.
    ///
    /// [`SessionContext::sql`]: crate::execution::context::SessionContext::sql
    #[cfg(feature = "sql")]
    pub fn sql_to_statement(
        &self,
        sql: &str,
        dialect: &Dialect,
    ) -> datafusion_common::Result<Statement> {
        let dialect = dialect_from_str(dialect).ok_or_else(|| {
            plan_datafusion_err!(
                "Unsupported SQL dialect: {dialect}. Available dialects: {}.",
                Dialect::available()
            )
        })?;

        let recursion_limit = self.config().options().sql_parser.recursion_limit.get();

        let mut statements = DFParserBuilder::new(sql)
            .with_dialect(dialect.as_ref())
            .with_recursion_limit(recursion_limit)
            .build()?
            .parse_statements()?;

        if statements.len() > 1 {
            return datafusion_common::not_impl_err!(
                "The context currently only supports a single SQL statement"
            );
        }

        let statement = statements.pop_front().ok_or_else(|| {
            plan_datafusion_err!("No SQL statements were provided in the query string")
        })?;
        Ok(statement)
    }

    /// parse a sql string into a sqlparser-rs AST [`SQLExpr`].
    ///
    /// See [`Self::create_logical_expr`] for parsing sql to [`Expr`].
    #[cfg(feature = "sql")]
    pub fn sql_to_expr(
        &self,
        sql: &str,
        dialect: &Dialect,
    ) -> datafusion_common::Result<SQLExpr> {
        self.sql_to_expr_with_alias(sql, dialect).map(|x| x.expr)
    }

    /// parse a sql string into a sqlparser-rs AST [`SQLExprWithAlias`].
    ///
    /// See [`Self::create_logical_expr`] for parsing sql to [`Expr`].
    #[cfg(feature = "sql")]
    pub fn sql_to_expr_with_alias(
        &self,
        sql: &str,
        dialect: &Dialect,
    ) -> datafusion_common::Result<SQLExprWithAlias> {
        let dialect = dialect_from_str(dialect).ok_or_else(|| {
            plan_datafusion_err!(
                "Unsupported SQL dialect: {dialect}. Available dialects: {}.",
                Dialect::available()
            )
        })?;

        let recursion_limit = self.config().options().sql_parser.recursion_limit.get();
        let expr = DFParserBuilder::new(sql)
            .with_dialect(dialect.as_ref())
            .with_recursion_limit(recursion_limit)
            .build()?
            .parse_into_expr()?;

        Ok(expr)
    }

    /// Resolve all table references in the SQL statement. Does not include CTE references.
    ///
    /// See [`datafusion_sql::resolve::resolve_table_references`] for more information.
    ///
    /// [`datafusion_sql::resolve::resolve_table_references`]: datafusion_sql::resolve::resolve_table_references
    #[cfg(feature = "sql")]
    pub fn resolve_table_references(
        &self,
        statement: &Statement,
    ) -> datafusion_common::Result<Vec<TableReference>> {
        let enable_ident_normalization = self
            .config()
            .options()
            .sql_parser
            .enable_ident_normalization;
        let (table_refs, _) = datafusion_sql::resolve::resolve_table_references(
            statement,
            enable_ident_normalization,
        )?;
        Ok(table_refs)
    }

    /// Convert an AST Statement into a LogicalPlan
    #[cfg(feature = "sql")]
    pub async fn statement_to_plan(
        &self,
        statement: Statement,
    ) -> datafusion_common::Result<LogicalPlan> {
        let table_references = self.extract_table_references(&statement)?;

        let tables = self.prefetch_tables(table_references).await?;

        let provider = SessionContextProvider {
            state: self,
            tables,
        };
        let sql_to_rel = SqlToRel::new_with_options(&provider, self.get_parser_options());
        sql_to_rel.statement_to_plan(statement)
    }

    #[cfg(feature = "sql")]
    fn extract_table_references(
        &self,
        statement: &Statement,
    ) -> Result<Vec<(TableReference, TableRequest)>, DataFusionError> {
        let provider = SessionContextProvider {
            state: self,
            tables: HashMap::new(),
        };
        let sql_to_rel = SqlToRel::new_with_options(&provider, self.get_parser_options());

        let mut table_references = vec![];
        let handle_reference = |reference: ResolvedReference<'_>| {
            match reference {
                ResolvedReference::TableFactor(table, table_factor) => self
                    .add_table_request(
                        &sql_to_rel,
                        table,
                        table_factor,
                        &mut table_references,
                    ),
                ResolvedReference::Table(table) => {
                    table_references.push((table, TableRequest::new()))
                }
                // CTEs are not retrieved from the catalog. The tables their
                // bodies reference are reported separately.
                ResolvedReference::Cte(_) => {}
            }
            Ok(())
        };
        datafusion_sql::resolve::resolve_references(
            statement,
            self.config()
                .options()
                .sql_parser
                .enable_ident_normalization,
            handle_reference,
        )?;
        Ok(table_references)
    }

    /// Determines the [`TableRequest`] of `table_factor`, which references
    /// the table `reference`, ahead of planning, and adds the table to
    /// `tables`, so it can be fetched from the catalog.
    ///
    /// Table factors whose request cannot be determined are skipped: the SQL
    /// planner reports the same error, unless a [`RelationPlanner`] handles
    /// the table factor itself.
    #[cfg(feature = "sql")]
    fn add_table_request(
        &self,
        sql_to_rel: &SqlToRel<'_, SessionContextProvider<'_>>,
        reference: TableReference,
        table_factor: &sqlparser::ast::TableFactor,
        tables: &mut Vec<(TableReference, TableRequest)>,
    ) {
        // A `RelationPlanner` may handle a table factor with a request itself,
        // starting from the table retrieved by name, so also fetch that
        // table. Without relation planners, it would go unused.
        let has_relation_planners = !self.relation_planners().is_empty();
        match sql_to_rel.table_request(&reference, table_factor) {
            Ok(request) => {
                if has_relation_planners && !request.is_empty() {
                    tables.push((reference.clone(), TableRequest::new()));
                }
                tables.push((reference, request));
            }
            Err(_) if has_relation_planners => {
                tables.push((reference, TableRequest::new()))
            }
            Err(_) => {}
        }
    }

    #[cfg(feature = "sql")]
    async fn prefetch_tables(
        &self,
        table_references: Vec<(TableReference, TableRequest)>,
    ) -> datafusion_common::Result<
        HashMap<(ResolvedTableReference, TableRequest), TableSourceResult>,
    > {
        let mut tables = HashMap::with_capacity(table_references.len());
        for (reference, request) in table_references {
            let resolved = self.resolve_table_ref(reference);
            if let Entry::Vacant(v) = tables.entry((resolved, request)) {
                let (resolved, request) = v.key();
                let Ok(schema) = self.schema_for_ref(resolved.clone()) else {
                    continue;
                };
                // Errors for tables read by name fail the statement, as before
                // requests were introduced
                if request.is_empty() {
                    if let Some(table) = schema.table(&resolved.table).await? {
                        v.insert(Ok(provider_as_source(table)));
                    }
                    continue;
                }
                match schema.table_with_request(&resolved.table, request).await {
                    Ok(Some(table)) => {
                        v.insert(Ok(provider_as_source(table)));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        v.insert(Err(Arc::new(e)));
                    }
                }
            }
        }
        Ok(tables)
    }

    /// Evaluates a constant expression to a [`ScalarValue`].
    ///
    /// An expression is constant if it has the same value for every row of a
    /// query: it does not reference any columns or parameters, and does not
    /// call volatile functions such as `random()`. Deterministic functions
    /// and functions whose value is fixed for the duration of a query, such
    /// as `now()`, are allowed.
    ///
    /// The result may be a null value.
    ///
    /// # Errors
    ///
    /// Returns an error if the expression is not constant, such as when it
    /// references a column, or if evaluating it fails, such as for `1 / 0`.
    #[cfg(feature = "sql")]
    fn evaluate_const_expr(&self, expr: Expr) -> datafusion_common::Result<ScalarValue> {
        let schema = DFSchema::empty();
        let simplifier = self.expr_simplifier(&schema);
        let expr = self.coerce_and_rewrite(&simplifier, expr, &schema)?;
        match simplifier.simplify(expr)? {
            Expr::Literal(value, _) => Ok(value),
            expr => {
                // The simplifier leaves expressions that fail to evaluate, such
                // as `1 / 0`, unchanged. Evaluate it to report why.
                let batch = RecordBatch::try_new_with_options(
                    Arc::new(Schema::empty()),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(1)),
                )?;
                create_physical_expr(
                    &expr,
                    &schema,
                    self.execution_props(),
                    &PhysicalPlanningContext::default(),
                )?
                .evaluate(&batch)?;
                plan_err!("Expression must evaluate to a constant, got: {expr}")
            }
        }
    }

    /// Returns an [`ExprSimplifier`] for expressions over `df_schema`.
    fn expr_simplifier(&self, df_schema: &DFSchema) -> ExprSimplifier {
        let simplify_context = SimplifyContext::builder()
            .with_schema(Arc::new(df_schema.clone()))
            .with_config_options(Arc::clone(self.config_options()))
            .with_query_execution_start_time(
                self.execution_props().query_execution_start_time,
            )
            .build();
        ExprSimplifier::new(simplify_context)
    }

    /// Applies type coercion and this session's function rewrites to `expr`.
    fn coerce_and_rewrite(
        &self,
        simplifier: &ExprSimplifier,
        expr: Expr,
        df_schema: &DFSchema,
    ) -> datafusion_common::Result<Expr> {
        let config_options = self.config_options();
        // apply type coercion here to ensure types match
        let mut expr = simplifier.coerce(expr, df_schema)?;

        // rewrite Exprs to functions if necessary
        for rewrite in self.inner.analyzer.function_rewrites() {
            expr = expr
                .transform_up(|expr| rewrite.rewrite(expr, df_schema, config_options))?
                .data;
        }
        Ok(expr)
    }

    #[cfg(feature = "sql")]
    fn get_parser_options(&self) -> ParserOptions {
        let sql_parser_options = &self.config().options().sql_parser;

        ParserOptions {
            parse_float_as_decimal: sql_parser_options.parse_float_as_decimal,
            enable_ident_normalization: sql_parser_options.enable_ident_normalization,
            enable_options_value_normalization: sql_parser_options
                .enable_options_value_normalization,
            support_varchar_with_length: sql_parser_options.support_varchar_with_length,
            map_string_types_to_utf8view: sql_parser_options.map_string_types_to_utf8view,
            collect_spans: sql_parser_options.collect_spans,
            default_null_ordering: sql_parser_options
                .default_null_ordering
                .as_str()
                .into(),
        }
    }

    /// Creates a [`LogicalPlan`] from the provided SQL string. This
    /// interface will plan any SQL DataFusion supports, including DML
    /// like `CREATE TABLE`, and `COPY` (which can write to local
    /// files.
    ///
    /// See [`SessionContext::sql`] and
    /// [`SessionContext::sql_with_options`] for a higher-level
    /// interface that handles DDL and verification of allowed
    /// statements.
    ///
    /// [`SessionContext::sql`]: crate::execution::context::SessionContext::sql
    /// [`SessionContext::sql_with_options`]: crate::execution::context::SessionContext::sql_with_options
    #[cfg(feature = "sql")]
    pub async fn create_logical_plan(
        &self,
        sql: &str,
    ) -> datafusion_common::Result<LogicalPlan> {
        let dialect = self.config().options().sql_parser.dialect;
        let statement = self.sql_to_statement(sql, &dialect)?;
        let plan = self.statement_to_plan(statement).await?;
        Ok(plan)
    }

    /// Creates a datafusion style AST [`Expr`] from a SQL string.
    ///
    /// See example on  [SessionContext::parse_sql_expr](crate::execution::context::SessionContext::parse_sql_expr)
    #[cfg(feature = "sql")]
    pub fn create_logical_expr(
        &self,
        sql: &str,
        df_schema: &DFSchema,
    ) -> datafusion_common::Result<Expr> {
        let dialect = self.config().options().sql_parser.dialect;

        let sql_expr = self.sql_to_expr_with_alias(sql, &dialect)?;

        self.create_logical_expr_from_sql_expr(sql_expr, df_schema)
    }

    /// Creates a datafusion style AST [`Expr`] from a SQL expression.
    #[cfg(feature = "sql")]
    pub fn create_logical_expr_from_sql_expr(
        &self,
        sql_expr: SQLExprWithAlias,
        df_schema: &DFSchema,
    ) -> datafusion_common::Result<Expr> {
        let provider = SessionContextProvider {
            state: self,
            tables: HashMap::new(),
        };

        let query = SqlToRel::new_with_options(&provider, self.get_parser_options());
        query.sql_to_expr_with_alias(sql_expr, df_schema, &mut PlannerContext::new())
    }

    /// Returns the [`Analyzer`] for this session
    pub fn analyzer(&self) -> &Analyzer {
        &self.inner.analyzer
    }

    /// Returns the [`Optimizer`] for this session
    pub fn optimizer(&self) -> &Optimizer {
        &self.inner.optimizer
    }

    /// Returns the [`ExprPlanner`]s for this session
    pub fn expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        &self.inner.expr_planners
    }

    #[cfg(feature = "sql")]
    /// Returns the registered relation planners in priority order.
    pub fn relation_planners(&self) -> &[Arc<dyn RelationPlanner>] {
        &self.inner.relation_planners
    }

    #[cfg(feature = "sql")]
    /// Registers a [`RelationPlanner`] to customize SQL relation planning.
    ///
    /// Newly registered planners are given higher priority than existing ones.
    pub fn register_relation_planner(
        &mut self,
        planner: Arc<dyn RelationPlanner>,
    ) -> datafusion_common::Result<()> {
        Arc::make_mut(&mut self.inner)
            .relation_planners
            .insert(0, planner);
        Ok(())
    }

    #[cfg(feature = "sql")]
    /// Returns the registered table request planners, in the order they are
    /// applied.
    pub fn table_request_planners(&self) -> &[Arc<dyn TableRequestPlanner>] {
        &self.inner.table_request_planners
    }

    #[cfg(feature = "sql")]
    /// Registers a [`TableRequestPlanner`] to determine what a SQL table
    /// factor asks of its table.
    ///
    /// Planners are applied in registration order, so a newly registered
    /// planner can replace or remove the entries of existing ones.
    pub fn register_table_request_planner(
        &mut self,
        planner: Arc<dyn TableRequestPlanner>,
    ) -> datafusion_common::Result<()> {
        Arc::make_mut(&mut self.inner)
            .table_request_planners
            .push(planner);
        Ok(())
    }

    /// Returns the [`QueryPlanner`] for this session
    pub fn query_planner(&self) -> &Arc<dyn QueryPlanner + Send + Sync> {
        &self.inner.query_planner
    }

    /// Optimizes the logical plan by applying optimizer rules.
    pub fn optimize(&self, plan: &LogicalPlan) -> datafusion_common::Result<LogicalPlan> {
        if let LogicalPlan::Explain(e) = plan {
            let mut stringified_plans = e.stringified_plans.clone();

            // analyze & capture output of each rule
            let analyzer_result = self.inner.analyzer.execute_and_check(
                e.plan.as_ref().clone(),
                &self.options(),
                |analyzed_plan, analyzer| {
                    let analyzer_name = analyzer.name().to_string();
                    let plan_type = PlanType::AnalyzedLogicalPlan { analyzer_name };
                    stringified_plans.push(analyzed_plan.to_stringified(plan_type));
                },
            );
            let analyzed_plan = match analyzer_result {
                Ok(plan) => plan,
                Err(DataFusionError::Context(analyzer_name, err)) => {
                    let plan_type = PlanType::AnalyzedLogicalPlan { analyzer_name };
                    stringified_plans
                        .push(StringifiedPlan::new(plan_type, err.to_string()));

                    return Ok(LogicalPlan::Explain(Explain {
                        verbose: e.verbose,
                        plan: Arc::clone(&e.plan),
                        explain_format: e.explain_format.clone(),
                        stringified_plans,
                        schema: Arc::clone(&e.schema),
                        logical_optimization_succeeded: false,
                        show_statistics: e.show_statistics,
                    }));
                }
                Err(e) => return Err(e),
            };

            // to delineate the analyzer & optimizer phases in explain output
            stringified_plans
                .push(analyzed_plan.to_stringified(PlanType::FinalAnalyzedLogicalPlan));

            // optimize the child plan, capturing the output of each optimizer
            let optimized_plan = self.inner.optimizer.optimize(
                analyzed_plan,
                self,
                |optimized_plan, optimizer| {
                    let optimizer_name = optimizer.name().to_string();
                    let plan_type = PlanType::OptimizedLogicalPlan { optimizer_name };
                    stringified_plans.push(optimized_plan.to_stringified(plan_type));
                },
            );
            let (plan, logical_optimization_succeeded) = match optimized_plan {
                Ok(plan) => (Arc::new(plan), true),
                Err(DataFusionError::Context(optimizer_name, err)) => {
                    let plan_type = PlanType::OptimizedLogicalPlan { optimizer_name };
                    stringified_plans
                        .push(StringifiedPlan::new(plan_type, err.to_string()));
                    (Arc::clone(&e.plan), false)
                }
                Err(e) => return Err(e),
            };

            Ok(LogicalPlan::Explain(Explain {
                verbose: e.verbose,
                explain_format: e.explain_format.clone(),
                plan,
                stringified_plans,
                schema: Arc::clone(&e.schema),
                logical_optimization_succeeded,
                show_statistics: e.show_statistics,
            }))
        } else {
            let analyzed_plan = self.inner.analyzer.execute_and_check(
                plan.clone(),
                &self.options(),
                |_, _| {},
            )?;
            self.inner
                .optimizer
                .optimize(analyzed_plan, self, |_, _| {})
        }
    }

    /// Creates a physical [`ExecutionPlan`] plan from a [`LogicalPlan`].
    ///
    /// Note: this first calls [`Self::optimize`] on the provided
    /// plan.
    ///
    /// This function will error for [`LogicalPlan`]s such as catalog DDL like
    /// `CREATE TABLE`, which do not have corresponding physical plans and must
    /// be handled by another layer, typically [`SessionContext`].
    ///
    /// [`SessionContext`]: crate::execution::context::SessionContext
    pub async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let logical_plan = self.optimize(logical_plan)?;
        self.inner
            .query_planner
            .create_physical_plan(&logical_plan, self)
            .await
    }

    /// Create a [`PhysicalExpr`] from an [`Expr`] after applying type
    /// coercion, and function rewrites.
    ///
    /// Note: The expression is not [simplified] or otherwise optimized:
    /// `a = 1 + 2` will not be simplified to `a = 3` as this is a more involved process.
    /// See the [expr_api] example for how to simplify expressions.
    ///
    /// # See Also:
    /// * [`SessionContext::create_physical_expr`] for a higher-level API
    /// * [`create_physical_expr`] for a lower-level API
    ///
    /// [simplified]: datafusion_optimizer::simplify_expressions
    /// [expr_api]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/query_planning/expr_api.rs
    /// [`SessionContext::create_physical_expr`]: crate::execution::context::SessionContext::create_physical_expr
    pub fn create_physical_expr(
        &self,
        expr: Expr,
        df_schema: &DFSchema,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        let simplifier = self.expr_simplifier(df_schema);
        let expr = self.coerce_and_rewrite(&simplifier, expr, df_schema)?;
        create_physical_expr(
            &expr,
            df_schema,
            self.execution_props(),
            &PhysicalPlanningContext::default(),
        )
    }

    /// Return the session ID
    pub fn session_id(&self) -> &str {
        &self.inner.session_id
    }

    /// Return the runtime env
    pub fn runtime_env(&self) -> &Arc<RuntimeEnv> {
        &self.inner.runtime_env
    }

    /// Return the execution properties
    pub fn execution_props(&self) -> &ExecutionProps {
        &self.execution_props
    }

    /// Return mutable execution properties
    pub fn execution_props_mut(&mut self) -> &mut ExecutionProps {
        &mut self.execution_props
    }

    /// Return the [`SessionConfig`]
    pub fn config(&self) -> &SessionConfig {
        &self.inner.config
    }

    /// Return the mutable [`SessionConfig`].
    pub fn config_mut(&mut self) -> &mut SessionConfig {
        &mut Arc::make_mut(&mut self.inner).config
    }

    /// Return the logical optimizers
    pub fn optimizers(&self) -> &[Arc<dyn OptimizerRule + Send + Sync>] {
        &self.inner.optimizer.rules
    }

    /// Return the physical optimizers
    pub fn physical_optimizers(&self) -> &[Arc<dyn PhysicalOptimizerRule + Send + Sync>] {
        &self.inner.physical_optimizers.rules
    }

    /// return the configuration options
    pub fn config_options(&self) -> &Arc<ConfigOptions> {
        self.inner.config.options()
    }

    /// Returns the statistics registry if one is configured.
    ///
    /// The registry provides pluggable statistics providers for enhanced
    /// cardinality estimation (e.g., NDV overrides, histograms).
    pub fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
        self.inner.statistics_registry.as_ref()
    }

    /// Mark the start of the execution
    pub fn mark_start_execution(&mut self) {
        let config = Arc::clone(self.config().options());
        self.execution_props.mark_start_execution(config);
    }

    /// Return the table options
    pub fn table_options(&self) -> &TableOptions {
        &self.inner.table_options
    }

    /// return the TableOptions options with its extensions
    pub fn default_table_options(&self) -> TableOptions {
        Session::default_table_options(self)
    }

    /// Returns a mutable reference to [`TableOptions`]
    pub fn table_options_mut(&mut self) -> &mut TableOptions {
        &mut Arc::make_mut(&mut self.inner).table_options
    }

    /// Registers a [`ConfigExtension`] as a table option extension that can be
    /// referenced from SQL statements executed against this context.
    pub fn register_table_options_extension<T: ConfigExtension>(&mut self, extension: T) {
        Arc::make_mut(&mut self.inner)
            .table_options
            .extensions
            .insert(extension);
    }

    /// Adds or updates a [FileFormatFactory] which can be used with COPY TO or
    /// CREATE EXTERNAL TABLE statements for reading and writing files of custom
    /// formats.
    pub fn register_file_format(
        &mut self,
        file_format: Arc<dyn FileFormatFactory>,
        overwrite: bool,
    ) -> Result<(), DataFusionError> {
        let ext = file_format.get_ext().to_lowercase();
        match (
            Arc::make_mut(&mut self.inner)
                .file_formats
                .entry(ext.clone()),
            overwrite,
        ) {
            (Entry::Vacant(e), _) => {
                e.insert(file_format);
            }
            (Entry::Occupied(mut e), true) => {
                e.insert(file_format);
            }
            (Entry::Occupied(_), false) => {
                return config_err!(
                    "File type already registered for extension {ext}. Set overwrite to true to replace this extension."
                );
            }
        }
        Ok(())
    }

    /// Retrieves a [FileFormatFactory] based on file extension which has been registered
    /// via SessionContext::register_file_format. Extensions are not case sensitive.
    pub fn get_file_format_factory(
        &self,
        ext: &str,
    ) -> Option<Arc<dyn FileFormatFactory>> {
        self.inner.file_formats.get(&ext.to_lowercase()).cloned()
    }

    /// Get a new TaskContext to run in this session
    pub fn task_ctx(&self) -> Arc<TaskContext> {
        Arc::new(TaskContext::from(self))
    }

    /// Return catalog list
    pub fn catalog_list(&self) -> &Arc<dyn CatalogProviderList> {
        &self.inner.catalog_list
    }

    /// Set the catalog list
    pub fn register_catalog_list(&mut self, catalog_list: Arc<dyn CatalogProviderList>) {
        Arc::make_mut(&mut self.inner).catalog_list = catalog_list;
    }

    /// Return reference to scalar_functions
    pub fn scalar_functions(&self) -> &HashMap<String, Arc<ScalarUDF>> {
        &self.inner.scalar_functions
    }

    /// Return reference to higher_order_functions
    pub fn higher_order_functions(&self) -> &HashMap<String, Arc<HigherOrderUDF>> {
        &self.inner.higher_order_functions
    }

    /// Return reference to aggregate_functions
    pub fn aggregate_functions(&self) -> &HashMap<String, Arc<AggregateUDF>> {
        &self.inner.aggregate_functions
    }

    /// Return reference to window functions
    pub fn window_functions(&self) -> &HashMap<String, Arc<WindowUDF>> {
        &self.inner.window_functions
    }

    /// Return reference to table_functions
    pub fn table_functions(&self) -> &HashMap<String, Arc<TableFunction>> {
        &self.inner.table_functions
    }

    /// Return [SerializerRegistry] for extensions
    pub fn serializer_registry(&self) -> &Arc<dyn SerializerRegistry> {
        &self.inner.serializer_registry
    }

    /// Return version of the cargo package that produced this query
    pub fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }

    /// Register a user defined table function
    pub fn register_udtf(&mut self, name: &str, fun: Arc<dyn TableFunctionImpl>) {
        Arc::make_mut(&mut self.inner).table_functions.insert(
            name.to_owned(),
            Arc::new(TableFunction::new(name.to_owned(), fun)),
        );
    }

    /// Deregister a user defined table function
    pub fn deregister_udtf(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<dyn TableFunctionImpl>>> {
        let udtf = Arc::make_mut(&mut self.inner).table_functions.remove(name);
        Ok(udtf.map(|x| Arc::clone(x.function())))
    }

    /// Store the logical plan and the parameter types of a prepared statement.
    pub(crate) fn store_prepared(
        &mut self,
        name: String,
        fields: Vec<FieldRef>,
        plan: Arc<LogicalPlan>,
    ) -> datafusion_common::Result<()> {
        match Arc::make_mut(&mut self.inner).prepared_plans.entry(name) {
            Entry::Vacant(e) => {
                e.insert(Arc::new(PreparedPlan { fields, plan }));
                Ok(())
            }
            Entry::Occupied(e) => {
                exec_err!("Prepared statement '{}' already exists", e.key())
            }
        }
    }

    /// Get the prepared plan with the given name.
    pub(crate) fn get_prepared(&self, name: &str) -> Option<Arc<PreparedPlan>> {
        self.inner.prepared_plans.get(name).map(Arc::clone)
    }

    /// Remove the prepared plan with the given name.
    pub(crate) fn remove_prepared(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<()> {
        match Arc::make_mut(&mut self.inner).prepared_plans.remove(name) {
            Some(_) => Ok(()),
            None => exec_err!("Prepared statement '{}' does not exist", name),
        }
    }
}

/// A builder to be used for building [`SessionState`]'s. Defaults will
/// be used for all values unless explicitly provided.
///
/// See example on [`SessionState`]
#[derive(Clone)]
pub struct SessionStateBuilder {
    session_id: Option<String>,
    analyzer: Option<Analyzer>,
    expr_planners: Option<Vec<Arc<dyn ExprPlanner>>>,
    #[cfg(feature = "sql")]
    relation_planners: Option<Vec<Arc<dyn RelationPlanner>>>,
    #[cfg(feature = "sql")]
    table_request_planners: Option<Vec<Arc<dyn TableRequestPlanner>>>,
    #[cfg(feature = "sql")]
    type_planner: Option<Arc<dyn TypePlanner>>,
    optimizer: Option<Optimizer>,
    physical_optimizers: Option<PhysicalOptimizer>,
    query_planner: Option<Arc<dyn QueryPlanner + Send + Sync>>,
    catalog_list: Option<Arc<dyn CatalogProviderList>>,
    table_functions: Option<HashMap<String, Arc<TableFunction>>>,
    scalar_functions: Option<Vec<Arc<ScalarUDF>>>,
    higher_order_functions: Option<Vec<Arc<HigherOrderUDF>>>,
    aggregate_functions: Option<Vec<Arc<AggregateUDF>>>,
    window_functions: Option<Vec<Arc<WindowUDF>>>,
    extension_types: Option<ExtensionTypeRegistryRef>,
    serializer_registry: Option<Arc<dyn SerializerRegistry>>,
    file_formats: Option<Vec<Arc<dyn FileFormatFactory>>>,
    config: Option<SessionConfig>,
    table_options: Option<TableOptions>,
    execution_props: Option<ExecutionProps>,
    table_factories: Option<HashMap<String, Arc<dyn TableProviderFactory>>>,
    catalog_factories: Option<HashMap<String, Arc<dyn CatalogProviderFactory>>>,
    runtime_env: Option<Arc<RuntimeEnv>>,
    function_factory: Option<Arc<dyn FunctionFactory>>,
    cache_factory: Option<Arc<dyn CacheFactory>>,
    statistics_registry: Option<StatisticsRegistry>,
    // fields to support convenience functions
    analyzer_rules: Option<Vec<Arc<dyn AnalyzerRule + Send + Sync>>>,
    optimizer_rules: Option<Vec<Arc<dyn OptimizerRule + Send + Sync>>>,
    physical_optimizer_rules: Option<Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>>,
}

impl SessionStateBuilder {
    /// Returns a new empty [`SessionStateBuilder`].
    ///
    /// See [`Self::with_default_features`] to install the default set of functions,
    /// catalogs, etc.
    ///
    /// To create a `SessionStateBuilder` with default features such as functions,
    /// please see [`Self::new_with_default_features`].
    pub fn new() -> Self {
        Self {
            session_id: None,
            analyzer: None,
            expr_planners: None,
            #[cfg(feature = "sql")]
            relation_planners: None,
            #[cfg(feature = "sql")]
            table_request_planners: None,
            #[cfg(feature = "sql")]
            type_planner: None,
            optimizer: None,
            physical_optimizers: None,
            query_planner: None,
            catalog_list: None,
            table_functions: None,
            scalar_functions: None,
            higher_order_functions: None,
            aggregate_functions: None,
            window_functions: None,
            extension_types: None,
            serializer_registry: None,
            file_formats: None,
            table_options: None,
            config: None,
            execution_props: None,
            table_factories: None,
            catalog_factories: None,
            runtime_env: None,
            function_factory: None,
            cache_factory: None,
            statistics_registry: None,
            // fields to support convenience functions
            analyzer_rules: None,
            optimizer_rules: None,
            physical_optimizer_rules: None,
        }
    }

    /// Returns a new [SessionStateBuilder] based on an existing [SessionState].
    ///
    /// The session id for the new builder will be unset; all other fields will
    /// be cloned from `existing`. If the default
    /// catalog exists in existing session state, the new session state will not
    /// create default catalog and schema.
    pub fn new_from_existing(existing: SessionState) -> Self {
        let default_catalog_exist = existing
            .catalog_list()
            .catalog(&existing.config().options().catalog.default_catalog)
            .is_some();
        // The new `with_create_default_catalog_and_schema` should be false if the default catalog exists
        let create_default_catalog_and_schema = existing
            .config()
            .options()
            .catalog
            .create_default_catalog_and_schema
            && !default_catalog_exist;
        let SessionState {
            inner: content,
            execution_props,
        } = existing;
        let existing = Arc::unwrap_or_clone(content);
        let new_config = existing
            .config
            .with_create_default_catalog_and_schema(create_default_catalog_and_schema);
        Self {
            session_id: None,
            analyzer: Some(existing.analyzer),
            expr_planners: Some(existing.expr_planners),
            #[cfg(feature = "sql")]
            relation_planners: Some(existing.relation_planners),
            #[cfg(feature = "sql")]
            table_request_planners: Some(existing.table_request_planners),
            #[cfg(feature = "sql")]
            type_planner: existing.type_planner,
            optimizer: Some(existing.optimizer),
            physical_optimizers: Some(existing.physical_optimizers),
            query_planner: Some(existing.query_planner),
            catalog_list: Some(existing.catalog_list),
            table_functions: Some(existing.table_functions),
            scalar_functions: Some(existing.scalar_functions.into_values().collect_vec()),
            higher_order_functions: Some(
                existing.higher_order_functions.into_values().collect_vec(),
            ),
            aggregate_functions: Some(
                existing.aggregate_functions.into_values().collect_vec(),
            ),
            window_functions: Some(existing.window_functions.into_values().collect_vec()),
            extension_types: Some(existing.extension_types),
            serializer_registry: Some(existing.serializer_registry),
            file_formats: Some(existing.file_formats.into_values().collect_vec()),
            config: Some(new_config),
            table_options: Some(existing.table_options),
            execution_props: Some(execution_props),
            table_factories: Some(existing.table_factories),
            catalog_factories: Some(existing.catalog_factories),
            runtime_env: Some(existing.runtime_env),
            function_factory: existing.function_factory,
            cache_factory: existing.cache_factory,
            statistics_registry: existing.statistics_registry,
            // fields to support convenience functions
            analyzer_rules: None,
            optimizer_rules: None,
            physical_optimizer_rules: None,
        }
    }

    /// Adds defaults for table_factories, file formats, expr_planners and builtin
    /// scalar, aggregate and windows functions.
    ///
    /// Note overwrites any previously registered items with the same name.
    pub fn with_default_features(mut self) -> Self {
        self.table_factories
            .get_or_insert_with(HashMap::new)
            .extend(SessionStateDefaults::default_table_factories());

        self.file_formats
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_file_formats());

        self.expr_planners
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_expr_planners());

        #[cfg(feature = "sql")]
        self.table_request_planners
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_table_request_planners());

        self.scalar_functions
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_scalar_functions());

        self.higher_order_functions
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_higher_order_functions());

        self.aggregate_functions
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_aggregate_functions());

        self.window_functions
            .get_or_insert_with(Vec::new)
            .extend(SessionStateDefaults::default_window_functions());

        self.extension_types
            .get_or_insert_with(|| Arc::new(MemoryExtensionTypeRegistry::new_empty()))
            .extend(&SessionStateDefaults::default_extension_types())
            .expect("MemoryExtensionTypeRegistry is not read-only.");

        self.table_functions
            .get_or_insert_with(HashMap::new)
            .extend(
                SessionStateDefaults::default_table_functions()
                    .into_iter()
                    .map(|f| (f.name().to_string(), f)),
            );

        self
    }

    /// Returns a new [`SessionStateBuilder`] with default features.
    ///
    /// This is equivalent to calling [`Self::new()`] followed by [`Self::with_default_features()`].
    ///
    /// ```
    /// use datafusion::execution::session_state::SessionStateBuilder;
    ///
    /// // Create a new SessionState with default features
    /// let session_state = SessionStateBuilder::new_with_default_features()
    ///     .with_session_id("my_session".to_string())
    ///     .build();
    /// ```
    pub fn new_with_default_features() -> Self {
        Self::new().with_default_features()
    }

    /// Set the session id.
    pub fn with_session_id(mut self, session_id: String) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Set the [`AnalyzerRule`]s optimizer plan rules.
    pub fn with_analyzer_rules(
        mut self,
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> Self {
        self.analyzer = Some(Analyzer::with_rules(rules));
        self
    }

    /// Add `analyzer_rule` to the end of the list of
    /// [`AnalyzerRule`]s used to rewrite queries.
    pub fn with_analyzer_rule(
        mut self,
        analyzer_rule: Arc<dyn AnalyzerRule + Send + Sync>,
    ) -> Self {
        let mut rules = self.analyzer_rules.unwrap_or_default();
        rules.push(analyzer_rule);
        self.analyzer_rules = Some(rules);
        self
    }

    /// Set the [`OptimizerRule`]s used to optimize plans.
    pub fn with_optimizer_rules(
        mut self,
        rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    ) -> Self {
        self.optimizer = Some(Optimizer::with_rules(rules));
        self
    }

    /// Add `optimizer_rule` to the end of the list of
    /// [`OptimizerRule`]s used to rewrite queries.
    pub fn with_optimizer_rule(
        mut self,
        optimizer_rule: Arc<dyn OptimizerRule + Send + Sync>,
    ) -> Self {
        let mut rules = self.optimizer_rules.unwrap_or_default();
        rules.push(optimizer_rule);
        self.optimizer_rules = Some(rules);
        self
    }

    /// Set the [`ExprPlanner`]s used to customize the behavior of the SQL planner.
    pub fn with_expr_planners(
        mut self,
        expr_planners: Vec<Arc<dyn ExprPlanner>>,
    ) -> Self {
        self.expr_planners = Some(expr_planners);
        self
    }

    #[cfg(feature = "sql")]
    /// Sets the [`RelationPlanner`]s used to customize SQL relation planning.
    pub fn with_relation_planners(
        mut self,
        relation_planners: Vec<Arc<dyn RelationPlanner>>,
    ) -> Self {
        self.relation_planners = Some(relation_planners);
        self
    }

    #[cfg(feature = "sql")]
    /// Sets the [`TableRequestPlanner`]s used to determine what a SQL table
    /// factor asks of its table, in the order they are applied.
    ///
    /// This replaces the default planners, see
    /// [`SessionStateDefaults::default_table_request_planners`].
    pub fn with_table_request_planners(
        mut self,
        table_request_planners: Vec<Arc<dyn TableRequestPlanner>>,
    ) -> Self {
        self.table_request_planners = Some(table_request_planners);
        self
    }

    /// Set the [`TypePlanner`] used to customize the behavior of the SQL planner.
    #[cfg(feature = "sql")]
    pub fn with_type_planner(mut self, type_planner: Arc<dyn TypePlanner>) -> Self {
        self.type_planner = Some(type_planner);
        self
    }

    /// Set the [`PhysicalOptimizerRule`]s used to optimize plans.
    pub fn with_physical_optimizer_rules(
        mut self,
        physical_optimizers: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    ) -> Self {
        self.physical_optimizers =
            Some(PhysicalOptimizer::with_rules(physical_optimizers));
        self
    }

    /// Add `physical_optimizer_rule` to the end of the list of
    /// [`PhysicalOptimizerRule`]s used to rewrite queries.
    pub fn with_physical_optimizer_rule(
        mut self,
        physical_optimizer_rule: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
    ) -> Self {
        let mut rules = self.physical_optimizer_rules.unwrap_or_default();
        rules.push(physical_optimizer_rule);
        self.physical_optimizer_rules = Some(rules);
        self
    }

    /// Set the [`QueryPlanner`]
    pub fn with_query_planner(
        mut self,
        query_planner: Arc<dyn QueryPlanner + Send + Sync>,
    ) -> Self {
        self.query_planner = Some(query_planner);
        self
    }

    /// Set the [`CatalogProviderList`]
    pub fn with_catalog_list(
        mut self,
        catalog_list: Arc<dyn CatalogProviderList>,
    ) -> Self {
        self.catalog_list = Some(catalog_list);
        self
    }

    /// Set the map of [`TableFunction`]s
    pub fn with_table_functions(
        mut self,
        table_functions: HashMap<String, Arc<TableFunction>>,
    ) -> Self {
        self.table_functions = Some(table_functions);
        self
    }

    /// Set the list of [`TableFunction`]s
    pub fn with_table_function_list(
        mut self,
        table_functions: Vec<Arc<TableFunction>>,
    ) -> Self {
        let functions = table_functions
            .into_iter()
            .map(|f| (f.name().to_string(), f))
            .collect();
        self.table_functions = Some(functions);
        self
    }

    /// Set the map of [`ScalarUDF`]s
    pub fn with_scalar_functions(
        mut self,
        scalar_functions: Vec<Arc<ScalarUDF>>,
    ) -> Self {
        self.scalar_functions = Some(scalar_functions);
        self
    }

    /// Set the map of [`HigherOrderUDF`]s
    pub fn with_higher_order_functions(
        mut self,
        higher_order_functions: Vec<Arc<HigherOrderUDF>>,
    ) -> Self {
        self.higher_order_functions = Some(higher_order_functions);
        self
    }

    /// Set the map of [`AggregateUDF`]s
    pub fn with_aggregate_functions(
        mut self,
        aggregate_functions: Vec<Arc<AggregateUDF>>,
    ) -> Self {
        self.aggregate_functions = Some(aggregate_functions);
        self
    }

    /// Set the map of [`WindowUDF`]s
    pub fn with_window_functions(
        mut self,
        window_functions: Vec<Arc<WindowUDF>>,
    ) -> Self {
        self.window_functions = Some(window_functions);
        self
    }

    /// Sets the [`ExtensionTypeRegistry`](datafusion_expr::registry::ExtensionTypeRegistry).
    pub fn with_extension_type_registry(
        mut self,
        registry: ExtensionTypeRegistryRef,
    ) -> Self {
        self.extension_types = Some(registry);
        self
    }

    /// Set the [`SerializerRegistry`]
    pub fn with_serializer_registry(
        mut self,
        serializer_registry: Arc<dyn SerializerRegistry>,
    ) -> Self {
        self.serializer_registry = Some(serializer_registry);
        self
    }

    /// Set the map of [`FileFormatFactory`]s
    pub fn with_file_formats(
        mut self,
        file_formats: Vec<Arc<dyn FileFormatFactory>>,
    ) -> Self {
        self.file_formats = Some(file_formats);
        self
    }

    /// Set the [`SessionConfig`]
    pub fn with_config(mut self, config: SessionConfig) -> Self {
        self.config = Some(config);
        self
    }

    /// Set the [`TableOptions`]
    pub fn with_table_options(mut self, table_options: TableOptions) -> Self {
        self.table_options = Some(table_options);
        self
    }

    /// Set the [`ExecutionProps`]
    pub fn with_execution_props(mut self, execution_props: ExecutionProps) -> Self {
        self.execution_props = Some(execution_props);
        self
    }

    /// Add a [`TableProviderFactory`] to the map of factories
    pub fn with_table_factory(
        mut self,
        key: impl Into<String>,
        table_factory: Arc<dyn TableProviderFactory>,
    ) -> Self {
        let mut table_factories = self.table_factories.unwrap_or_default();
        table_factories.insert(key.into(), table_factory);
        self.table_factories = Some(table_factories);
        self
    }

    /// Set the map of [`TableProviderFactory`]s
    pub fn with_table_factories(
        mut self,
        table_factories: HashMap<String, Arc<dyn TableProviderFactory>>,
    ) -> Self {
        self.table_factories = Some(table_factories);
        self
    }

    /// Add a [`CatalogProviderFactory`] to the map of factories
    pub fn with_catalog_factory(
        mut self,
        key: impl Into<String>,
        catalog_factory: Arc<dyn CatalogProviderFactory>,
    ) -> Self {
        let mut catalog_factories = self.catalog_factories.unwrap_or_default();
        catalog_factories.insert(key.into(), catalog_factory);
        self.catalog_factories = Some(catalog_factories);
        self
    }

    /// Set the map of [`CatalogProviderFactory`]s
    pub fn with_catalog_factories(
        mut self,
        catalog_factories: HashMap<String, Arc<dyn CatalogProviderFactory>>,
    ) -> Self {
        self.catalog_factories = Some(catalog_factories);
        self
    }

    /// Set the [`RuntimeEnv`]
    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime_env = Some(runtime_env);
        self
    }

    /// Set a [`FunctionFactory`] to handle `CREATE FUNCTION` statements
    pub fn with_function_factory(
        mut self,
        function_factory: Option<Arc<dyn FunctionFactory>>,
    ) -> Self {
        self.function_factory = function_factory;
        self
    }

    /// Set a [`CacheFactory`] for custom caching strategy
    pub fn with_cache_factory(
        mut self,
        cache_factory: Option<Arc<dyn CacheFactory>>,
    ) -> Self {
        self.cache_factory = cache_factory;
        self
    }

    /// Set a [`StatisticsRegistry`] for pluggable statistics providers.
    ///
    /// The registry allows physical optimizer rules to access enhanced statistics
    /// (e.g., NDV overrides, histograms) beyond what is available from
    /// `ExecutionPlan::partition_statistics()`.
    pub fn with_statistics_registry(mut self, registry: StatisticsRegistry) -> Self {
        self.statistics_registry = Some(registry);
        self
    }

    /// Register an `ObjectStore` to the [`RuntimeEnv`]. See [`RuntimeEnv::register_object_store`]
    /// for more details.
    ///
    /// Note that this creates a default [`RuntimeEnv`] if  there isn't one passed in already.
    ///
    /// ```
    /// # use datafusion::prelude::*;
    /// # use datafusion::execution::session_state::SessionStateBuilder;
    /// # use datafusion_execution::runtime_env::RuntimeEnv;
    /// # use url::Url;
    /// # use std::sync::Arc;
    /// # let http_store = object_store::local::LocalFileSystem::new();
    /// let url = Url::try_from("file://").unwrap();
    /// let object_store = object_store::local::LocalFileSystem::new();
    /// let state = SessionStateBuilder::new()
    ///     .with_config(SessionConfig::new())
    ///     .with_object_store(&url, Arc::new(object_store))
    ///     .with_default_features()
    ///     .build();
    /// ```
    pub fn with_object_store(
        mut self,
        url: &Url,
        object_store: Arc<dyn ObjectStore>,
    ) -> Self {
        if self.runtime_env.is_none() {
            self.runtime_env = Some(Arc::new(RuntimeEnv::default()));
        }
        self.runtime_env
            .as_ref()
            .unwrap()
            .register_object_store(url, object_store);
        self
    }

    /// Builds a [`SessionState`] with the current configuration.
    ///
    /// Note that there is an explicit option for enabling catalog and schema defaults
    /// in [SessionConfig::create_default_catalog_and_schema] which if enabled
    /// will be built here.
    pub fn build(self) -> SessionState {
        let Self {
            session_id,
            analyzer,
            expr_planners,
            #[cfg(feature = "sql")]
            relation_planners,
            #[cfg(feature = "sql")]
            table_request_planners,
            #[cfg(feature = "sql")]
            type_planner,
            optimizer,
            physical_optimizers,
            query_planner,
            catalog_list,
            table_functions,
            scalar_functions,
            higher_order_functions,
            aggregate_functions,
            window_functions,
            extension_types,
            serializer_registry,
            file_formats,
            table_options,
            config,
            execution_props,
            table_factories,
            catalog_factories,
            runtime_env,
            function_factory,
            cache_factory,
            statistics_registry,
            analyzer_rules,
            optimizer_rules,
            physical_optimizer_rules,
        } = self;

        let config = config.unwrap_or_default();
        let runtime_env = runtime_env.unwrap_or_else(|| Arc::new(RuntimeEnv::default()));

        let content = Arc::new(SessionStateInner {
            session_id: session_id.unwrap_or_else(|| Uuid::new_v4().to_string()),
            analyzer: analyzer.unwrap_or_default(),
            expr_planners: expr_planners.unwrap_or_default(),
            #[cfg(feature = "sql")]
            relation_planners: relation_planners.unwrap_or_default(),
            #[cfg(feature = "sql")]
            table_request_planners: table_request_planners.unwrap_or_default(),
            #[cfg(feature = "sql")]
            type_planner,
            optimizer: optimizer.unwrap_or_default(),
            physical_optimizers: physical_optimizers.unwrap_or_default(),
            query_planner: query_planner
                .unwrap_or_else(|| Arc::new(DefaultQueryPlanner {})),
            catalog_list: catalog_list.unwrap_or_else(|| {
                Arc::new(MemoryCatalogProviderList::new()) as Arc<dyn CatalogProviderList>
            }),
            table_functions: table_functions.unwrap_or_default(),
            scalar_functions: HashMap::with_capacity(
                scalar_functions.as_ref().map_or(0, Vec::len),
            ),
            higher_order_functions: HashMap::with_capacity(
                higher_order_functions.as_ref().map_or(0, Vec::len),
            ),
            aggregate_functions: HashMap::with_capacity(
                aggregate_functions.as_ref().map_or(0, Vec::len),
            ),
            window_functions: HashMap::with_capacity(
                window_functions.as_ref().map_or(0, Vec::len),
            ),
            extension_types: Arc::new(MemoryExtensionTypeRegistry::default()),
            serializer_registry: serializer_registry
                .unwrap_or_else(|| Arc::new(EmptySerializerRegistry)),
            file_formats: HashMap::with_capacity(
                file_formats.as_ref().map_or(0, Vec::len),
            ),
            table_options: table_options.unwrap_or_else(|| {
                TableOptions::default_from_session_config(config.options())
            }),
            config,
            table_factories: table_factories.unwrap_or_default(),
            catalog_factories: catalog_factories.unwrap_or_default(),
            runtime_env,
            function_factory,
            cache_factory,
            statistics_registry,
            prepared_plans: HashMap::new(),
        });

        let mut state = SessionState {
            inner: content,
            execution_props: execution_props.unwrap_or_default(),
        };

        if let Some(file_formats) = file_formats {
            for file_format in file_formats {
                if let Err(e) = state.register_file_format(file_format, false) {
                    info!("Unable to register file format: {e}")
                }
            }
        }

        if let Some(scalar_functions) = scalar_functions {
            for udf in scalar_functions {
                let config_options = state.config().options();
                match udf.inner().with_updated_config(config_options) {
                    Some(new_udf) => {
                        if let Err(err) = state.register_udf(Arc::new(new_udf)) {
                            debug!(
                                "Failed to re-register updated UDF '{}': {}",
                                udf.name(),
                                err
                            );
                        }
                    }
                    None => match state.register_udf(Arc::clone(&udf)) {
                        Ok(Some(existing)) => {
                            debug!("Overwrote existing UDF '{}'", existing.name());
                        }
                        Ok(None) => {
                            debug!("Registered UDF '{}'", udf.name());
                        }
                        Err(err) => {
                            debug!("Failed to register UDF '{}': {}", udf.name(), err);
                        }
                    },
                }
            }
        }

        if let Some(higher_order_functions) = higher_order_functions {
            for function in higher_order_functions {
                match state.register_higher_order_function(Arc::clone(&function)) {
                    Ok(Some(existing)) => {
                        debug!(
                            "Overwrote existing higher-order function '{}'",
                            existing.name()
                        );
                    }
                    Ok(None) => {
                        debug!("Registered higher-order function '{}'", function.name());
                    }
                    Err(err) => {
                        debug!(
                            "Failed to register higher-order function '{}': {}",
                            function.name(),
                            err
                        );
                    }
                }
            }
        }

        if let Some(aggregate_functions) = aggregate_functions {
            for udaf in aggregate_functions {
                let existing_udf = state.register_udaf(udaf);
                if let Ok(Some(existing_udf)) = existing_udf {
                    debug!("Overwrote an existing UDF: {}", existing_udf.name());
                }
            }
        }

        if let Some(window_functions) = window_functions {
            for udwf in window_functions {
                let existing_udf = state.register_udwf(udwf);
                if let Ok(Some(existing_udf)) = existing_udf {
                    debug!("Overwrote an existing UDF: {}", existing_udf.name());
                }
            }
        }

        if let Some(extension_types) = extension_types {
            Arc::make_mut(&mut state.inner).extension_types = extension_types;
        }

        if state.config().create_default_catalog_and_schema() {
            let default_catalog = SessionStateDefaults::default_catalog(
                state.config(),
                state.table_factories(),
                state.runtime_env(),
            );

            let existing_default_catalog = state.catalog_list().register_catalog(
                state.config().options().catalog.default_catalog.clone(),
                Arc::new(default_catalog),
            );

            if existing_default_catalog.is_some() {
                debug!("Overwrote the default catalog");
            }
        }

        if let Some(analyzer_rules) = analyzer_rules {
            let analyzer = &mut Arc::make_mut(&mut state.inner).analyzer;
            for analyzer_rule in analyzer_rules {
                analyzer.rules.push(analyzer_rule);
            }
        }

        if let Some(optimizer_rules) = optimizer_rules {
            let optimizer = &mut Arc::make_mut(&mut state.inner).optimizer;
            for optimizer_rule in optimizer_rules {
                optimizer.rules.push(optimizer_rule);
            }
        }

        if let Some(physical_optimizer_rules) = physical_optimizer_rules {
            let physical_optimizers =
                &mut Arc::make_mut(&mut state.inner).physical_optimizers;
            for physical_optimizer_rule in physical_optimizer_rules {
                physical_optimizers.rules.push(physical_optimizer_rule);
            }
        }

        state
    }

    /// Returns the current session_id value
    pub fn session_id(&self) -> &Option<String> {
        &self.session_id
    }

    /// Returns the current analyzer value
    pub fn analyzer(&mut self) -> &mut Option<Analyzer> {
        &mut self.analyzer
    }

    /// Returns the current expr_planners value
    pub fn expr_planners(&mut self) -> &mut Option<Vec<Arc<dyn ExprPlanner>>> {
        &mut self.expr_planners
    }

    #[cfg(feature = "sql")]
    /// Returns a mutable reference to the current [`RelationPlanner`] list.
    pub fn relation_planners(&mut self) -> &mut Option<Vec<Arc<dyn RelationPlanner>>> {
        &mut self.relation_planners
    }

    #[cfg(feature = "sql")]
    /// Returns a mutable reference to the current [`TableRequestPlanner`]
    /// list.
    pub fn table_request_planners(
        &mut self,
    ) -> &mut Option<Vec<Arc<dyn TableRequestPlanner>>> {
        &mut self.table_request_planners
    }

    /// Returns the current type_planner value
    #[cfg(feature = "sql")]
    pub fn type_planner(&mut self) -> &mut Option<Arc<dyn TypePlanner>> {
        &mut self.type_planner
    }

    /// Returns the current optimizer value
    pub fn optimizer(&mut self) -> &mut Option<Optimizer> {
        &mut self.optimizer
    }

    /// Returns the current physical_optimizers value
    pub fn physical_optimizers(&mut self) -> &mut Option<PhysicalOptimizer> {
        &mut self.physical_optimizers
    }

    /// Returns the current query_planner value
    pub fn query_planner(&mut self) -> &mut Option<Arc<dyn QueryPlanner + Send + Sync>> {
        &mut self.query_planner
    }

    /// Returns the current catalog_list value
    pub fn catalog_list(&mut self) -> &mut Option<Arc<dyn CatalogProviderList>> {
        &mut self.catalog_list
    }

    /// Returns the current table_functions value
    pub fn table_functions(
        &mut self,
    ) -> &mut Option<HashMap<String, Arc<TableFunction>>> {
        &mut self.table_functions
    }

    /// Returns the current scalar_functions value
    pub fn scalar_functions(&mut self) -> &mut Option<Vec<Arc<ScalarUDF>>> {
        &mut self.scalar_functions
    }

    /// Returns the current scalar_functions value
    pub fn higher_order_functions(&mut self) -> &mut Option<Vec<Arc<HigherOrderUDF>>> {
        &mut self.higher_order_functions
    }

    /// Returns the current aggregate_functions value
    pub fn aggregate_functions(&mut self) -> &mut Option<Vec<Arc<AggregateUDF>>> {
        &mut self.aggregate_functions
    }

    /// Returns the current window_functions value
    pub fn window_functions(&mut self) -> &mut Option<Vec<Arc<WindowUDF>>> {
        &mut self.window_functions
    }

    /// Returns the current serializer_registry value
    pub fn serializer_registry(&mut self) -> &mut Option<Arc<dyn SerializerRegistry>> {
        &mut self.serializer_registry
    }

    /// Returns the current file_formats value
    pub fn file_formats(&mut self) -> &mut Option<Vec<Arc<dyn FileFormatFactory>>> {
        &mut self.file_formats
    }

    /// Returns the current session_config value
    pub fn config(&mut self) -> &mut Option<SessionConfig> {
        &mut self.config
    }

    /// Returns the current table_options value
    pub fn table_options(&mut self) -> &mut Option<TableOptions> {
        &mut self.table_options
    }

    /// Returns the current execution_props value
    pub fn execution_props(&mut self) -> &mut Option<ExecutionProps> {
        &mut self.execution_props
    }

    /// Returns the current table_factories value
    pub fn table_factories(
        &mut self,
    ) -> &mut Option<HashMap<String, Arc<dyn TableProviderFactory>>> {
        &mut self.table_factories
    }

    /// Returns the current catalog_factories value
    pub fn catalog_factories(
        &mut self,
    ) -> &mut Option<HashMap<String, Arc<dyn CatalogProviderFactory>>> {
        &mut self.catalog_factories
    }

    /// Returns the current runtime_env value
    pub fn runtime_env(&mut self) -> &mut Option<Arc<RuntimeEnv>> {
        &mut self.runtime_env
    }

    /// Returns the current function_factory value
    pub fn function_factory(&mut self) -> &mut Option<Arc<dyn FunctionFactory>> {
        &mut self.function_factory
    }

    /// Returns the cache factory
    pub fn cache_factory(&mut self) -> &mut Option<Arc<dyn CacheFactory>> {
        &mut self.cache_factory
    }

    /// Returns the current analyzer_rules value
    pub fn analyzer_rules(
        &mut self,
    ) -> &mut Option<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
        &mut self.analyzer_rules
    }

    /// Returns the current optimizer_rules value
    pub fn optimizer_rules(
        &mut self,
    ) -> &mut Option<Vec<Arc<dyn OptimizerRule + Send + Sync>>> {
        &mut self.optimizer_rules
    }

    /// Returns the current physical_optimizer_rules value
    pub fn physical_optimizer_rules(
        &mut self,
    ) -> &mut Option<Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>> {
        &mut self.physical_optimizer_rules
    }
}

impl Debug for SessionStateBuilder {
    /// Prefer having short fields at the top and long vector fields near the end
    /// Group fields by
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug_struct = f.debug_struct("SessionStateBuilder");
        let ret = debug_struct
            .field("session_id", &self.session_id)
            .field("config", &self.config)
            .field("runtime_env", &self.runtime_env)
            .field("catalog_list", &self.catalog_list)
            .field("serializer_registry", &self.serializer_registry)
            .field("file_formats", &self.file_formats)
            .field("execution_props", &self.execution_props)
            .field("table_options", &self.table_options)
            .field("table_factories", &self.table_factories)
            .field("catalog_factories", &self.catalog_factories)
            .field("function_factory", &self.function_factory)
            .field("cache_factory", &self.cache_factory)
            .field("expr_planners", &self.expr_planners);
        #[cfg(feature = "sql")]
        let ret = ret.field("type_planner", &self.type_planner);
        ret.field("query_planners", &self.query_planner)
            .field("analyzer_rules", &self.analyzer_rules)
            .field("analyzer", &self.analyzer)
            .field("optimizer_rules", &self.optimizer_rules)
            .field("optimizer", &self.optimizer)
            .field("physical_optimizer_rules", &self.physical_optimizer_rules)
            .field("physical_optimizers", &self.physical_optimizers)
            .field("table_functions", &self.table_functions)
            .field("scalar_functions", &self.scalar_functions)
            .field("higher_order_functions", &self.higher_order_functions)
            .field("aggregate_functions", &self.aggregate_functions)
            .field("window_functions", &self.window_functions)
            .finish()
    }
}

impl Default for SessionStateBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl From<SessionState> for SessionStateBuilder {
    fn from(state: SessionState) -> Self {
        SessionStateBuilder::new_from_existing(state)
    }
}

/// Adapter that implements the [`ContextProvider`] trait for a [`SessionState`]
///
/// This is used so the SQL planner can access the state of the session without
/// having a direct dependency on the [`SessionState`] struct (and core crate)
#[cfg(feature = "sql")]
struct SessionContextProvider<'a> {
    state: &'a SessionState,
    /// The tables referenced by the statement, with their request. Errors
    /// retrieving a table with a request are kept and only reported if the
    /// planner actually needs the table, as a [`RelationPlanner`] may handle
    /// the request itself.
    tables: HashMap<(ResolvedTableReference, TableRequest), TableSourceResult>,
}

/// The result of retrieving a table from the catalog
#[cfg(feature = "sql")]
type TableSourceResult = Result<Arc<dyn TableSource>, Arc<DataFusionError>>;

#[cfg(feature = "sql")]
impl ContextProvider for SessionContextProvider<'_> {
    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        self.state.expr_planners()
    }

    fn get_relation_planners(&self) -> &[Arc<dyn RelationPlanner>] {
        self.state.relation_planners()
    }

    fn get_table_request_planners(&self) -> &[Arc<dyn TableRequestPlanner>] {
        self.state.table_request_planners()
    }

    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        if let Some(type_planner) = &self.state.inner.type_planner {
            Some(Arc::clone(type_planner))
        } else {
            None
        }
    }

    fn get_table_source(
        &self,
        name: TableReference,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let key = (self.state.resolve_table_ref(name), TableRequest::new());
        match self.tables.get(&key) {
            Some(Ok(table)) => Ok(Arc::clone(table)),
            Some(Err(e)) => Err(DataFusionError::Shared(Arc::clone(e))),
            None => plan_err!("table '{}' not found", key.0),
        }
    }

    fn evaluate_const_expr(&self, expr: Expr) -> datafusion_common::Result<ScalarValue> {
        self.state.evaluate_const_expr(expr)
    }

    fn get_table_source_with_request(
        &self,
        name: TableReference,
        request: &TableRequest,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let key = (self.state.resolve_table_ref(name), request.clone());
        match self.tables.get(&key) {
            Some(Ok(table)) => Ok(Arc::clone(table)),
            Some(Err(e)) => Err(DataFusionError::Shared(Arc::clone(e))),
            None => plan_err!("table '{}' not found for request: {request}", key.0),
        }
    }

    fn get_table_function_source(
        &self,
        name: &str,
        args: Vec<Expr>,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        use datafusion_catalog::TableFunctionArgs;

        let tbl_func = self
            .state
            .inner
            .table_functions
            .get(name)
            .cloned()
            .ok_or_else(|| plan_datafusion_err!("table function '{name}' not found"))?;
        let simplify_context = SimplifyContext::builder()
            .with_config_options(Arc::clone(self.state.config_options()))
            .with_query_execution_start_time(
                self.state.execution_props().query_execution_start_time,
            )
            .build();
        let simplifier = ExprSimplifier::new(simplify_context);
        let schema = DFSchema::empty();
        let args = args
            .into_iter()
            .map(|arg| {
                simplifier
                    .coerce(arg, &schema)
                    .and_then(|e| simplifier.simplify(e))
            })
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        let provider = tbl_func
            .create_table_provider_with_args(TableFunctionArgs::new(&args, self.state))?;

        Ok(provider_as_source(provider))
    }

    /// Create a new CTE work table for a recursive CTE logical plan
    /// This table will be used in conjunction with a Worktable physical plan
    /// to read and write each iteration of a recursive CTE
    fn create_cte_work_table(
        &self,
        name: &str,
        schema: arrow::datatypes::SchemaRef,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let table = Arc::new(crate::datasource::cte_worktable::CteWorkTable::new(
            name, schema,
        ));
        Ok(provider_as_source(table))
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.state.scalar_functions().get(name).cloned()
    }

    fn get_higher_order_meta(&self, name: &str) -> Option<Arc<HigherOrderUDF>> {
        self.state.higher_order_functions().get(name).cloned()
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.state.aggregate_functions().get(name).cloned()
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.state.window_functions().get(name).cloned()
    }

    fn get_variable_type(&self, variable_names: &[String]) -> Option<DataType> {
        use datafusion_expr::var_provider::{VarType, is_system_variables};

        if variable_names.is_empty() {
            return None;
        }

        let provider_type = if is_system_variables(variable_names) {
            VarType::System
        } else {
            VarType::UserDefined
        };

        self.state
            .execution_props
            .var_providers
            .as_ref()
            .and_then(|provider| provider.get(&provider_type)?.get_type(variable_names))
    }

    fn options(&self) -> &ConfigOptions {
        self.state.config_options()
    }

    fn udf_names(&self) -> Vec<String> {
        self.state.scalar_functions().keys().cloned().collect()
    }

    fn higher_order_function_names(&self) -> Vec<String> {
        self.state
            .higher_order_functions()
            .keys()
            .cloned()
            .collect()
    }

    fn udaf_names(&self) -> Vec<String> {
        self.state.aggregate_functions().keys().cloned().collect()
    }

    fn udwf_names(&self) -> Vec<String> {
        self.state.window_functions().keys().cloned().collect()
    }

    fn get_file_type(
        &self,
        ext: &str,
    ) -> datafusion_common::Result<
        Arc<dyn datafusion_common::file_options::file_type::FileType>,
    > {
        self.state
            .inner
            .file_formats
            .get(&ext.to_lowercase())
            .ok_or(plan_datafusion_err!(
                "There is no registered file format with ext {ext}"
            ))
            .map(|file_type| {
                crate::datasource::file_format::format_as_file_type(Arc::clone(file_type))
            })
    }
}

impl FunctionRegistry for SessionState {
    fn udfs(&self) -> HashSet<String> {
        self.inner.scalar_functions.keys().cloned().collect()
    }

    fn udf(&self, name: &str) -> datafusion_common::Result<Arc<ScalarUDF>> {
        let result = self.inner.scalar_functions.get(name);

        result.cloned().ok_or_else(|| {
            plan_datafusion_err!("There is no UDF named \"{name}\" in the registry. Use session context `register_udf` function to register a custom UDF")
        })
    }

    fn higher_order_function(
        &self,
        name: &str,
    ) -> datafusion_common::Result<Arc<HigherOrderUDF>> {
        self.inner
            .higher_order_functions
            .get(name)
            .cloned()
            .ok_or_else(|| plan_datafusion_err!("Higher Order Function {name} not found"))
    }

    fn udaf(&self, name: &str) -> datafusion_common::Result<Arc<AggregateUDF>> {
        let result = self.inner.aggregate_functions.get(name);

        result.cloned().ok_or_else(|| {
            plan_datafusion_err!("There is no UDAF named \"{name}\" in the registry. Use session context `register_udaf` function to register a custom UDAF")
        })
    }

    fn udwf(&self, name: &str) -> datafusion_common::Result<Arc<WindowUDF>> {
        let result = self.inner.window_functions.get(name);

        result.cloned().ok_or_else(|| {
            plan_datafusion_err!("There is no UDWF named \"{name}\" in the registry. Use session context `register_udwf` function to register a custom UDWF")
        })
    }

    fn register_udf(
        &mut self,
        udf: Arc<ScalarUDF>,
    ) -> datafusion_common::Result<Option<Arc<ScalarUDF>>> {
        let scalar_functions = &mut Arc::make_mut(&mut self.inner).scalar_functions;
        udf.aliases().iter().for_each(|alias| {
            scalar_functions.insert(alias.clone(), Arc::clone(&udf));
        });
        Ok(scalar_functions.insert(udf.name().into(), udf))
    }

    fn register_higher_order_function(
        &mut self,
        function: Arc<HigherOrderUDF>,
    ) -> datafusion_common::Result<Option<Arc<HigherOrderUDF>>> {
        let higher_order_functions =
            &mut Arc::make_mut(&mut self.inner).higher_order_functions;
        function.aliases().iter().for_each(|alias| {
            higher_order_functions.insert(alias.clone(), Arc::clone(&function));
        });
        Ok(higher_order_functions.insert(function.name().into(), function))
    }

    fn register_udaf(
        &mut self,
        udaf: Arc<AggregateUDF>,
    ) -> datafusion_common::Result<Option<Arc<AggregateUDF>>> {
        let aggregate_functions = &mut Arc::make_mut(&mut self.inner).aggregate_functions;
        udaf.aliases().iter().for_each(|alias| {
            aggregate_functions.insert(alias.clone(), Arc::clone(&udaf));
        });
        Ok(aggregate_functions.insert(udaf.name().into(), udaf))
    }

    fn register_udwf(
        &mut self,
        udwf: Arc<WindowUDF>,
    ) -> datafusion_common::Result<Option<Arc<WindowUDF>>> {
        let window_functions = &mut Arc::make_mut(&mut self.inner).window_functions;
        udwf.aliases().iter().for_each(|alias| {
            window_functions.insert(alias.clone(), Arc::clone(&udwf));
        });
        Ok(window_functions.insert(udwf.name().into(), udwf))
    }

    fn deregister_udf(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<ScalarUDF>>> {
        let scalar_functions = &mut Arc::make_mut(&mut self.inner).scalar_functions;
        let udf = scalar_functions.remove(name);
        if let Some(udf) = &udf {
            for alias in udf.aliases() {
                scalar_functions.remove(alias);
            }
        }
        Ok(udf)
    }

    fn deregister_higher_order_function(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<HigherOrderUDF>>> {
        let higher_order_functions =
            &mut Arc::make_mut(&mut self.inner).higher_order_functions;
        let function = higher_order_functions.remove(name);
        if let Some(function) = &function {
            for alias in function.aliases() {
                higher_order_functions.remove(alias);
            }
        }
        Ok(function)
    }

    fn deregister_udaf(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<AggregateUDF>>> {
        let aggregate_functions = &mut Arc::make_mut(&mut self.inner).aggregate_functions;
        let udaf = aggregate_functions.remove(name);
        if let Some(udaf) = &udaf {
            for alias in udaf.aliases() {
                aggregate_functions.remove(alias);
            }
        }
        Ok(udaf)
    }

    fn deregister_udwf(
        &mut self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<WindowUDF>>> {
        let window_functions = &mut Arc::make_mut(&mut self.inner).window_functions;
        let udwf = window_functions.remove(name);
        if let Some(udwf) = &udwf {
            for alias in udwf.aliases() {
                window_functions.remove(alias);
            }
        }
        Ok(udwf)
    }

    fn register_function_rewrite(
        &mut self,
        rewrite: Arc<dyn FunctionRewrite + Send + Sync>,
    ) -> datafusion_common::Result<()> {
        Arc::make_mut(&mut self.inner)
            .analyzer
            .add_function_rewrite(rewrite);
        Ok(())
    }

    fn expr_planners(&self) -> Vec<Arc<dyn ExprPlanner>> {
        self.inner.expr_planners.clone()
    }

    fn register_expr_planner(
        &mut self,
        expr_planner: Arc<dyn ExprPlanner>,
    ) -> datafusion_common::Result<()> {
        Arc::make_mut(&mut self.inner)
            .expr_planners
            .push(expr_planner);
        Ok(())
    }

    fn higher_order_function_names(&self) -> HashSet<String> {
        self.inner.higher_order_functions.keys().cloned().collect()
    }

    fn udafs(&self) -> HashSet<String> {
        self.inner.aggregate_functions.keys().cloned().collect()
    }

    fn udwfs(&self) -> HashSet<String> {
        self.inner.window_functions.keys().cloned().collect()
    }
}

impl datafusion_execution::TaskContextProvider for SessionState {
    fn task_ctx(&self) -> Arc<TaskContext> {
        SessionState::task_ctx(self)
    }
}

impl OptimizerConfig for SessionState {
    fn query_execution_start_time(&self) -> Option<DateTime<Utc>> {
        self.execution_props.query_execution_start_time
    }

    fn alias_generator(&self) -> &Arc<AliasGenerator> {
        &self.execution_props.alias_generator
    }

    fn options(&self) -> Arc<ConfigOptions> {
        Arc::clone(self.config().options())
    }

    fn function_registry(&self) -> Option<&dyn FunctionRegistry> {
        Some(self)
    }
}

/// Create a new task context instance from SessionState
impl From<&SessionState> for TaskContext {
    fn from(state: &SessionState) -> Self {
        let task_id = None;
        TaskContext::new(
            task_id,
            state.inner.session_id.clone(),
            state.inner.config.clone(),
            state.inner.scalar_functions.clone(),
            state.inner.higher_order_functions.clone(),
            state.inner.aggregate_functions.clone(),
            state.inner.window_functions.clone(),
            Arc::clone(&state.inner.runtime_env),
        )
    }
}

/// The query planner used if no user defined planner is provided
#[derive(Debug)]
struct DefaultQueryPlanner {}

#[async_trait]
impl QueryPlanner for DefaultQueryPlanner {
    /// Given a `LogicalPlan`, create an [`ExecutionPlan`] suitable for execution
    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn create_physical_plan<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        logical_plan: &'life1 LogicalPlan,
        session_state: &'life2 dyn Session,
    ) -> BoxFuture<'async_trait, datafusion_common::Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.create_physical_plan_boxed(logical_plan, session_state)
    }
}

impl DefaultQueryPlanner {
    fn create_physical_plan_boxed<'a>(
        &'a self,
        logical_plan: &'a LogicalPlan,
        session_state: &'a dyn Session,
    ) -> BoxFuture<'a, datafusion_common::Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(self.create_physical_plan_inner(logical_plan, session_state))
    }

    async fn create_physical_plan_inner(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let planner = DefaultPhysicalPlanner::default();
        planner
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

#[derive(Debug)]
pub(crate) struct PreparedPlan {
    /// Data types of the parameters
    pub(crate) fields: Vec<FieldRef>,
    /// The prepared logical plan
    pub(crate) plan: Arc<LogicalPlan>,
}

/// A [`CacheFactory`] can be registered via [`SessionState`]
/// to create a custom logical plan for [`crate::dataframe::DataFrame::cache`].
/// Additionally, a custom [`crate::physical_planner::ExtensionPlanner`]/[`QueryPlanner`]
/// may need to be implemented to handle such plans.
pub trait CacheFactory: Debug + Send + Sync {
    /// Create a logical plan for caching
    fn create(
        &self,
        plan: LogicalPlan,
        session_state: &SessionState,
    ) -> datafusion_common::Result<LogicalPlan>;
}

#[cfg(test)]
mod tests {
    use super::{SessionContextProvider, SessionStateBuilder};
    use crate::common::assert_contains;
    use crate::config::ConfigOptions;
    use crate::datasource::MemTable;
    use crate::datasource::empty::EmptyTable;
    use crate::datasource::provider_as_source;
    use crate::execution::context::SessionState;
    use crate::logical_expr::planner::ExprPlanner;
    use crate::logical_expr::{AggregateUDF, ScalarUDF, TableSource, WindowUDF};
    use crate::physical_plan::ExecutionPlan;
    use crate::sql::planner::ContextProvider;
    use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_catalog::MemoryCatalogProviderList;
    use datafusion_common::config::Dialect;
    use datafusion_common::{DFSchema, ResolvedTableReference, Result, TableReference};
    use datafusion_execution::config::SessionConfig;
    use datafusion_expr::Expr;
    use datafusion_expr::HigherOrderUDF;
    use datafusion_optimizer::Optimizer;
    use datafusion_optimizer::optimizer::OptimizerRule;
    use datafusion_physical_plan::display::DisplayableExecutionPlan;
    use datafusion_session::Session;
    use datafusion_sql::planner::{PlannerContext, SqlToRel};
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    #[cfg(feature = "sql")]
    fn test_configured_dialect_names_are_accepted_by_sqlparser() {
        for info in Dialect::metadata() {
            assert!(
                sqlparser::dialect::dialect_from_str(info.canonical_name).is_some(),
                "sqlparser should accept configured dialect {}",
                info.canonical_name
            );
        }
    }

    #[test]
    #[cfg(feature = "sql")]
    fn test_session_state_with_default_features() {
        // test array planners with and without builtin planners
        #[cfg(feature = "sql")]
        fn sql_to_expr(state: &SessionState) -> Result<Expr> {
            let provider = SessionContextProvider {
                state,
                tables: HashMap::new(),
            };

            let sql = "[1,2,3]";
            let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
            let df_schema = DFSchema::try_from(schema)?;
            let dialect = state.config().options().sql_parser.dialect;
            let sql_expr = state.sql_to_expr(sql, &dialect)?;

            let query = SqlToRel::new_with_options(&provider, state.get_parser_options());
            query.sql_to_expr(sql_expr, &df_schema, &mut PlannerContext::new())
        }

        let state = SessionStateBuilder::new().with_default_features().build();

        assert!(sql_to_expr(&state).is_ok());

        // if no builtin planners exist, you should register your own, otherwise returns error
        let state = SessionStateBuilder::new().build();

        assert!(sql_to_expr(&state).is_err())
    }

    #[test]
    #[cfg(feature = "sql")]
    fn test_create_logical_expr_from_sql_expr() {
        let state = SessionStateBuilder::new().with_default_features().build();

        let provider = SessionContextProvider {
            state: &state,
            tables: HashMap::new(),
        };

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let df_schema = DFSchema::try_from(schema).unwrap();
        let dialect = state.config().options().sql_parser.dialect;
        let query = SqlToRel::new_with_options(&provider, state.get_parser_options());

        for sql in ["[1,2,3]", "a > 10", "SUM(a)"] {
            let sql_expr = state.sql_to_expr(sql, &dialect).unwrap();
            let from_str = query
                .sql_to_expr(sql_expr, &df_schema, &mut PlannerContext::new())
                .unwrap();

            let sql_expr_with_alias =
                state.sql_to_expr_with_alias(sql, &dialect).unwrap();
            let from_expr = state
                .create_logical_expr_from_sql_expr(sql_expr_with_alias, &df_schema)
                .unwrap();
            assert_eq!(from_str, from_expr);
        }
    }

    #[test]
    fn test_from_existing() -> Result<()> {
        fn employee_batch() -> RecordBatch {
            let name: ArrayRef =
                Arc::new(StringArray::from_iter_values(["Andy", "Andrew"]));
            let age: ArrayRef = Arc::new(Int32Array::from(vec![11, 22]));
            RecordBatch::try_from_iter(vec![("name", name), ("age", age)]).unwrap()
        }
        let batch = employee_batch();
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;

        let session_state = SessionStateBuilder::new()
            .with_catalog_list(Arc::new(MemoryCatalogProviderList::new()))
            .build();
        let session_catalogs = Session::catalog_list(&session_state);
        assert!(Arc::ptr_eq(&session_catalogs, session_state.catalog_list()));

        let table_ref = session_state.resolve_table_ref("employee").to_string();
        session_state
            .schema_for_ref(&table_ref)?
            .register_table("employee".to_string(), Arc::new(table))?;

        let default_catalog = session_state
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let default_schema = session_state
            .config()
            .options()
            .catalog
            .default_schema
            .clone();
        let is_exist = session_state
            .catalog_list()
            .catalog(default_catalog.as_str())
            .unwrap()
            .schema(default_schema.as_str())
            .unwrap()
            .table_exist("employee");
        assert!(is_exist);
        let new_state = SessionStateBuilder::new_from_existing(session_state).build();
        assert!(
            new_state
                .catalog_list()
                .catalog(default_catalog.as_str())
                .unwrap()
                .schema(default_schema.as_str())
                .unwrap()
                .table_exist("employee")
        );

        // if `with_create_default_catalog_and_schema` is disabled, the new one shouldn't create default catalog and schema
        let disable_create_default =
            SessionConfig::default().with_create_default_catalog_and_schema(false);
        let without_default_state = SessionStateBuilder::new()
            .with_config(disable_create_default)
            .build();
        assert!(
            without_default_state
                .catalog_list()
                .catalog(&default_catalog)
                .is_none()
        );
        let new_state =
            SessionStateBuilder::new_from_existing(without_default_state).build();
        assert!(new_state.catalog_list().catalog(&default_catalog).is_none());
        Ok(())
    }

    #[test]
    fn test_session_state_with_optimizer_rules() {
        #[derive(Default, Debug)]
        struct DummyRule {}

        impl OptimizerRule for DummyRule {
            fn name(&self) -> &str {
                "dummy_rule"
            }
        }
        // test building sessions with fresh set of rules
        let state = SessionStateBuilder::new()
            .with_optimizer_rules(vec![Arc::new(DummyRule {})])
            .build();

        assert_eq!(state.optimizers().len(), 1);

        // test adding rules to default recommendations
        let state = SessionStateBuilder::new()
            .with_optimizer_rule(Arc::new(DummyRule {}))
            .build();

        assert_eq!(
            state.optimizers().len(),
            Optimizer::default().rules.len() + 1
        );
    }

    #[test]
    fn test_with_table_factories() -> Result<()> {
        use crate::test_util::TestTableFactory;

        let state = SessionStateBuilder::new().build();
        let table_factories = state.table_factories();
        assert!(table_factories.is_empty());

        let table_factory = Arc::new(TestTableFactory {});
        let state = SessionStateBuilder::new()
            .with_table_factory("employee".to_string(), table_factory)
            .build();
        let table_factories = state.table_factories();
        assert_eq!(table_factories.len(), 1);
        assert!(table_factories.contains_key("employee"));
        Ok(())
    }

    #[test]
    fn test_with_default_features_not_override() -> Result<()> {
        use crate::test_util::TestTableFactory;

        // Test whether the table_factory has been overridden.
        let table_factory = Arc::new(TestTableFactory {});
        let session_state = SessionStateBuilder::new()
            .with_table_factory("test".to_string(), table_factory)
            .with_default_features()
            .build();
        assert!(session_state.table_factories().get("test").is_some());

        Ok(())
    }

    // Expressions may evaluate to null; whether that is valid is up to the
    // caller
    #[test]
    fn evaluate_const_expr_allows_null() -> Result<()> {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{cast, lit};

        let state = SessionStateBuilder::new().with_default_features().build();
        assert_eq!(
            state.evaluate_const_expr(cast(lit(ScalarValue::Null), DataType::Int64))?,
            ScalarValue::Int64(None)
        );
        Ok(())
    }

    // Function rewrites apply when evaluating expressions to constants, as
    // they do when planning queries
    #[test]
    fn evaluate_const_expr_applies_function_rewrites() -> Result<()> {
        use datafusion_common::ScalarValue;
        use datafusion_common::config::ConfigOptions;
        use datafusion_common::tree_node::Transformed;
        use datafusion_expr::expr_rewriter::FunctionRewrite;
        use datafusion_expr::lit;
        use datafusion_expr::registry::FunctionRegistry;

        /// Rewrites the string `'old'` to `'new'`
        #[derive(Debug)]
        struct RenameOld;

        impl FunctionRewrite for RenameOld {
            fn name(&self) -> &str {
                "rename_old"
            }

            fn rewrite(
                &self,
                expr: Expr,
                _schema: &DFSchema,
                _config: &ConfigOptions,
            ) -> Result<Transformed<Expr>> {
                Ok(match expr {
                    Expr::Literal(ScalarValue::Utf8(Some(s)), _) if s == "old" => {
                        Transformed::yes(lit("new"))
                    }
                    expr => Transformed::no(expr),
                })
            }
        }

        let mut state = SessionStateBuilder::new().with_default_features().build();
        assert_eq!(
            state.evaluate_const_expr(lit("old"))?,
            ScalarValue::from("old")
        );
        state.register_function_rewrite(Arc::new(RenameOld))?;
        assert_eq!(
            state.evaluate_const_expr(lit("old"))?,
            ScalarValue::from("new")
        );
        Ok(())
    }

    /// This test demonstrates why it's more convenient and somewhat necessary to provide
    /// an `expr_planners` method for `SessionState`.
    #[tokio::test]
    async fn test_with_expr_planners() -> Result<()> {
        // OVERLAY has no fallback in `SqlToRel`; only `CoreFunctionPlanner`,
        // which is always registered, can plan it.
        async fn plan_overlay(
            with_expr_planners: bool,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let mut context_provider = MyContextProvider::new().with_table(
                "t",
                provider_as_source(Arc::new(EmptyTable::new(Schema::empty().into()))),
            );
            if with_expr_planners {
                context_provider = context_provider.with_expr_planners();
            }

            let state = &context_provider.state;
            let statement = state.sql_to_statement(
                "select overlay('abc' placing 'x' from 2) from t",
                &Dialect::MySQL,
            )?;
            let plan = SqlToRel::new(&context_provider).statement_to_plan(statement)?;
            state.create_physical_plan(&plan).await
        }

        let got = plan_overlay(false).await;
        assert_contains!(
            got.unwrap_err().to_string(),
            "Overlay not supported by ExprPlanner"
        );

        let got = plan_overlay(true).await?;
        let displayable = DisplayableExecutionPlan::new(got.as_ref());
        assert_eq!(
            displayable.indent(false).to_string(),
            "ProjectionExec: expr=[axc as overlay(Utf8(\"abc\"),Utf8(\"x\"),Int64(2))]\n  EmptyExec\n"
        );

        Ok(())
    }

    /// A `ContextProvider` based on `SessionState`.
    ///
    /// Almost all planning context are retrieved from the `SessionState`.
    struct MyContextProvider {
        /// The session state.
        state: SessionState,
        /// Registered tables.
        tables: HashMap<ResolvedTableReference, Arc<dyn TableSource>>,
        /// Controls whether to return expression planners when called `ContextProvider::expr_planners`.
        return_expr_planners: bool,
    }

    impl MyContextProvider {
        /// Creates a new `SessionContextProvider`.
        pub fn new() -> Self {
            Self {
                state: SessionStateBuilder::default()
                    .with_default_features()
                    .build(),
                tables: HashMap::new(),
                return_expr_planners: false,
            }
        }

        /// Registers a table.
        ///
        /// The catalog and schema are provided by default.
        pub fn with_table(mut self, table: &str, source: Arc<dyn TableSource>) -> Self {
            self.tables.insert(
                ResolvedTableReference {
                    catalog: "default".to_string().into(),
                    schema: "public".to_string().into(),
                    table: table.to_string().into(),
                },
                source,
            );
            self
        }

        /// Sets the `return_expr_planners` flag to true.
        pub fn with_expr_planners(self) -> Self {
            Self {
                return_expr_planners: true,
                ..self
            }
        }
    }

    impl ContextProvider for MyContextProvider {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            let resolved_table_ref = ResolvedTableReference {
                catalog: "default".to_string().into(),
                schema: "public".to_string().into(),
                table: name.table().to_string().into(),
            };
            let source = self.tables.get(&resolved_table_ref).cloned().unwrap();
            Ok(source)
        }

        /// We use a `return_expr_planners` flag to demonstrate why it's necessary to
        /// return the expression planners in the `SessionState`.
        ///
        /// Note, the default implementation returns an empty slice.
        fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
            if self.return_expr_planners {
                self.state.expr_planners()
            } else {
                &[]
            }
        }

        fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
            self.state.scalar_functions().get(name).cloned()
        }

        fn get_higher_order_meta(&self, name: &str) -> Option<Arc<HigherOrderUDF>> {
            self.state.higher_order_functions().get(name).cloned()
        }

        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            self.state.aggregate_functions().get(name).cloned()
        }

        fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
            self.state.window_functions().get(name).cloned()
        }

        fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
            None
        }

        fn options(&self) -> &ConfigOptions {
            self.state.config_options()
        }

        fn udf_names(&self) -> Vec<String> {
            self.state.scalar_functions().keys().cloned().collect()
        }

        fn higher_order_function_names(&self) -> Vec<String> {
            self.state
                .higher_order_functions()
                .keys()
                .cloned()
                .collect()
        }

        fn udaf_names(&self) -> Vec<String> {
            self.state.aggregate_functions().keys().cloned().collect()
        }

        fn udwf_names(&self) -> Vec<String> {
            self.state.window_functions().keys().cloned().collect()
        }
    }
}
