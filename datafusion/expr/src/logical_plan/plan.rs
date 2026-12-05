// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Logical plan types

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::{self, Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};

use super::dml::CopyTo;
use super::invariants::{
    InvariantLevel, assert_always_invariants_at_current_node,
    assert_executable_invariants,
};
use super::{DdlStatement, information_schema};
use crate::builder::{unique_field_aliases, unnest_with_options};
use crate::expr::{
    Alias, Placeholder, Sort as SortExpr, WindowFunction, WindowFunctionParams,
};
use crate::expr_rewriter::{
    NamePreserver, create_col_from_scalar_expr, normalize_cols, normalize_sorts,
};
use crate::logical_plan::display::{GraphvizVisitor, IndentVisitor};
use crate::logical_plan::extension::UserDefinedLogicalNode;
use crate::logical_plan::materialized_cte::{MaterializedCte, MaterializedCtePlan};
use crate::logical_plan::{DmlStatement, Statement, WriteOp};
use crate::type_coercion::other::coerce_union_type;
use crate::utils::{
    check_aggregate_and_window_nesting, check_no_window_functions,
    enumerate_grouping_sets, expr_to_columns, exprlist_to_fields,
    find_out_reference_exprs, get_unnested_list_field, grouping_set_expr_count,
    grouping_set_to_exprlist, merge_schema, passthrough_field_index, split_conjunction,
};
use crate::{
    BinaryExpr, CreateMemoryTable, CreateView, Execute, Expr, ExprSchemable, GroupingSet,
    LogicalPlanBuilder, Operator, Prepare, TableProviderFilterPushDown, TableSource,
    WindowFunctionDefinition, build_asof_join_schema, build_join_schema, expr_vec_fmt,
    requalify_sides_if_needed,
};

use crate::logical_plan::information_schema::ColumnsDetail;
use crate::statistics::StatisticsRequest;
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion_common::cse::{NormalizeEq, Normalizeable};
use datafusion_common::format::{ExplainAnalyzeCategories, ExplainFormat, MetricType};
use datafusion_common::metadata::{
    check_metadata_with_storage_equal, merge_metadata_for_union,
};
use datafusion_common::tree_node::{
    Transformed, TreeNode, TreeNodeContainer, TreeNodeRecursion,
};
use datafusion_common::{
    Column, Constraints, DFSchema, DFSchemaRef, DataFusionError, Dependency,
    FunctionalDependence, FunctionalDependencies, NullEquality, ParamValues, Result,
    ScalarValue, Spans, SplitPoint, TableReference, UnnestOptions,
    aggregate_functional_dependencies_with_computed_inputs, assert_eq_or_internal_err,
    assert_or_internal_err, internal_err, not_impl_err, plan_datafusion_err, plan_err,
    validate_range_split_points,
};
use itertools::Itertools as _;

// backwards compatibility
use crate::display::PgJsonVisitor;
pub use datafusion_common::display::{PlanType, StringifiedPlan, ToStringifiedPlan};
pub use datafusion_common::{JoinConstraint, JoinType};

/// A `LogicalPlan` is a node in a tree of relational operators (such as
/// Projection or Filter).
///
/// Represents transforming an input relation (table) to an output relation
/// (table) with a potentially different schema. Plans form a dataflow tree
/// where data flows from leaves up to the root to produce the query result.
///
/// `LogicalPlan`s can be created by the SQL query planner, the DataFrame API,
/// or programmatically (for example custom query languages).
///
/// # See also:
/// * [`Expr`]: For the expressions that are evaluated by the plan
/// * [`LogicalPlanBuilder`]: For building `LogicalPlan`s
/// * [`tree_node`]: To inspect and rewrite `LogicalPlan`s
///
/// [`tree_node`]: crate::logical_plan::tree_node
///
/// # Examples
///
/// ## Creating a LogicalPlan from SQL:
///
/// See [`SessionContext::sql`](https://docs.rs/datafusion/latest/datafusion/execution/context/struct.SessionContext.html#method.sql)
///
/// ## Creating a LogicalPlan from the DataFrame API:
///
/// See [`DataFrame::logical_plan`](https://docs.rs/datafusion/latest/datafusion/dataframe/struct.DataFrame.html#method.logical_plan)
///
/// ## Creating a LogicalPlan programmatically:
///
/// See [`LogicalPlanBuilder`]
///
/// # Visiting and Rewriting `LogicalPlan`s
///
/// Using the [`tree_node`] API, you can recursively walk all nodes in a
/// `LogicalPlan`. [`TreeNode::apply`] visits a node before its inputs. For
/// example, to find table names and expressions in a plan:
///
/// ```
/// # use std::collections::HashSet;
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_expr::{Expr, col, lit, LogicalPlan, LogicalPlanBuilder, table_scan};
/// # use datafusion_common::tree_node::{TreeNodeRecursion, TreeNode};
/// # use datafusion_common::{Column, Result};
/// # fn employee_schema() -> Schema {
/// #    Schema::new(vec![
/// #           Field::new("name", DataType::Utf8, false),
/// #           Field::new("salary", DataType::Int32, false),
/// #       ])
/// #   }
/// // Projection(name, salary)
/// //   Filter(salary > 1000)
/// //     TableScan(employee)
/// # fn main() -> Result<()> {
/// let plan = table_scan(Some("employee"), &employee_schema(), None)?
///  .filter(col("salary").gt(lit(1000)))?
///  .project(vec![col("name"), col("salary")])?
///  .build()?;
///
/// // use apply to walk the plan and collect table names and expressions
/// let mut table_names = HashSet::new();
/// let mut expressions = HashSet::new();
/// plan.apply(|node| {
///   if let LogicalPlan::TableScan(scan) = node {
///     table_names.insert(scan.table_name.to_string());
///   }
///   // collect all expressions in the plan
///   node.apply_expressions(|expr| {
///    expressions.insert(expr.clone());
///    Ok(TreeNodeRecursion::Continue) // control walk of expressions
///   })?;
///   Ok(TreeNodeRecursion::Continue) // control walk of plan nodes
/// })?;
///
/// assert_eq!(table_names, HashSet::from(["employee".to_string()]));
/// // we found the expression in projection and filter
/// assert_eq!(expressions.len(), 3);
/// println!("Found expressions: {:?}", expressions);
/// // found predicate in the Filter: employee.salary > 1000
/// let salary = Expr::Column(Column::new(Some("employee"), "salary"));
/// assert!(expressions.contains(&salary.gt(lit(1000))));
/// // found projection in the Projection: employee.name, employee.salary
/// let name = Expr::Column(Column::new(Some("employee"), "name"));
/// let salary = Expr::Column(Column::new(Some("employee"), "salary"));
/// assert!(expressions.contains(&name));
/// assert!(expressions.contains(&salary));
/// # Ok(())
/// # }
/// ```
///
/// [`TreeNode::apply`] and [`TreeNode::rewrite`] traverse plan inputs, but do
/// not visit subqueries embedded in expressions. Use
/// [`LogicalPlan::apply_with_subqueries`] and
/// [`LogicalPlan::rewrite_with_subqueries`] to include those subqueries.
///
/// You can also rewrite plans using the [`tree_node`] API. For example, to
/// replace the filter predicate in a plan:
///
/// ```
/// # use std::collections::HashSet;
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_expr::{Expr, col, lit, LogicalPlan, LogicalPlanBuilder, table_scan};
/// # use datafusion_common::tree_node::{TreeNodeRecursion, TreeNode};
/// # use datafusion_common::{Column, Result};
/// # fn employee_schema() -> Schema {
/// #    Schema::new(vec![
/// #           Field::new("name", DataType::Utf8, false),
/// #           Field::new("salary", DataType::Int32, false),
/// #       ])
/// #   }
/// // Projection(name, salary)
/// //   Filter(salary > 1000)
/// //     TableScan(employee)
/// # fn main() -> Result<()> {
/// use datafusion_common::tree_node::Transformed;
/// let plan = table_scan(Some("employee"), &employee_schema(), None)?
///  .filter(col("salary").gt(lit(1000)))?
///  .project(vec![col("name"), col("salary")])?
///  .build()?;
///
/// // use transform to rewrite the plan
/// let transformed_result = plan.transform(|node| {
///   // when we see the filter node
///   if let LogicalPlan::Filter(mut filter) = node {
///     // replace predicate with salary < 2000
///     filter.predicate = Expr::Column(Column::new(Some("employee"), "salary")).lt(lit(2000));
///     let new_plan = LogicalPlan::Filter(filter);
///     return Ok(Transformed::yes(new_plan)); // communicate the node was changed
///   }
///   // return the node unchanged
///   Ok(Transformed::no(node))
/// }).unwrap();
///
/// // Transformed result contains rewritten plan and information about
/// // whether the plan was changed
/// assert!(transformed_result.transformed);
/// let rewritten_plan = transformed_result.data;
///
/// // we found the filter
/// assert_eq!(rewritten_plan.display_indent().to_string(),
/// "Projection: employee.name, employee.salary\
/// \n  Filter: employee.salary < Int32(2000)\
/// \n    TableScan: employee");
/// # Ok(())
/// # }
/// ```
///
/// For more control over traversal, implement a [`TreeNodeRewriter`] and use
/// [`TreeNode::rewrite`]. Its `f_down` method runs before rewriting inputs and
/// `f_up` runs after them. The following example removes Filter nodes in
/// `f_up` by replacing each with its already rewritten input. This changes
/// query semantics and is only an illustration of the API.
///
/// ```
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_expr::{col, lit, LogicalPlan, table_scan};
/// # use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
/// # use datafusion_common::Result;
/// # fn main() -> Result<()> {
/// # let schema = Schema::new(vec![
/// #     Field::new("name", DataType::Utf8, false),
/// #     Field::new("salary", DataType::Int32, false),
/// # ]);
/// let plan = table_scan(Some("employee"), &schema, None)?
///     .filter(col("salary").gt(lit(1000)))?
///     .project(vec![col("name"), col("salary")])?
///     .build()?;
///
/// struct RemoveFilters;
///
/// impl TreeNodeRewriter for RemoveFilters {
///     type Node = LogicalPlan;
///
///     fn f_up(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
///         match node {
///             LogicalPlan::Filter(filter) => {
///                 Ok(Transformed::yes(filter.input.as_ref().clone()))
///             }
///             _ => Ok(Transformed::no(node)),
///         }
///     }
/// }
///
/// let rewritten = plan.rewrite(&mut RemoveFilters)?;
/// assert!(rewritten.transformed);
/// assert_eq!(rewritten.data.display_indent().to_string(),
///     "Projection: employee.name, employee.salary\n  TableScan: employee");
/// # Ok(())
/// # }
/// ```
///
/// See the [plan walking example] for a complete walkthrough, including
/// collecting tables and filter predicates from subqueries.
///
/// [`TreeNodeRewriter`]: datafusion_common::tree_node::TreeNodeRewriter
/// [plan walking example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/query_planning/plan_walk.rs
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum LogicalPlan {
    /// Evaluates an arbitrary list of expressions (essentially a
    /// SELECT with an expression list) on its input.
    Projection(Projection),
    /// Filters rows from its input that do not match an
    /// expression (essentially a WHERE clause with a predicate
    /// expression).
    ///
    /// Semantically, `<predicate>` is evaluated for each row of the
    /// input; If the value of `<predicate>` is true, the input row is
    /// passed to the output. If the value of `<predicate>` is false
    /// (or null), the row is discarded.
    Filter(Filter),
    /// Windows input based on a set of window spec and window
    /// function (e.g. SUM or RANK).  This is used to implement SQL
    /// window functions, and the `OVER` clause.
    ///
    /// See [`Window`] for more details
    Window(Window),
    /// Aggregates its input based on a set of grouping and aggregate
    /// expressions (e.g. SUM). This is used to implement SQL aggregates
    /// and `GROUP BY`.
    ///
    /// See [`Aggregate`] for more details
    Aggregate(Aggregate),
    /// Sorts its input according to a list of sort expressions. This
    /// is used to implement SQL `ORDER BY`
    Sort(Sort),
    /// Join two logical plans on one or more join columns.
    /// This is used to implement SQL `JOIN`
    Join(Join),
    /// Repartitions the input based on a partitioning scheme. This is
    /// used to add parallelism and is sometimes referred to as an
    /// "exchange" operator in other systems
    Repartition(Repartition),
    /// Union multiple inputs with the same schema into a single
    /// output stream. This is used to implement SQL `UNION [ALL]` and
    /// `INTERSECT [ALL]`.
    Union(Union),
    /// Produces rows from a [`TableSource`], used to implement SQL
    /// `FROM` tables or views.
    TableScan(TableScan),
    /// Produces no rows: An empty relation with an empty schema that
    /// produces 0 or 1 row. This is used to implement SQL `SELECT`
    /// that has no values in the `FROM` clause.
    EmptyRelation(EmptyRelation),
    /// Produces the output of running another query.  This is used to
    /// implement SQL subqueries
    Subquery(Subquery),
    /// Aliased relation provides, or changes, the name of a relation.
    SubqueryAlias(SubqueryAlias),
    /// Skip some number of rows, and then fetch some number of rows.
    Limit(Limit),
    /// A DataFusion [`Statement`] such as `SET VARIABLE` or `START TRANSACTION`
    Statement(Statement),
    /// Values expression. See
    /// [Postgres VALUES](https://www.postgresql.org/docs/current/queries-values.html)
    /// documentation for more details. This is used to implement SQL such as
    /// `VALUES (1, 2), (3, 4)`
    Values(Values),
    /// Produces a relation with string representations of
    /// various parts of the plan. This is used to implement SQL `EXPLAIN`.
    Explain(Explain),
    /// Runs the input, and prints annotated physical plan as a string
    /// with execution metric. This is used to implement SQL
    /// `EXPLAIN ANALYZE`.
    Analyze(Analyze),
    /// Extension operator defined outside of DataFusion. This is used
    /// to extend DataFusion with custom relational operations that
    Extension(Extension),
    /// Remove duplicate rows from the input. This is used to
    /// implement SQL `SELECT DISTINCT ...`.
    Distinct(Distinct),
    /// Data Manipulation Language (DML): Insert / Update / Delete
    Dml(DmlStatement),
    /// Data Definition Language (DDL): CREATE / DROP TABLES / VIEWS / SCHEMAS
    Ddl(DdlStatement),
    /// `COPY TO` for writing plan results to files
    Copy(CopyTo),
    /// A `SHOW`-class SQL statement: `SHOW TABLES`, `SHOW COLUMNS`,
    /// `SHOW FUNCTIONS`, `SHOW <variable>`, `SHOW CREATE TABLE`, and
    /// `DESCRIBE` (MySQL's alias for `SHOW COLUMNS FROM`).
    Show(Show),
    /// Unnest a column that contains a nested list type such as an
    /// ARRAY. This is used to implement SQL `UNNEST`
    Unnest(Unnest),
    /// A variadic query (e.g. "Recursive CTEs")
    RecursiveQuery(RecursiveQuery),
    /// Match each left row with at most one ordered row from the right input.
    /// This is used to implement SQL `ASOF JOIN`.
    AsOfJoin(AsOfJoin),
    /// A node of a SQL `WITH x AS MATERIALIZED (...)` CTE. See
    /// [`MaterializedCtePlan`].
    MaterializedCte(MaterializedCtePlan),
}

impl Default for LogicalPlan {
    fn default() -> Self {
        // `Default` is used as a transient placeholder on hot paths (e.g.
        // `Box`/`Arc` `map_elements`), so use a shared empty schema to avoid
        // allocating.
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(DFSchema::empty_ref()),
        })
    }
}

impl<'a> TreeNodeContainer<'a, Self> for LogicalPlan {
    fn apply_elements<F: FnMut(&'a Self) -> Result<TreeNodeRecursion>>(
        &'a self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        f(self)
    }

    fn map_elements<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        f(self)
    }
}

impl LogicalPlan {
    /// Get a reference to the logical plan's schema
    pub fn schema(&self) -> &DFSchemaRef {
        match self {
            LogicalPlan::EmptyRelation(EmptyRelation { schema, .. }) => schema,
            LogicalPlan::Values(Values { schema, .. }) => schema,
            LogicalPlan::TableScan(TableScan {
                projected_schema, ..
            }) => projected_schema,
            LogicalPlan::Projection(Projection { schema, .. }) => schema,
            LogicalPlan::Filter(Filter { input, .. }) => input.schema(),
            LogicalPlan::Distinct(Distinct::All(input)) => input.schema(),
            LogicalPlan::Distinct(Distinct::On(DistinctOn { schema, .. })) => schema,
            LogicalPlan::Window(Window { schema, .. }) => schema,
            LogicalPlan::Aggregate(Aggregate { schema, .. }) => schema,
            LogicalPlan::Sort(Sort { input, .. }) => input.schema(),
            LogicalPlan::Join(Join { schema, .. }) => schema,
            LogicalPlan::AsOfJoin(AsOfJoin { schema, .. }) => schema,
            LogicalPlan::Repartition(Repartition { input, .. }) => input.schema(),
            LogicalPlan::Limit(Limit { input, .. }) => input.schema(),
            LogicalPlan::Statement(statement) => statement.schema(),
            LogicalPlan::Subquery(Subquery { subquery, .. }) => subquery.schema(),
            LogicalPlan::SubqueryAlias(SubqueryAlias { schema, .. }) => schema,
            LogicalPlan::Explain(explain) => &explain.schema,
            LogicalPlan::Analyze(analyze) => &analyze.schema,
            LogicalPlan::Extension(extension) => extension.node.schema(),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => cte.schema(),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                scan.schema()
            }
            LogicalPlan::Union(Union { schema, .. }) => schema,
            LogicalPlan::Show(Show { output_schema, .. }) => output_schema,
            LogicalPlan::Dml(DmlStatement { output_schema, .. }) => output_schema,
            LogicalPlan::Copy(CopyTo { output_schema, .. }) => output_schema,
            LogicalPlan::Ddl(ddl) => ddl.schema(),
            LogicalPlan::Unnest(Unnest { schema, .. }) => schema,
            LogicalPlan::RecursiveQuery(RecursiveQuery { schema, .. }) => schema,
        }
    }

    /// Used for normalizing columns, as the fallback schemas to the main schema
    /// of the plan.
    pub fn fallback_normalize_schemas(&self) -> Vec<&DFSchema> {
        match self {
            LogicalPlan::Window(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::AsOfJoin(_) => self
                .inputs()
                .iter()
                .map(|input| input.schema().as_ref())
                .collect(),
            _ => vec![],
        }
    }

    /// Returns the (fixed) output schema for explain plans
    pub fn explain_schema() -> SchemaRef {
        SchemaRef::new(Schema::new(vec![
            Field::new("plan_type", DataType::Utf8, false),
            Field::new("plan", DataType::Utf8, false),
        ]))
    }

    /// Returns the (fixed) output schema for `DESCRIBE` plans
    pub fn describe_schema() -> Schema {
        information_schema::columns_schema(ColumnsDetail::Describe)
    }

    /// Returns all expressions (non-recursively) evaluated by the current
    /// logical plan node. This does not include expressions in any children.
    ///
    /// Note this method `clone`s all the expressions. When possible, the
    /// [`tree_node`] API should be used instead of this API.
    ///
    /// The returned expressions do not necessarily represent or even
    /// contributed to the output schema of this node. For example,
    /// `LogicalPlan::Filter` returns the filter expression even though the
    /// output of a Filter has the same columns as the input.
    ///
    /// The expressions do contain all the columns that are used by this plan,
    /// so if there are columns not referenced by these expressions then
    /// DataFusion's optimizer attempts to optimize them away.
    ///
    /// [`tree_node`]: crate::logical_plan::tree_node
    pub fn expressions(self: &LogicalPlan) -> Vec<Expr> {
        let mut exprs = vec![];
        self.apply_expressions(|e| {
            exprs.push(e.clone());
            Ok(TreeNodeRecursion::Continue)
        })
        // closure always returns OK
        .unwrap();
        exprs
    }

    /// Returns all the out reference(correlated) expressions (recursively) in the current
    /// logical plan nodes and all its descendant nodes.
    pub fn all_out_ref_exprs(self: &LogicalPlan) -> Vec<Expr> {
        let mut exprs = vec![];
        self.apply_expressions(|e| {
            for e in find_out_reference_exprs(e) {
                if !exprs.contains(&e) {
                    exprs.push(e)
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        // closure always returns OK
        .unwrap();
        self.inputs()
            .into_iter()
            .flat_map(|child| child.all_out_ref_exprs())
            .for_each(|e| {
                if !exprs.contains(&e) {
                    exprs.push(e)
                }
            });
        exprs
    }

    /// Returns all inputs / children of this `LogicalPlan` node.
    ///
    /// Note does not include inputs to inputs, or subqueries.
    pub fn inputs(&self) -> Vec<&LogicalPlan> {
        match self {
            LogicalPlan::Projection(Projection { input, .. }) => vec![input],
            LogicalPlan::Filter(Filter { input, .. }) => vec![input],
            LogicalPlan::Repartition(Repartition { input, .. }) => vec![input],
            LogicalPlan::Window(Window { input, .. }) => vec![input],
            LogicalPlan::Aggregate(Aggregate { input, .. }) => vec![input],
            LogicalPlan::Sort(Sort { input, .. }) => vec![input],
            LogicalPlan::Join(Join { left, right, .. }) => vec![left, right],
            LogicalPlan::AsOfJoin(AsOfJoin { left, right, .. }) => {
                vec![left, right]
            }
            LogicalPlan::Limit(Limit { input, .. }) => vec![input],
            LogicalPlan::Subquery(Subquery { subquery, .. }) => vec![subquery],
            LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => vec![input],
            LogicalPlan::Extension(extension) => extension.node.inputs(),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                vec![cte.body(), cte.continuation()]
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => vec![],
            LogicalPlan::Union(Union { inputs, .. }) => {
                inputs.iter().map(|arc| arc.as_ref()).collect()
            }
            LogicalPlan::Distinct(
                Distinct::All(input) | Distinct::On(DistinctOn { input, .. }),
            ) => vec![input],
            LogicalPlan::Explain(explain) => vec![&explain.plan],
            LogicalPlan::Analyze(analyze) => vec![&analyze.input],
            LogicalPlan::Dml(write) => vec![&write.input],
            LogicalPlan::Copy(copy) => vec![&copy.input],
            LogicalPlan::Ddl(ddl) => ddl.inputs(),
            LogicalPlan::Unnest(Unnest { input, .. }) => vec![input],
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                static_term,
                recursive_term,
                ..
            }) => vec![static_term, recursive_term],
            LogicalPlan::Statement(stmt) => stmt.inputs(),
            // plans without inputs
            LogicalPlan::TableScan { .. }
            | LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::Values { .. }
            | LogicalPlan::Show(_) => vec![],
        }
    }

    /// returns all `Using` join columns in a logical plan
    pub fn using_columns(&self) -> Result<Vec<HashSet<Column>>, DataFusionError> {
        let mut using_columns: Vec<HashSet<Column>> = vec![];

        self.apply_with_subqueries(|plan| {
            let on = match plan {
                LogicalPlan::Join(Join {
                    join_constraint: JoinConstraint::Using,
                    on,
                    ..
                })
                | LogicalPlan::AsOfJoin(AsOfJoin {
                    join_constraint: JoinConstraint::Using,
                    on,
                    ..
                }) => Some(on),
                _ => None,
            };
            if let Some(on) = on {
                // The join keys in using-join must be columns.
                let columns = on.iter().try_fold(
                    HashSet::with_capacity(on.len() * 2),
                    |mut accumu, (l, r)| {
                        let Some(l) = l.get_as_join_column() else {
                            return internal_err!(
                                "Invalid join key. Expected column, found {l:?}"
                            );
                        };
                        let Some(r) = r.get_as_join_column() else {
                            return internal_err!(
                                "Invalid join key. Expected column, found {r:?}"
                            );
                        };
                        accumu.insert(l.to_owned());
                        accumu.insert(r.to_owned());
                        Result::<_, DataFusionError>::Ok(accumu)
                    },
                )?;
                using_columns.push(columns);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;

        Ok(using_columns)
    }

    /// returns the first output expression of this `LogicalPlan` node.
    pub fn head_output_expr(&self) -> Result<Option<Expr>> {
        match self {
            LogicalPlan::Projection(projection) => {
                Ok(Some(projection.expr.as_slice()[0].clone()))
            }
            LogicalPlan::Aggregate(agg) => {
                if agg.group_expr.is_empty() {
                    Ok(Some(agg.aggr_expr.as_slice()[0].clone()))
                } else {
                    Ok(Some(agg.group_expr.as_slice()[0].clone()))
                }
            }
            LogicalPlan::Distinct(Distinct::On(DistinctOn { select_expr, .. })) => {
                Ok(Some(select_expr[0].clone()))
            }
            LogicalPlan::Filter(Filter { input, .. })
            | LogicalPlan::Distinct(Distinct::All(input))
            | LogicalPlan::Sort(Sort { input, .. })
            | LogicalPlan::Limit(Limit { input, .. })
            | LogicalPlan::Repartition(Repartition { input, .. })
            | LogicalPlan::Window(Window { input, .. }) => input.head_output_expr(),
            LogicalPlan::Join(Join {
                left,
                right,
                join_type,
                ..
            }) => match join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    if left.schema().fields().is_empty() {
                        right.head_output_expr()
                    } else {
                        left.head_output_expr()
                    }
                }
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    left.head_output_expr()
                }
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                    right.head_output_expr()
                }
            },
            LogicalPlan::AsOfJoin(AsOfJoin { left, .. }) => left.head_output_expr(),
            LogicalPlan::RecursiveQuery(RecursiveQuery { static_term, .. }) => {
                static_term.head_output_expr()
            }
            LogicalPlan::Union(union) => Ok(Some(Expr::Column(Column::from(
                union.schema.qualified_field(0),
            )))),
            LogicalPlan::TableScan(table) => Ok(Some(Expr::Column(Column::from(
                table.projected_schema.qualified_field(0),
            )))),
            LogicalPlan::SubqueryAlias(subquery_alias) => {
                let expr_opt = subquery_alias.input.head_output_expr()?;
                expr_opt
                    .map(|expr| {
                        Ok(Expr::Column(create_col_from_scalar_expr(
                            &expr,
                            subquery_alias.alias.to_string(),
                        )?))
                    })
                    .map_or(Ok(None), |v| v.map(Some))
            }
            // A materialized CTE outputs the output of its continuation.
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                cte.continuation().head_output_expr()
            }
            LogicalPlan::Extension(_)
            | LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => Ok(None),
            LogicalPlan::Subquery(_) => Ok(None),
            LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Unnest(_) => Ok(None),
        }
    }

    /// Recomputes schema and type information for this LogicalPlan if needed.
    ///
    /// Some `LogicalPlan`s may need to recompute their schema if the number or
    /// type of expressions have been changed (for example due to type
    /// coercion). For example [`LogicalPlan::Projection`]s schema depends on
    /// its expressions.
    ///
    /// Some `LogicalPlan`s schema is unaffected by any changes to their
    /// expressions. For example [`LogicalPlan::Filter`] schema is always the
    /// same as its input schema.
    ///
    /// This is useful after modifying a plans `Expr`s (or input plans) via
    /// methods such as [Self::map_children] and [Self::map_expressions]. Unlike
    /// [Self::with_new_exprs], this method does not require a new set of
    /// expressions or inputs plans.
    ///
    /// # Return value
    /// Returns an error if there is some issue recomputing the schema.
    ///
    /// # Notes
    ///
    /// * Does not recursively recompute schema for input (child) plans.
    pub fn recompute_schema(self) -> Result<Self> {
        match self {
            // Since expr may be different than the previous expr, schema of the projection
            // may change. We need to use try_new method instead of try_new_with_schema method.
            LogicalPlan::Projection(Projection {
                expr,
                input,
                schema: _,
            }) => Projection::try_new(expr, input).map(LogicalPlan::Projection),
            LogicalPlan::Dml(_) => Ok(self),
            LogicalPlan::Copy(_) => Ok(self),
            LogicalPlan::Values(Values { schema, values }) => {
                // todo it isn't clear why the schema is not recomputed here
                Ok(LogicalPlan::Values(Values { schema, values }))
            }
            LogicalPlan::Filter(Filter { predicate, input }) => {
                Filter::try_new(predicate, input).map(LogicalPlan::Filter)
            }
            LogicalPlan::Repartition(_) => Ok(self),
            LogicalPlan::Window(Window {
                input,
                window_expr,
                schema: _,
            }) => Window::try_new(window_expr, input).map(LogicalPlan::Window),
            LogicalPlan::Aggregate(Aggregate {
                input,
                group_expr,
                aggr_expr,
                schema: _,
            }) => Aggregate::try_new(input, group_expr, aggr_expr)
                .map(LogicalPlan::Aggregate),
            LogicalPlan::Sort(_) => Ok(self),
            LogicalPlan::Join(Join {
                left,
                right,
                filter,
                join_type,
                join_constraint,
                on,
                schema: _,
                null_equality,
                null_aware,
                null_aware_value_keys,
            }) => {
                let schema =
                    build_join_schema(left.schema(), right.schema(), &join_type)?;

                let new_on: Vec<_> = on
                    .into_iter()
                    .map(|equi_expr| {
                        // SimplifyExpression rule may add alias to the equi_expr.
                        (equi_expr.0.unalias(), equi_expr.1.unalias())
                    })
                    .collect();

                Ok(LogicalPlan::Join(Join {
                    left,
                    right,
                    join_type,
                    join_constraint,
                    on: new_on,
                    filter,
                    schema: DFSchemaRef::new(schema),
                    null_equality,
                    null_aware,
                    null_aware_value_keys,
                }))
            }
            LogicalPlan::AsOfJoin(AsOfJoin {
                left,
                right,
                on,
                match_condition,
                join_constraint,
                schema: _,
            }) => Ok(LogicalPlan::AsOfJoin(AsOfJoin::try_new(
                left,
                right,
                on.into_iter()
                    .map(|(left, right)| (left.unalias(), right.unalias()))
                    .collect(),
                AsOfMatch {
                    left: match_condition.left.unalias(),
                    op: match_condition.op,
                    right: match_condition.right.unalias(),
                },
                join_constraint,
            )?)),
            LogicalPlan::Subquery(_) => Ok(self),
            LogicalPlan::SubqueryAlias(SubqueryAlias {
                input,
                alias,
                schema: _,
            }) => SubqueryAlias::try_new(input, alias).map(LogicalPlan::SubqueryAlias),
            LogicalPlan::Limit(_) => Ok(self),
            LogicalPlan::Ddl(_) => Ok(self),
            // A `Cte` takes the schema of its continuation, and does not store
            // it. The schema of a `Scan` is fixed by the columns of the CTE
            // body that the scan reads.
            LogicalPlan::MaterializedCte(_) => Ok(self),
            LogicalPlan::Extension(Extension { node }) => {
                // todo make an API that does not require cloning
                // This requires a copy of the extension nodes expressions and inputs
                let expr = node.expressions();
                let inputs: Vec<_> = node.inputs().into_iter().cloned().collect();
                Ok(LogicalPlan::Extension(Extension {
                    node: node.with_exprs_and_inputs(expr, inputs)?,
                }))
            }
            LogicalPlan::Union(Union { inputs, schema }) => {
                let first_input_schema = inputs[0].schema();
                if schema.fields().len() == first_input_schema.fields().len() {
                    // If inputs are not pruned do not change schema
                    Ok(LogicalPlan::Union(Union { inputs, schema }))
                } else {
                    // A note on `Union`s constructed via `try_new_by_name`:
                    //
                    // At this point, the schema for each input should have
                    // the same width. Thus, we do not need to save whether a
                    // `Union` was created `BY NAME`, and can safely rely on the
                    // `try_new` initializer to derive the new schema based on
                    // column positions.
                    Ok(LogicalPlan::Union(Union::try_new(inputs)?))
                }
            }
            LogicalPlan::Distinct(distinct) => {
                let distinct = match distinct {
                    Distinct::All(input) => Distinct::All(input),
                    Distinct::On(DistinctOn {
                        on_expr,
                        select_expr,
                        sort_expr,
                        input,
                        schema: _,
                    }) => Distinct::On(DistinctOn::try_new(
                        on_expr,
                        select_expr,
                        sort_expr,
                        input,
                    )?),
                };
                Ok(LogicalPlan::Distinct(distinct))
            }
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                name,
                static_term,
                recursive_term,
                is_distinct,
                schema: _,
            }) => RecursiveQuery::try_new(name, static_term, recursive_term, is_distinct)
                .map(LogicalPlan::RecursiveQuery),
            LogicalPlan::Analyze(_) => Ok(self),
            LogicalPlan::Explain(_) => Ok(self),
            LogicalPlan::TableScan(_) => Ok(self),
            LogicalPlan::EmptyRelation(_) => Ok(self),
            LogicalPlan::Statement(_) => Ok(self),
            LogicalPlan::Show(_) => Ok(self),
            LogicalPlan::Unnest(Unnest {
                input,
                exec_columns,
                options,
                ..
            }) => {
                // Update schema with unnested column type.
                unnest_with_options(Arc::unwrap_or_clone(input), exec_columns, options)
            }
        }
    }

    /// Returns a new `LogicalPlan` based on `self` with inputs and
    /// expressions replaced.
    ///
    /// Note this method creates an entirely new node, which requires a large
    /// amount of clone'ing. When possible, the [`tree_node`] API should be used
    /// instead of this API.
    ///
    /// The exprs correspond to the same order of expressions returned
    /// by [`Self::expressions`]. This function is used by optimizers
    /// to rewrite plans using the following pattern:
    ///
    /// [`tree_node`]: crate::logical_plan::tree_node
    ///
    /// ```text
    /// let new_inputs = optimize_children(..., plan, props);
    ///
    /// // get the plans expressions to optimize
    /// let exprs = plan.expressions();
    ///
    /// // potentially rewrite plan expressions
    /// let rewritten_exprs = rewrite_exprs(exprs);
    ///
    /// // create new plan using rewritten_exprs in same position
    /// let new_plan = plan.new_with_exprs(rewritten_exprs, new_inputs);
    /// ```
    pub fn with_new_exprs(
        &self,
        mut expr: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<LogicalPlan> {
        match self {
            // Since expr may be different than the previous expr, schema of the projection
            // may change. We need to use try_new method instead of try_new_with_schema method.
            LogicalPlan::Projection(Projection { .. }) => {
                let input = self.only_input(inputs)?;
                Projection::try_new(expr, Arc::new(input)).map(LogicalPlan::Projection)
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op,
                ..
            }) => {
                let input = self.only_input(inputs)?;
                let op = match op {
                    WriteOp::MergeInto(merge_op) => {
                        WriteOp::MergeInto(Box::new(merge_op.with_new_exprs(expr)?))
                    }
                    other => {
                        self.assert_no_expressions(expr)?;
                        other.clone()
                    }
                };
                Ok(LogicalPlan::Dml(DmlStatement::new(
                    table_name.clone(),
                    Arc::clone(target),
                    op,
                    Arc::new(input),
                )))
            }
            LogicalPlan::Copy(CopyTo {
                input: _,
                output_url,
                file_type,
                options,
                partition_by,
                output_schema: _,
            }) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Copy(CopyTo::new(
                    Arc::new(input),
                    output_url.clone(),
                    partition_by.clone(),
                    Arc::clone(file_type),
                    options.clone(),
                )))
            }
            LogicalPlan::Values(Values { schema, .. }) => {
                self.assert_no_inputs(inputs)?;
                Ok(LogicalPlan::Values(Values {
                    schema: Arc::clone(schema),
                    values: expr
                        .chunks_exact(schema.fields().len())
                        .map(|s| s.to_vec())
                        .collect(),
                }))
            }
            LogicalPlan::Filter { .. } => {
                let predicate = self.only_expr(expr)?;
                let input = self.only_input(inputs)?;

                Filter::try_new(predicate, Arc::new(input)).map(LogicalPlan::Filter)
            }
            LogicalPlan::Repartition(Repartition {
                partitioning_scheme,
                ..
            }) => match partitioning_scheme {
                Partitioning::RoundRobinBatch(n) => {
                    self.assert_no_expressions(expr)?;
                    let input = self.only_input(inputs)?;
                    Ok(LogicalPlan::Repartition(Repartition {
                        partitioning_scheme: Partitioning::RoundRobinBatch(*n),
                        input: Arc::new(input),
                    }))
                }
                Partitioning::Hash(_, n) => {
                    let input = self.only_input(inputs)?;
                    Ok(LogicalPlan::Repartition(Repartition {
                        partitioning_scheme: Partitioning::Hash(expr, *n),
                        input: Arc::new(input),
                    }))
                }
                Partitioning::Range(range) => {
                    if expr.len() != range.ordering().len() {
                        return internal_err!(
                            "Incorrect number of expressions for Range partitioning"
                        );
                    }
                    let input = self.only_input(inputs)?;
                    let ordering = range
                        .ordering()
                        .iter()
                        .zip(expr)
                        .map(|(sort_expr, expr)| SortExpr {
                            expr,
                            asc: sort_expr.asc,
                            nulls_first: sort_expr.nulls_first,
                        })
                        .collect();
                    let range = RangePartitioning::try_new(
                        ordering,
                        range.split_points().to_vec(),
                    )?;
                    Ok(LogicalPlan::Repartition(Repartition {
                        partitioning_scheme: Partitioning::Range(range),
                        input: Arc::new(input),
                    }))
                }
                Partitioning::DistributeBy(_) => {
                    let input = self.only_input(inputs)?;
                    Ok(LogicalPlan::Repartition(Repartition {
                        partitioning_scheme: Partitioning::DistributeBy(expr),
                        input: Arc::new(input),
                    }))
                }
            },
            LogicalPlan::Window(Window { window_expr, .. }) => {
                assert_eq!(window_expr.len(), expr.len());
                let input = self.only_input(inputs)?;
                Window::try_new(expr, Arc::new(input)).map(LogicalPlan::Window)
            }
            LogicalPlan::Aggregate(Aggregate { group_expr, .. }) => {
                let input = self.only_input(inputs)?;
                // group exprs are the first expressions
                let agg_expr = expr.split_off(group_expr.len());

                Aggregate::try_new(Arc::new(input), expr, agg_expr)
                    .map(LogicalPlan::Aggregate)
            }
            LogicalPlan::Sort(Sort {
                expr: sort_expr,
                fetch,
                ..
            }) => {
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Sort(Sort {
                    expr: expr
                        .into_iter()
                        .zip(sort_expr.iter())
                        .map(|(expr, sort)| sort.with_expr(expr))
                        .collect(),
                    input: Arc::new(input),
                    fetch: *fetch,
                }))
            }
            LogicalPlan::Join(Join {
                join_type,
                join_constraint,
                on,
                null_equality,
                null_aware,
                null_aware_value_keys,
                ..
            }) => {
                let (left, right) = self.only_two_inputs(inputs)?;
                let schema = build_join_schema(left.schema(), right.schema(), join_type)?;

                let equi_expr_count = on.len() * 2;
                assert!(expr.len() >= equi_expr_count);

                // Assume that the last expr, if any,
                // is the filter_expr (non equality predicate from ON clause)
                let filter_expr = if expr.len() > equi_expr_count {
                    expr.pop()
                } else {
                    None
                };

                // The first part of expr is equi-exprs,
                // and the struct of each equi-expr is like `left-expr = right-expr`.
                assert_eq!(expr.len(), equi_expr_count);
                let mut new_on = Vec::with_capacity(on.len());
                let mut iter = expr.into_iter();
                while let Some(left) = iter.next() {
                    let Some(right) = iter.next() else {
                        internal_err!(
                            "Expected a pair of expressions to construct the join on expression"
                        )?
                    };

                    // SimplifyExpression rule may add alias to the equi_expr.
                    new_on.push((left.unalias(), right.unalias()));
                }

                Ok(LogicalPlan::Join(Join {
                    left: Arc::new(left),
                    right: Arc::new(right),
                    join_type: *join_type,
                    join_constraint: *join_constraint,
                    on: new_on,
                    filter: filter_expr,
                    schema: DFSchemaRef::new(schema),
                    null_equality: *null_equality,
                    null_aware: *null_aware,
                    null_aware_value_keys: *null_aware_value_keys,
                }))
            }
            LogicalPlan::AsOfJoin(AsOfJoin {
                on,
                match_condition,
                join_constraint,
                ..
            }) => {
                let (left, right) = self.only_two_inputs(inputs)?;
                let expected = on.len() * 2 + 2;
                assert_eq_or_internal_err!(
                    expected,
                    expr.len(),
                    "Invalid number of new ASOF join expressions: expected {}, got {}",
                    expected,
                    expr.len()
                );

                let mut iter = expr.into_iter();
                let mut new_on = Vec::with_capacity(on.len());
                for _ in 0..on.len() {
                    let left = iter.next().expect("expression count checked").unalias();
                    let right = iter.next().expect("expression count checked").unalias();
                    new_on.push((left, right));
                }
                let match_left = iter.next().expect("expression count checked").unalias();
                let match_right =
                    iter.next().expect("expression count checked").unalias();

                Ok(LogicalPlan::AsOfJoin(AsOfJoin::try_new(
                    Arc::new(left),
                    Arc::new(right),
                    new_on,
                    AsOfMatch {
                        left: match_left,
                        op: match_condition.op,
                        right: match_right,
                    },
                    *join_constraint,
                )?))
            }
            LogicalPlan::Subquery(Subquery {
                outer_ref_columns,
                spans,
                ..
            }) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                let subquery = LogicalPlanBuilder::from(input).build()?;
                Ok(LogicalPlan::Subquery(Subquery {
                    subquery: Arc::new(subquery),
                    outer_ref_columns: outer_ref_columns.clone(),
                    spans: spans.clone(),
                }))
            }
            LogicalPlan::SubqueryAlias(SubqueryAlias { alias, .. }) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                SubqueryAlias::try_new(Arc::new(input), alias.clone())
                    .map(LogicalPlan::SubqueryAlias)
            }
            LogicalPlan::Limit(Limit { skip, fetch, .. }) => {
                let old_expr_len = skip.iter().chain(fetch.iter()).count();
                assert_eq_or_internal_err!(
                    old_expr_len,
                    expr.len(),
                    "Invalid number of new Limit expressions: expected {}, got {}",
                    old_expr_len,
                    expr.len()
                );
                // `LogicalPlan::expressions()` returns in [skip, fetch] order, so we can pop from the end.
                let new_fetch = fetch.as_ref().and_then(|_| expr.pop());
                let new_skip = skip.as_ref().and_then(|_| expr.pop());
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Limit(Limit {
                    skip: new_skip.map(Box::new),
                    fetch: new_fetch.map(Box::new),
                    input: Arc::new(input),
                }))
            }
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
                name,
                if_not_exists,
                or_replace,
                column_defaults,
                temporary,
                ..
            })) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                    CreateMemoryTable {
                        input: Arc::new(input),
                        constraints: Constraints::default(),
                        name: name.clone(),
                        if_not_exists: *if_not_exists,
                        or_replace: *or_replace,
                        column_defaults: column_defaults.clone(),
                        temporary: *temporary,
                    },
                )))
            }
            LogicalPlan::Ddl(DdlStatement::CreateView(CreateView {
                name,
                or_replace,
                definition,
                temporary,
                ..
            })) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Ddl(DdlStatement::CreateView(CreateView {
                    input: Arc::new(input),
                    name: name.clone(),
                    or_replace: *or_replace,
                    temporary: *temporary,
                    definition: definition.clone(),
                })))
            }
            LogicalPlan::Extension(e) => Ok(LogicalPlan::Extension(Extension {
                node: e.node.with_exprs_and_inputs(expr, inputs)?,
            })),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.assert_no_expressions(expr)?;
                let (body, continuation) = self.only_two_inputs(inputs)?;
                // The scans are not checked. See the documentation of
                // `materialized_cte`.
                Ok(cte
                    .with_new_inputs_unchecked(Arc::new(body), Arc::new(continuation))
                    .into())
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {
                self.assert_no_expressions(expr)?;
                self.assert_no_inputs(inputs)?;
                Ok(self.clone())
            }
            LogicalPlan::Union(Union { schema, .. }) => {
                self.assert_no_expressions(expr)?;
                let input_schema = inputs[0].schema();
                // If inputs are not pruned do not change schema.
                let schema = if schema.fields().len() == input_schema.fields().len() {
                    Arc::clone(schema)
                } else {
                    Arc::clone(input_schema)
                };
                Ok(LogicalPlan::Union(Union {
                    inputs: inputs.into_iter().map(Arc::new).collect(),
                    schema,
                }))
            }
            LogicalPlan::Distinct(distinct) => {
                let distinct = match distinct {
                    Distinct::All(_) => {
                        self.assert_no_expressions(expr)?;
                        let input = self.only_input(inputs)?;
                        Distinct::All(Arc::new(input))
                    }
                    Distinct::On(DistinctOn {
                        on_expr,
                        select_expr,
                        ..
                    }) => {
                        let input = self.only_input(inputs)?;
                        let sort_expr = expr.split_off(on_expr.len() + select_expr.len());
                        let select_expr = expr.split_off(on_expr.len());
                        assert!(
                            sort_expr.is_empty(),
                            "with_new_exprs for Distinct does not support sort expressions"
                        );
                        Distinct::On(DistinctOn::try_new(
                            expr,
                            select_expr,
                            None, // no sort expressions accepted
                            Arc::new(input),
                        )?)
                    }
                };
                Ok(LogicalPlan::Distinct(distinct))
            }
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                name, is_distinct, ..
            }) => {
                self.assert_no_expressions(expr)?;
                let (static_term, recursive_term) = self.only_two_inputs(inputs)?;
                RecursiveQuery::try_new(
                    name.clone(),
                    Arc::new(static_term),
                    Arc::new(recursive_term),
                    *is_distinct,
                )
                .map(LogicalPlan::RecursiveQuery)
            }
            LogicalPlan::Analyze(a) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Analyze(Analyze {
                    verbose: a.verbose,
                    format: a.format.clone(),
                    schema: Arc::clone(&a.schema),
                    input: Arc::new(input),
                    analyze_level: a.analyze_level,
                    analyze_categories: a.analyze_categories.clone(),
                }))
            }
            LogicalPlan::Explain(e) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Explain(Explain {
                    verbose: e.verbose,
                    plan: Arc::new(input),
                    explain_format: e.explain_format.clone(),
                    stringified_plans: e.stringified_plans.clone(),
                    schema: Arc::clone(&e.schema),
                    logical_optimization_succeeded: e.logical_optimization_succeeded,
                    show_statistics: e.show_statistics,
                }))
            }
            LogicalPlan::Statement(Statement::Prepare(Prepare {
                name, fields, ..
            })) => {
                self.assert_no_expressions(expr)?;
                let input = self.only_input(inputs)?;
                Ok(LogicalPlan::Statement(Statement::Prepare(Prepare {
                    name: name.clone(),
                    fields: fields.clone(),
                    input: Arc::new(input),
                })))
            }
            LogicalPlan::Statement(Statement::Execute(Execute { name, .. })) => {
                self.assert_no_inputs(inputs)?;
                Ok(LogicalPlan::Statement(Statement::Execute(Execute {
                    name: name.clone(),
                    parameters: expr,
                })))
            }
            LogicalPlan::TableScan(ts) => {
                self.assert_no_inputs(inputs)?;
                Ok(LogicalPlan::TableScan(TableScan {
                    filters: expr,
                    ..ts.clone()
                }))
            }
            LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Show(_) => {
                // All of these plan types have no inputs / exprs so should not be called
                self.assert_no_expressions(expr)?;
                self.assert_no_inputs(inputs)?;
                Ok(self.clone())
            }
            LogicalPlan::Unnest(Unnest {
                exec_columns: columns,
                options,
                ..
            }) => {
                let exec_columns = if expr.is_empty() {
                    columns.clone()
                } else {
                    expr.into_iter()
                        .map(|e| match e {
                            Expr::Column(c) => Ok(c),
                            other => internal_err!(
                                "Expected Expr::Column for Unnest exec_columns, got {other:?}"
                            ),
                        })
                        .collect::<Result<Vec<_>>>()?
                };
                let input = self.only_input(inputs)?;
                Ok(unnest_with_options(input, exec_columns, options.clone())?)
            }
        }
    }

    /// checks that the plan conforms to the listed invariant level, returning an Error if not
    pub fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        match check {
            InvariantLevel::Always => assert_always_invariants_at_current_node(self),
            InvariantLevel::Executable => assert_executable_invariants(self),
        }
    }

    /// Helper for [Self::with_new_exprs] to use when no expressions are expected.
    #[inline]
    #[expect(clippy::needless_pass_by_value)] // expr is moved intentionally to ensure it's not used again
    fn assert_no_expressions(&self, expr: Vec<Expr>) -> Result<()> {
        assert_or_internal_err!(
            expr.is_empty(),
            "{self:?} should have no exprs, got {:?}",
            expr
        );
        Ok(())
    }

    /// Helper for [Self::with_new_exprs] to use when no inputs are expected.
    #[inline]
    #[expect(clippy::needless_pass_by_value)] // inputs is moved intentionally to ensure it's not used again
    fn assert_no_inputs(&self, inputs: Vec<LogicalPlan>) -> Result<()> {
        assert_or_internal_err!(
            inputs.is_empty(),
            "{self:?} should have no inputs, got: {:?}",
            inputs
        );
        Ok(())
    }

    /// Helper for [Self::with_new_exprs] to use when exactly one expression is expected.
    #[inline]
    fn only_expr(&self, mut expr: Vec<Expr>) -> Result<Expr> {
        assert_eq_or_internal_err!(
            expr.len(),
            1,
            "{self:?} should have exactly one expr, got {:?}",
            &expr
        );
        Ok(expr.remove(0))
    }

    /// Helper for [Self::with_new_exprs] to use when exactly one input is expected.
    #[inline]
    fn only_input(&self, mut inputs: Vec<LogicalPlan>) -> Result<LogicalPlan> {
        assert_eq_or_internal_err!(
            inputs.len(),
            1,
            "{self:?} should have exactly one input, got {:?}",
            &inputs
        );
        Ok(inputs.remove(0))
    }

    /// Helper for [Self::with_new_exprs] to use when exactly two inputs are expected.
    #[inline]
    fn only_two_inputs(
        &self,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<(LogicalPlan, LogicalPlan)> {
        assert_eq_or_internal_err!(
            inputs.len(),
            2,
            "{self:?} should have exactly two inputs, got {:?}",
            &inputs
        );
        let right = inputs.remove(1);
        let left = inputs.remove(0);
        Ok((left, right))
    }

    /// Replaces placeholder param values (like `$1`, `$2`) in [`LogicalPlan`]
    /// with the specified `param_values`.
    ///
    /// [`Prepare`] statements are converted to
    /// their inner logical plan for execution.
    ///
    /// # Example
    /// ```
    /// # use arrow::datatypes::{Field, Schema, DataType};
    /// use datafusion_common::ScalarValue;
    /// # use datafusion_expr::{lit, col, LogicalPlanBuilder, logical_plan::table_scan, placeholder};
    /// # let schema = Schema::new(vec![
    /// #     Field::new("id", DataType::Int32, false),
    /// # ]);
    /// // Build SELECT * FROM t1 WHERE id = $1
    /// let plan = table_scan(Some("t1"), &schema, None).unwrap()
    ///     .filter(col("id").eq(placeholder("$1"))).unwrap()
    ///     .build().unwrap();
    ///
    /// assert_eq!(
    ///   "Filter: t1.id = $1\
    ///   \n  TableScan: t1",
    ///   plan.display_indent().to_string()
    /// );
    ///
    /// // Fill in the parameter $1 with a literal 3
    /// let plan = plan.with_param_values(vec![
    ///   ScalarValue::from(3i32) // value at index 0 --> $1
    /// ]).unwrap();
    ///
    /// assert_eq!(
    ///    "Filter: t1.id = Int32(3)\
    ///    \n  TableScan: t1",
    ///    plan.display_indent().to_string()
    ///  );
    ///
    /// // Note you can also used named parameters
    /// // Build SELECT * FROM t1 WHERE id = $my_param
    /// let plan = table_scan(Some("t1"), &schema, None).unwrap()
    ///     .filter(col("id").eq(placeholder("$my_param"))).unwrap()
    ///     .build().unwrap()
    ///     // Fill in the parameter $my_param with a literal 3
    ///     .with_param_values(vec![
    ///       ("my_param", ScalarValue::from(3i32)),
    ///     ]).unwrap();
    ///
    /// assert_eq!(
    ///    "Filter: t1.id = Int32(3)\
    ///    \n  TableScan: t1",
    ///    plan.display_indent().to_string()
    ///  );
    /// ```
    pub fn with_param_values(
        self,
        param_values: impl Into<ParamValues>,
    ) -> Result<LogicalPlan> {
        let param_values = param_values.into();
        let plan_with_values = self.replace_params_with_values(&param_values)?;

        // unwrap Prepare
        Ok(
            if let LogicalPlan::Statement(Statement::Prepare(prepare_lp)) =
                plan_with_values
            {
                param_values.verify_fields(&prepare_lp.fields)?;
                // try and take ownership of the input if is not shared, clone otherwise
                Arc::unwrap_or_clone(prepare_lp.input)
            } else {
                plan_with_values
            },
        )
    }

    /// Returns the maximum number of rows that this plan can output, if known.
    ///
    /// If `None`, the plan can return any number of rows.
    /// If `Some(n)` then the plan can return at most `n` rows but may return fewer.
    pub fn max_rows(self: &LogicalPlan) -> Option<usize> {
        match self {
            LogicalPlan::Projection(Projection { input, .. }) => input.max_rows(),
            LogicalPlan::Filter(filter) => {
                if filter.is_scalar() {
                    Some(1)
                } else {
                    filter.input.max_rows()
                }
            }
            LogicalPlan::Window(Window { input, .. }) => input.max_rows(),
            LogicalPlan::Aggregate(Aggregate {
                input, group_expr, ..
            }) => {
                // Empty group_expr will return Some(1)
                if group_expr
                    .iter()
                    .all(|expr| matches!(expr, Expr::Literal(_, _)))
                {
                    Some(1)
                } else {
                    input.max_rows()
                }
            }
            LogicalPlan::Sort(Sort { input, fetch, .. }) => {
                match (fetch, input.max_rows()) {
                    (Some(fetch_limit), Some(input_max)) => {
                        Some(input_max.min(*fetch_limit))
                    }
                    (Some(fetch_limit), None) => Some(*fetch_limit),
                    (None, Some(input_max)) => Some(input_max),
                    (None, None) => None,
                }
            }
            LogicalPlan::Join(Join {
                left,
                right,
                join_type,
                ..
            }) => match join_type {
                JoinType::Inner => Some(left.max_rows()? * right.max_rows()?),
                JoinType::Left | JoinType::Right | JoinType::Full => {
                    match (left.max_rows()?, right.max_rows()?, join_type) {
                        (0, 0, _) => Some(0),
                        (max_rows, 0, JoinType::Left | JoinType::Full) => Some(max_rows),
                        (0, max_rows, JoinType::Right | JoinType::Full) => Some(max_rows),
                        (left_max, right_max, _) => Some(left_max * right_max),
                    }
                }
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    left.max_rows()
                }
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                    right.max_rows()
                }
            },
            LogicalPlan::AsOfJoin(AsOfJoin { left, .. }) => left.max_rows(),
            LogicalPlan::Repartition(Repartition { input, .. }) => input.max_rows(),
            LogicalPlan::Union(Union { inputs, .. }) => {
                inputs.iter().try_fold(0usize, |mut acc, plan| {
                    acc += plan.max_rows()?;
                    Some(acc)
                })
            }
            LogicalPlan::TableScan(TableScan { fetch, .. }) => *fetch,
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row, ..
            }) => Some(usize::from(*produce_one_row)),
            LogicalPlan::RecursiveQuery(_) => None,
            LogicalPlan::Subquery(_) => None,
            LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => input.max_rows(),
            LogicalPlan::Limit(limit) => match limit.get_fetch_type() {
                Ok(FetchType::Literal(s)) => s,
                _ => None,
            },
            LogicalPlan::Distinct(
                Distinct::All(input) | Distinct::On(DistinctOn { input, .. }),
            ) => input.max_rows(),
            LogicalPlan::Values(v) => Some(v.values.len()),
            LogicalPlan::Unnest(_) => None,
            LogicalPlan::Ddl(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::MaterializedCte(_) => None,
        }
    }

    /// Returns a lower bound on the number of rows that this plan can output.
    ///
    /// A return value of `0` means that the plan may produce no rows. A positive
    /// value guarantees that the plan produces at least that many rows.
    ///
    /// See [`Self::max_rows`] for the corresponding upper bound.
    pub fn min_rows(&self) -> usize {
        match self {
            LogicalPlan::Projection(Projection { input, .. })
            | LogicalPlan::Window(Window { input, .. })
            | LogicalPlan::Repartition(Repartition { input, .. })
            | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => input.min_rows(),
            LogicalPlan::Filter(_) => 0,
            LogicalPlan::Aggregate(Aggregate { group_expr, .. }) => {
                // An ungrouped aggregate always produces one row, even for an
                // empty input.
                usize::from(group_expr.is_empty())
            }
            LogicalPlan::Sort(Sort { input, fetch, .. }) => fetch
                .map(|fetch| input.min_rows().min(fetch))
                .unwrap_or_else(|| input.min_rows()),
            LogicalPlan::Join(Join {
                left,
                right,
                on,
                filter,
                join_type,
                ..
            }) => match join_type {
                JoinType::Inner if on.is_empty() && filter.is_none() => {
                    left.min_rows().saturating_mul(right.min_rows())
                }
                JoinType::Left | JoinType::LeftMark => left.min_rows(),
                JoinType::Right | JoinType::RightMark => right.min_rows(),
                JoinType::Full => left.min_rows().max(right.min_rows()),
                JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti => 0,
            },
            LogicalPlan::AsOfJoin(AsOfJoin { left, .. }) => left.min_rows(),
            LogicalPlan::Union(Union { inputs, .. }) => inputs
                .iter()
                .fold(0, |rows, input| rows.saturating_add(input.min_rows())),
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row, ..
            }) => usize::from(*produce_one_row),
            LogicalPlan::Subquery(Subquery { subquery, .. }) => subquery.min_rows(),
            LogicalPlan::Limit(limit) => {
                match (limit.get_skip_type(), limit.get_fetch_type()) {
                    (Ok(SkipType::Literal(skip)), Ok(FetchType::Literal(fetch))) => fetch
                        .map(|fetch| {
                            limit.input.min_rows().saturating_sub(skip).min(fetch)
                        })
                        .unwrap_or_else(|| limit.input.min_rows().saturating_sub(skip)),
                    _ => 0,
                }
            }
            LogicalPlan::Distinct(
                Distinct::All(input) | Distinct::On(DistinctOn { input, .. }),
            ) => usize::from(input.min_rows() > 0),
            LogicalPlan::Values(values) => values.values.len(),
            LogicalPlan::TableScan(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::MaterializedCte(_) => 0,
        }
    }

    /// Returns the skip (offset) of this plan node, if it has one.
    ///
    /// [`LogicalPlan::Limit`] and [`LogicalPlan::TableScan`] may carry a skip
    /// value. All other variants return `Ok(None)`. Returns `Ok(None)` for a
    /// zero skip.
    pub fn skip(&self) -> Result<Option<usize>> {
        match self {
            LogicalPlan::Limit(limit) => match limit.get_skip_type()? {
                SkipType::Literal(0) => Ok(None),
                SkipType::Literal(n) => Ok(Some(n)),
                SkipType::UnsupportedExpr => Ok(None),
            },
            LogicalPlan::Sort(_) => Ok(None),
            LogicalPlan::TableScan(TableScan { skip, .. }) => Ok(skip.filter(|&n| n > 0)),
            LogicalPlan::Projection(_) => Ok(None),
            LogicalPlan::Filter(_) => Ok(None),
            LogicalPlan::Window(_) => Ok(None),
            LogicalPlan::Aggregate(_) => Ok(None),
            LogicalPlan::Join(_) => Ok(None),
            LogicalPlan::AsOfJoin(_) => Ok(None),
            LogicalPlan::Repartition(_) => Ok(None),
            LogicalPlan::Union(_) => Ok(None),
            LogicalPlan::EmptyRelation(_) => Ok(None),
            LogicalPlan::Subquery(_) => Ok(None),
            LogicalPlan::SubqueryAlias(_) => Ok(None),
            LogicalPlan::Statement(_) => Ok(None),
            LogicalPlan::Values(_) => Ok(None),
            LogicalPlan::Explain(_) => Ok(None),
            LogicalPlan::Analyze(_) => Ok(None),
            LogicalPlan::Extension(_) => Ok(None),
            LogicalPlan::MaterializedCte(_) => Ok(None),
            LogicalPlan::Distinct(_) => Ok(None),
            LogicalPlan::Dml(_) => Ok(None),
            LogicalPlan::Ddl(_) => Ok(None),
            LogicalPlan::Copy(_) => Ok(None),
            LogicalPlan::Show(_) => Ok(None),
            LogicalPlan::Unnest(_) => Ok(None),
            LogicalPlan::RecursiveQuery(_) => Ok(None),
        }
    }

    /// Returns the fetch (limit) of this plan node, if it has one.
    ///
    /// [`LogicalPlan::Sort`], [`LogicalPlan::TableScan`], and
    /// [`LogicalPlan::Limit`] may carry a fetch value; all other variants
    /// return `Ok(None)`.
    pub fn fetch(&self) -> Result<Option<usize>> {
        match self {
            LogicalPlan::Sort(Sort { fetch, .. }) => Ok(*fetch),
            LogicalPlan::TableScan(TableScan { fetch, .. }) => Ok(*fetch),
            LogicalPlan::Limit(limit) => match limit.get_fetch_type()? {
                FetchType::Literal(s) => Ok(s),
                FetchType::UnsupportedExpr => Ok(None),
            },
            LogicalPlan::Projection(_) => Ok(None),
            LogicalPlan::Filter(_) => Ok(None),
            LogicalPlan::Window(_) => Ok(None),
            LogicalPlan::Aggregate(_) => Ok(None),
            LogicalPlan::Join(_) => Ok(None),
            LogicalPlan::AsOfJoin(_) => Ok(None),
            LogicalPlan::Repartition(_) => Ok(None),
            LogicalPlan::Union(_) => Ok(None),
            LogicalPlan::EmptyRelation(_) => Ok(None),
            LogicalPlan::Subquery(_) => Ok(None),
            LogicalPlan::SubqueryAlias(_) => Ok(None),
            LogicalPlan::Statement(_) => Ok(None),
            LogicalPlan::Values(_) => Ok(None),
            LogicalPlan::Explain(_) => Ok(None),
            LogicalPlan::Analyze(_) => Ok(None),
            LogicalPlan::Extension(_) => Ok(None),
            LogicalPlan::MaterializedCte(_) => Ok(None),
            LogicalPlan::Distinct(_) => Ok(None),
            LogicalPlan::Dml(_) => Ok(None),
            LogicalPlan::Ddl(_) => Ok(None),
            LogicalPlan::Copy(_) => Ok(None),
            LogicalPlan::Show(_) => Ok(None),
            LogicalPlan::Unnest(_) => Ok(None),
            LogicalPlan::RecursiveQuery(_) => Ok(None),
        }
    }

    /// If this node's expressions contains any references to an outer subquery
    pub fn contains_outer_reference(&self) -> bool {
        let mut contains = false;
        self.apply_expressions(|expr| {
            Ok(if expr.contains_outer() {
                contains = true;
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
        .unwrap();
        contains
    }

    /// Get the output expressions and their corresponding columns.
    ///
    /// The parent node may reference the output columns of the plan by expressions, such as
    /// projection over aggregate or window functions. This method helps to convert the
    /// referenced expressions into columns.
    ///
    /// See also: [`crate::utils::columnize_expr`]
    pub fn columnized_output_exprs(&self) -> Result<Vec<(&Expr, Column)>> {
        match self {
            LogicalPlan::Aggregate(aggregate) => Ok(aggregate
                .output_expressions()?
                .into_iter()
                .zip(self.schema().columns())
                .collect()),
            LogicalPlan::Window(Window {
                window_expr,
                input,
                schema,
            }) => {
                // The input could be another Window, so the result should also include the input's. For Example:
                // `EXPLAIN SELECT RANK() OVER (PARTITION BY a ORDER BY b), SUM(b) OVER (PARTITION BY a) FROM t`
                // Its plan is:
                // Projection: RANK() PARTITION BY [t.a] ORDER BY [t.b ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, SUM(t.b) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                //   WindowAggr: windowExpr=[[SUM(CAST(t.b AS Int64)) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
                //     WindowAggr: windowExpr=[[RANK() PARTITION BY [t.a] ORDER BY [t.b ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]/
                //       TableScan: t projection=[a, b]
                let mut output_exprs = input.columnized_output_exprs()?;
                let input_len = input.schema().fields().len();
                output_exprs.extend(
                    window_expr
                        .iter()
                        .zip(schema.columns().into_iter().skip(input_len)),
                );
                Ok(output_exprs)
            }
            _ => Ok(vec![]),
        }
    }
}

impl LogicalPlan {
    /// Return a `LogicalPlan` with all placeholders (e.g $1 $2,
    /// ...) replaced with corresponding values provided in
    /// `params_values`
    ///
    /// See [`Self::with_param_values`] for examples and usage with an owned
    /// `ParamValues`
    pub fn replace_params_with_values(
        self,
        param_values: &ParamValues,
    ) -> Result<LogicalPlan> {
        self.transform_up_with_subqueries(|plan| {
            let schema = Arc::clone(plan.schema());
            let name_preserver = NamePreserver::new(&plan);
            plan.map_expressions(|e| {
                let (e, has_placeholder) = e.infer_placeholder_types(&schema)?;
                if !has_placeholder {
                    // Performance optimization:
                    // avoid NamePreserver copy and second pass over expression
                    // if no placeholders.
                    Ok(Transformed::no(e))
                } else {
                    let original_name = name_preserver.save(&e);
                    let transformed_expr = e.transform_up(|e| {
                        if let Expr::Placeholder(Placeholder { id, .. }) = e {
                            let (value, metadata) = param_values
                                .get_placeholders_with_values(&id)?
                                .into_inner();
                            Ok(Transformed::yes(Expr::Literal(value, metadata)))
                        } else {
                            Ok(Transformed::no(e))
                        }
                    })?;
                    // Preserve name to avoid breaking column references to this expression
                    Ok(transformed_expr.update_data(|expr| original_name.restore(expr)))
                }
            })?
            .map_data(|plan| plan.update_schema_data_type())
        })
        .map(|res| res.data)
    }

    /// Recompute schema fields' data type after replacing params, ensuring fields data type can be
    /// updated according to the new parameters.
    ///
    /// Unlike `recompute_schema()`, this method rebuilds VALUES plans entirely to properly infer
    /// types from literal values after placeholder substitution.
    fn update_schema_data_type(self) -> Result<LogicalPlan> {
        match self {
            // Build `LogicalPlan::Values` from the values for type inference.
            // We can't use `recompute_schema` because it skips recomputing for
            // `LogicalPlan::Values`.
            LogicalPlan::Values(Values { values, schema: _ }) => {
                LogicalPlanBuilder::values(values)?.build()
            }
            // other plans can just use `recompute_schema` directly.
            plan => plan.recompute_schema(),
        }
    }

    /// Walk the logical plan, find any `Placeholder` tokens, and return a set of their names.
    pub fn get_parameter_names(&self) -> Result<HashSet<String>> {
        let mut param_names = HashSet::new();
        self.apply_with_subqueries(|plan| {
            plan.apply_expressions(|expr| {
                expr.apply(|expr| {
                    if let Expr::Placeholder(Placeholder { id, .. }) = expr {
                        param_names.insert(id.clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })
        .map(|_| param_names)
    }

    /// Walk the logical plan, find any `Placeholder` tokens, and return a map of their IDs and DataTypes
    ///
    /// Note that this will drop any extension or field metadata attached to parameters. Use
    /// [`LogicalPlan::get_parameter_fields`] to keep extension metadata.
    pub fn get_parameter_types(
        &self,
    ) -> Result<HashMap<String, Option<DataType>>, DataFusionError> {
        let mut parameter_fields = self.get_parameter_fields()?;
        Ok(parameter_fields
            .drain()
            .map(|(name, maybe_field)| {
                (name, maybe_field.map(|field| field.data_type().clone()))
            })
            .collect())
    }

    /// Walk the logical plan, find any `Placeholder` tokens, and return a map of their IDs and FieldRefs.
    /// Bare `LIMIT`/`OFFSET` parameters default to `Int64` if no occurrence provides a type.
    pub fn get_parameter_fields(
        &self,
    ) -> Result<HashMap<String, Option<FieldRef>>, DataFusionError> {
        let mut param_types: HashMap<String, Option<FieldRef>> = HashMap::new();
        let mut row_count_parameters: HashSet<String> = HashSet::new();

        self.apply_with_subqueries(|plan| {
            plan.apply_expressions(|expr| {
                if matches!(plan, LogicalPlan::Limit(_))
                    && let Expr::Placeholder(Placeholder { id, field: None }) = expr
                {
                    row_count_parameters.insert(id.clone());
                }
                expr.apply(|expr| {
                    if let Expr::Placeholder(Placeholder { id, field }) = expr {
                        let prev = param_types.get(id);
                        match (prev, field) {
                            (Some(Some(prev)), Some(field)) => {
                                check_metadata_with_storage_equal(
                                    (field.data_type(), Some(field.metadata())),
                                    (prev.data_type(), Some(prev.metadata())),
                                    "parameter",
                                    &format!(": Conflicting types for id {id}"),
                                )?;
                            }
                            (_, Some(field)) => {
                                param_types.insert(id.clone(), Some(Arc::clone(field)));
                            }
                            _ => {
                                param_types.entry(id.clone()).or_insert(None);
                            }
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;

        for id in row_count_parameters {
            param_types
                .entry(id)
                .or_default()
                .get_or_insert_with(|| Arc::new(Field::new("", DataType::Int64, true)));
        }
        Ok(param_types)
    }

    // ------------
    // Various implementations for printing out LogicalPlans
    // ------------

    /// Return a `format`able structure that produces a single line
    /// per node.
    ///
    /// # Example
    ///
    /// ```text
    /// Projection: employee.id
    ///    Filter: employee.state Eq Utf8(\"CO\")\
    ///       CsvScan: employee projection=Some([0, 3])
    /// ```
    ///
    /// ```
    /// use arrow::datatypes::{DataType, Field, Schema};
    /// use datafusion_expr::{col, lit, logical_plan::table_scan, LogicalPlanBuilder};
    /// let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    /// let plan = table_scan(Some("t1"), &schema, None)
    ///     .unwrap()
    ///     .filter(col("id").eq(lit(5)))
    ///     .unwrap()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Format using display_indent
    /// let display_string = format!("{}", plan.display_indent());
    ///
    /// assert_eq!("Filter: t1.id = Int32(5)\n  TableScan: t1", display_string);
    /// ```
    pub fn display_indent(&self) -> impl Display + '_ {
        // Boilerplate structure to wrap LogicalPlan with something
        // that can be formatted
        struct Wrapper<'a>(&'a LogicalPlan);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                let with_schema = false;
                let mut visitor = IndentVisitor::new(f, with_schema);
                match self.0.visit_with_subqueries(&mut visitor) {
                    Ok(_) => Ok(()),
                    Err(_) => Err(fmt::Error),
                }
            }
        }
        Wrapper(self)
    }

    /// Return a `format`able structure that produces a single line
    /// per node that includes the output schema. For example:
    ///
    /// ```text
    /// Projection: employee.id [id:Int32]\
    ///    Filter: employee.state = Utf8(\"CO\") [id:Int32, state:Utf8]\
    ///      TableScan: employee projection=[0, 3] [id:Int32, state:Utf8]";
    /// ```
    ///
    /// ```
    /// use arrow::datatypes::{DataType, Field, Schema};
    /// use datafusion_expr::{col, lit, logical_plan::table_scan, LogicalPlanBuilder};
    /// let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    /// let plan = table_scan(Some("t1"), &schema, None)
    ///     .unwrap()
    ///     .filter(col("id").eq(lit(5)))
    ///     .unwrap()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Format using display_indent_schema
    /// let display_string = format!("{}", plan.display_indent_schema());
    ///
    /// assert_eq!(
    ///     "Filter: t1.id = Int32(5) [id:Int32]\
    ///             \n  TableScan: t1 [id:Int32]",
    ///     display_string
    /// );
    /// ```
    pub fn display_indent_schema(&self) -> impl Display + '_ {
        // Boilerplate structure to wrap LogicalPlan with something
        // that can be formatted
        struct Wrapper<'a>(&'a LogicalPlan);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                let with_schema = true;
                let mut visitor = IndentVisitor::new(f, with_schema);
                match self.0.visit_with_subqueries(&mut visitor) {
                    Ok(_) => Ok(()),
                    Err(_) => Err(fmt::Error),
                }
            }
        }
        Wrapper(self)
    }

    /// Return a displayable structure that produces plan in postgresql JSON format.
    ///
    /// Users can use this format to visualize the plan in existing plan visualization tools, for example [dalibo](https://explain.dalibo.com/)
    pub fn display_pg_json(&self) -> impl Display + '_ {
        // Boilerplate structure to wrap LogicalPlan with something
        // that can be formatted
        struct Wrapper<'a>(&'a LogicalPlan);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                let mut visitor = PgJsonVisitor::new(f);
                visitor.with_schema(true);
                match self.0.visit_with_subqueries(&mut visitor) {
                    Ok(_) => Ok(()),
                    Err(_) => Err(fmt::Error),
                }
            }
        }
        Wrapper(self)
    }

    /// Return a `format`able structure that produces lines meant for
    /// graphical display using the `DOT` language. This format can be
    /// visualized using software from
    /// [`graphviz`](https://graphviz.org/)
    ///
    /// This currently produces two graphs -- one with the basic
    /// structure, and one with additional details such as schema.
    ///
    /// ```
    /// use arrow::datatypes::{DataType, Field, Schema};
    /// use datafusion_expr::{col, lit, logical_plan::table_scan, LogicalPlanBuilder};
    /// let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    /// let plan = table_scan(Some("t1"), &schema, None)
    ///     .unwrap()
    ///     .filter(col("id").eq(lit(5)))
    ///     .unwrap()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Format using display_graphviz
    /// let graphviz_string = format!("{}", plan.display_graphviz());
    /// ```
    ///
    /// If graphviz string is saved to a file such as `/tmp/example.dot`, the following
    /// commands can be used to render it as a pdf:
    ///
    /// ```bash
    ///   dot -Tpdf < /tmp/example.dot  > /tmp/example.pdf
    /// ```
    pub fn display_graphviz(&self) -> impl Display + '_ {
        // Boilerplate structure to wrap LogicalPlan with something
        // that can be formatted
        struct Wrapper<'a>(&'a LogicalPlan);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                let mut visitor = GraphvizVisitor::new(f);

                visitor.start_graph()?;

                visitor.pre_visit_plan("LogicalPlan")?;
                self.0
                    .visit_with_subqueries(&mut visitor)
                    .map_err(|_| fmt::Error)?;
                visitor.post_visit_plan()?;

                visitor.set_with_schema(true);
                visitor.pre_visit_plan("Detailed LogicalPlan")?;
                self.0
                    .visit_with_subqueries(&mut visitor)
                    .map_err(|_| fmt::Error)?;
                visitor.post_visit_plan()?;

                visitor.end_graph()?;
                Ok(())
            }
        }
        Wrapper(self)
    }

    /// Return a `format`able structure with the a human readable
    /// description of this LogicalPlan node per node, not including
    /// children. For example:
    ///
    /// ```text
    /// Projection: id
    /// ```
    /// ```
    /// use arrow::datatypes::{DataType, Field, Schema};
    /// use datafusion_expr::{col, lit, logical_plan::table_scan, LogicalPlanBuilder};
    /// let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    /// let plan = table_scan(Some("t1"), &schema, None)
    ///     .unwrap()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Format using display
    /// let display_string = format!("{}", plan.display());
    ///
    /// assert_eq!("TableScan: t1", display_string);
    /// ```
    pub fn display(&self) -> impl Display + '_ {
        // Boilerplate structure to wrap LogicalPlan with something
        // that can be formatted
        struct Wrapper<'a>(&'a LogicalPlan);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                match self.0 {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row,
                        schema: _,
                    }) => {
                        let rows = i32::from(*produce_one_row);
                        write!(f, "EmptyRelation: rows={rows}")
                    }
                    LogicalPlan::RecursiveQuery(RecursiveQuery {
                        is_distinct, ..
                    }) => {
                        write!(f, "RecursiveQuery: is_distinct={is_distinct}")
                    }
                    LogicalPlan::Values(Values { values, .. }) => {
                        let str_values: Vec<_> = values
                            .iter()
                            // limit to only 5 values to avoid horrible display
                            .take(5)
                            .map(|row| {
                                let item = row
                                    .iter()
                                    .map(|expr| expr.to_string())
                                    .collect::<Vec<_>>()
                                    .join(", ");
                                format!("({item})")
                            })
                            .collect();

                        let eclipse = if values.len() > 5 { "..." } else { "" };
                        write!(f, "Values: {}{}", str_values.join(", "), eclipse)
                    }

                    LogicalPlan::TableScan(TableScan {
                        source,
                        table_name,
                        projection,
                        filters,
                        fetch,
                        skip,
                        ..
                    }) => {
                        let projected_fields = match projection {
                            Some(indices) => {
                                let schema = source.schema();
                                let names: Vec<&str> = indices
                                    .iter()
                                    .map(|i| schema.field(*i).name().as_str())
                                    .collect();
                                format!(" projection=[{}]", names.join(", "))
                            }
                            _ => "".to_string(),
                        };

                        write!(f, "TableScan: {table_name}{projected_fields}")?;

                        if !filters.is_empty() {
                            let mut full_filter = vec![];
                            let mut partial_filter = vec![];
                            let mut unsupported_filters = vec![];
                            let filters: Vec<&Expr> = filters.iter().collect();

                            if let Ok(results) =
                                source.supports_filters_pushdown(&filters)
                            {
                                filters.iter().zip(results.iter()).for_each(
                                    |(x, res)| match res {
                                        TableProviderFilterPushDown::Exact => {
                                            full_filter.push(x)
                                        }
                                        TableProviderFilterPushDown::Inexact => {
                                            partial_filter.push(x)
                                        }
                                        TableProviderFilterPushDown::Unsupported => {
                                            unsupported_filters.push(x)
                                        }
                                    },
                                );
                            }

                            if !full_filter.is_empty() {
                                write!(
                                    f,
                                    ", full_filters=[{}]",
                                    expr_vec_fmt!(full_filter)
                                )?;
                            }
                            if !partial_filter.is_empty() {
                                write!(
                                    f,
                                    ", partial_filters=[{}]",
                                    expr_vec_fmt!(partial_filter)
                                )?;
                            }
                            if !unsupported_filters.is_empty() {
                                write!(
                                    f,
                                    ", unsupported_filters=[{}]",
                                    expr_vec_fmt!(unsupported_filters)
                                )?;
                            }
                        }

                        if let Some(n) = fetch {
                            write!(f, ", fetch={n}")?;
                        }

                        if let Some(n) = skip {
                            write!(f, ", skip={n}")?;
                        }

                        Ok(())
                    }
                    LogicalPlan::Projection(Projection { expr, .. }) => {
                        write!(f, "Projection:")?;
                        for (i, expr_item) in expr.iter().enumerate() {
                            if i > 0 {
                                write!(f, ",")?;
                            }
                            write!(f, " {expr_item}")?;
                        }
                        Ok(())
                    }
                    LogicalPlan::Dml(DmlStatement { table_name, op, .. }) => {
                        write!(f, "Dml: op=[{op}] table=[{table_name}]")?;
                        if let WriteOp::MergeInto(merge_op) = op {
                            write!(f, " {merge_op}")?;
                        }
                        Ok(())
                    }
                    LogicalPlan::Copy(CopyTo {
                        input: _,
                        output_url,
                        file_type,
                        options,
                        ..
                    }) => {
                        let op_str = options
                            .iter()
                            .map(|(k, v)| format!("{k} {v}"))
                            .collect::<Vec<String>>()
                            .join(", ");

                        write!(
                            f,
                            "CopyTo: format={} output_url={output_url} options: ({op_str})",
                            file_type.get_ext()
                        )
                    }
                    LogicalPlan::Ddl(ddl) => {
                        write!(f, "{}", ddl.display())
                    }
                    LogicalPlan::Filter(Filter {
                        predicate: expr, ..
                    }) => write!(f, "Filter: {expr}"),
                    LogicalPlan::Window(Window { window_expr, .. }) => {
                        write!(
                            f,
                            "WindowAggr: windowExpr=[[{}]]",
                            expr_vec_fmt!(window_expr)
                        )
                    }
                    LogicalPlan::Aggregate(Aggregate {
                        group_expr,
                        aggr_expr,
                        ..
                    }) => write!(
                        f,
                        "Aggregate: groupBy=[[{}]], aggr=[[{}]]",
                        expr_vec_fmt!(group_expr),
                        expr_vec_fmt!(aggr_expr)
                    ),
                    LogicalPlan::Sort(Sort { expr, fetch, .. }) => {
                        write!(f, "Sort: ")?;
                        for (i, expr_item) in expr.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(f, "{expr_item}")?;
                        }
                        if let Some(a) = fetch {
                            write!(f, ", fetch={a}")?;
                        }

                        Ok(())
                    }
                    LogicalPlan::Join(Join {
                        on: keys,
                        filter,
                        join_constraint,
                        join_type,
                        null_aware,
                        null_aware_value_keys,
                        ..
                    }) => {
                        let join_expr: Vec<String> =
                            keys.iter().map(|(l, r)| format!("{l} = {r}")).collect();
                        let filter_expr = filter
                            .as_ref()
                            .map(|expr| format!(" Filter: {expr}"))
                            .unwrap_or_else(|| "".to_string());
                        let null_aware_expr = match (*null_aware, *null_aware_value_keys)
                        {
                            (false, _) => "".to_string(),
                            (true, 0 | 1) => " null_aware".to_string(),
                            (true, n) => format!(" null_aware(value_keys={n})"),
                        };
                        let join_type = if filter.is_none()
                            && keys.is_empty()
                            && *join_type == JoinType::Inner
                        {
                            "Cross".to_string()
                        } else {
                            join_type.to_string()
                        };
                        match join_constraint {
                            JoinConstraint::On => {
                                write!(f, "{join_type} Join:")?;
                                if !join_expr.is_empty() || !filter_expr.is_empty() {
                                    write!(
                                        f,
                                        " {}{}",
                                        join_expr.join(", "),
                                        filter_expr
                                    )?;
                                }
                                write!(f, "{null_aware_expr}")?;
                                Ok(())
                            }
                            JoinConstraint::Using => {
                                write!(
                                    f,
                                    "{} Join: Using {}{}{}",
                                    join_type,
                                    join_expr.join(", "),
                                    filter_expr,
                                    null_aware_expr,
                                )
                            }
                        }
                    }
                    LogicalPlan::AsOfJoin(AsOfJoin {
                        on,
                        match_condition,
                        join_constraint,
                        ..
                    }) => {
                        let equality = on
                            .iter()
                            .map(|(left, right)| format!("{left} = {right}"))
                            .join(", ");
                        write!(
                            f,
                            "AsOf Join: match=[{match_condition}], constraint={join_constraint:?}"
                        )?;
                        if !equality.is_empty() {
                            write!(f, ", on=[{equality}]")?;
                        }
                        Ok(())
                    }
                    LogicalPlan::Repartition(Repartition {
                        partitioning_scheme,
                        ..
                    }) => match partitioning_scheme {
                        Partitioning::RoundRobinBatch(n) => {
                            write!(f, "Repartition: RoundRobinBatch partition_count={n}")
                        }
                        Partitioning::Hash(expr, n) => {
                            let hash_expr: Vec<String> =
                                expr.iter().map(|e| format!("{e}")).collect();
                            write!(
                                f,
                                "Repartition: Hash({}) partition_count={}",
                                hash_expr.join(", "),
                                n
                            )
                        }
                        Partitioning::Range(range) => {
                            write!(f, "Repartition: {range}")
                        }
                        Partitioning::DistributeBy(expr) => {
                            let dist_by_expr: Vec<String> =
                                expr.iter().map(|e| format!("{e}")).collect();
                            write!(
                                f,
                                "Repartition: DistributeBy({})",
                                dist_by_expr.join(", "),
                            )
                        }
                    },
                    LogicalPlan::Limit(limit) => {
                        // Attempt to display `skip` and `fetch` as literals if possible, otherwise as expressions.
                        let skip_str = match limit.get_skip_type() {
                            Ok(SkipType::Literal(n)) => n.to_string(),
                            _ => limit
                                .skip
                                .as_ref()
                                .map_or_else(|| "None".to_string(), |x| x.to_string()),
                        };
                        let fetch_str = match limit.get_fetch_type() {
                            Ok(FetchType::Literal(Some(n))) => n.to_string(),
                            Ok(FetchType::Literal(None)) => "None".to_string(),
                            _ => limit
                                .fetch
                                .as_ref()
                                .map_or_else(|| "None".to_string(), |x| x.to_string()),
                        };
                        write!(f, "Limit: skip={skip_str}, fetch={fetch_str}")
                    }
                    LogicalPlan::Subquery(Subquery { .. }) => {
                        write!(f, "Subquery:")
                    }
                    LogicalPlan::SubqueryAlias(SubqueryAlias { alias, .. }) => {
                        write!(f, "SubqueryAlias: {alias}")
                    }
                    LogicalPlan::Statement(statement) => {
                        write!(f, "{}", statement.display())
                    }
                    LogicalPlan::Distinct(distinct) => match distinct {
                        Distinct::All(_) => write!(f, "Distinct:"),
                        Distinct::On(DistinctOn {
                            on_expr,
                            select_expr,
                            sort_expr,
                            ..
                        }) => write!(
                            f,
                            "DistinctOn: on_expr=[[{}]], select_expr=[[{}]], sort_expr=[[{}]]",
                            expr_vec_fmt!(on_expr),
                            expr_vec_fmt!(select_expr),
                            if let Some(sort_expr) = sort_expr {
                                expr_vec_fmt!(sort_expr)
                            } else {
                                "".to_string()
                            },
                        ),
                    },
                    LogicalPlan::Explain { .. } => write!(f, "Explain"),
                    LogicalPlan::Analyze { .. } => write!(f, "Analyze"),
                    LogicalPlan::Union(_) => write!(f, "Union"),
                    LogicalPlan::Extension(e) => e.node.fmt_for_explain(f),
                    LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                        MaterializedCte { name, .. },
                    )) => {
                        write!(f, "MaterializedCte: name={name}")
                    }
                    LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                        write!(f, "MaterializedCteScan: name={}", scan.name())?;
                        if scan.projection().is_some() {
                            let names: Vec<&str> = scan
                                .schema()
                                .fields()
                                .iter()
                                .map(|field| field.name().as_str())
                                .collect();
                            write!(f, " projection=[{}]", names.join(", "))?;
                        }
                        Ok(())
                    }
                    LogicalPlan::Show(Show { kind, .. }) => match kind {
                        ShowKind::Describe { .. }
                        | ShowKind::Columns {
                            detail: ColumnsDetail::Describe,
                            ..
                        } => write!(f, "DescribeTable"),
                        ShowKind::Tables => write!(f, "ShowTables"),
                        ShowKind::Columns { .. } => write!(f, "ShowColumns"),
                        ShowKind::CreateTable { .. } => write!(f, "ShowCreateTable"),
                        ShowKind::Variables { .. } => write!(f, "ShowVariables"),
                        ShowKind::Functions { .. } => write!(f, "ShowFunctions"),
                    },
                    LogicalPlan::Unnest(Unnest {
                        input: plan,
                        list_type_columns: list_col_indices,
                        struct_type_columns: struct_col_indices,
                        ..
                    }) => {
                        let input_columns = plan.schema().columns();
                        let list_type_columns = list_col_indices
                            .iter()
                            .map(|(i, unnest_info)| {
                                format!(
                                    "{}|depth={}",
                                    input_columns[*i], unnest_info.depth
                                )
                            })
                            .collect::<Vec<String>>();
                        let struct_type_columns = struct_col_indices
                            .iter()
                            .map(|i| &input_columns[*i])
                            .collect::<Vec<&Column>>();
                        // get items from input_columns indexed by list_col_indices
                        write!(
                            f,
                            "Unnest: lists[{}] structs[{}]",
                            expr_vec_fmt!(list_type_columns),
                            expr_vec_fmt!(struct_type_columns)
                        )
                    }
                }
            }
        }
        Wrapper(self)
    }

    /// Return a `LogicalPLan` with all [`LambdaVariable`]'s resolved
    ///
    /// [`LambdaVariable`]: crate::expr::LambdaVariable
    pub fn resolve_lambda_variables(self) -> Result<Transformed<LogicalPlan>> {
        self.transform_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());

            plan.map_expressions(|expr| expr.resolve_lambda_variables(&schema))
        })
    }
}

impl Display for LogicalPlan {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        self.display_indent().fmt(f)
    }
}

impl ToStringifiedPlan for LogicalPlan {
    fn to_stringified(&self, plan_type: PlanType) -> StringifiedPlan {
        StringifiedPlan::new(plan_type, self.display_indent().to_string())
    }
}

/// Relationship produces 0 or 1 placeholder rows with specified output schema
/// In most cases the output schema for `EmptyRelation` would be empty,
/// however, it can be non-empty typically for optimizer rules
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EmptyRelation {
    /// Whether to produce a placeholder row
    pub produce_one_row: bool,
    /// The schema description of the output
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for EmptyRelation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.produce_one_row
            .partial_cmp(&other.produce_one_row)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// A variadic query operation, Recursive CTE.
///
/// # Recursive Query Evaluation
///
/// From the [Postgres Docs]:
///
/// 1. Evaluate the non-recursive term. For `UNION` (but not `UNION ALL`),
///    discard duplicate rows. Include all remaining rows in the result of the
///    recursive query, and also place them in a temporary working table.
///
/// 2. So long as the working table is not empty, repeat these steps:
///
/// * Evaluate the recursive term, substituting the current contents of the
///   working table for the recursive self-reference. For `UNION` (but not `UNION
///   ALL`), discard duplicate rows and rows that duplicate any previous result
///   row. Include all remaining rows in the result of the recursive query, and
///   also place them in a temporary intermediate table.
///
/// * Replace the contents of the working table with the contents of the
///   intermediate table, then empty the intermediate table.
///
/// [Postgres Docs]: https://www.postgresql.org/docs/current/queries-with.html#QUERIES-WITH-RECURSIVE
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RecursiveQuery {
    /// Name of the query
    pub name: String,
    /// The static term (initial contents of the working table)
    pub static_term: Arc<LogicalPlan>,
    /// The recursive term (evaluated on the contents of the working table until
    /// it returns an empty set)
    pub recursive_term: Arc<LogicalPlan>,
    /// Should the output of the recursive term be deduplicated (`UNION`) or
    /// not (`UNION ALL`).
    pub is_distinct: bool,
    /// Schema exposed to parent plans after reconciling the static and recursive terms.
    pub schema: DFSchemaRef,
}

impl PartialOrd for RecursiveQuery {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => {
                match self.static_term.partial_cmp(&other.static_term) {
                    Some(Ordering::Equal) => {
                        match self.recursive_term.partial_cmp(&other.recursive_term) {
                            Some(Ordering::Equal) => {
                                self.is_distinct.partial_cmp(&other.is_distinct)
                            }
                            cmp => cmp,
                        }
                    }
                    cmp => cmp,
                }
            }
            cmp => cmp,
        }
        // If the query definition compares equal but the derived schema differs,
        // return `None` instead of contradicting `PartialEq` with `Some(Equal)`.
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl RecursiveQuery {
    pub fn try_new(
        name: String,
        static_term: Arc<LogicalPlan>,
        recursive_term: Arc<LogicalPlan>,
        is_distinct: bool,
    ) -> Result<Self> {
        let schema =
            recursive_query_output_schema(static_term.schema(), recursive_term.schema())?;
        Ok(Self {
            name,
            static_term,
            recursive_term,
            is_distinct,
            schema,
        })
    }
}

/// Compute a recursive query's output schema by considering both its static and
/// recursive terms.
///
/// Field names, types, and metadata come from the static term. A field is
/// nullable if either the static or the recursive term produces a nullable
/// value in that position, matching how `UNION` reconciles branch nullability.
///
/// Functional dependencies are intentionally dropped: the recursive term
/// appends rows that can duplicate values the static term guarantees unique, so
/// any FDs carried by the static term may not hold over the combined output.
fn recursive_query_output_schema(
    static_schema: &DFSchemaRef,
    recursive_schema: &DFSchemaRef,
) -> Result<DFSchemaRef> {
    if static_schema.fields().len() != recursive_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "Non-recursive term and recursive term must have the same number of columns ({} != {})",
            static_schema.fields().len(),
            recursive_schema.fields().len()
        )));
    }

    let fields = static_schema
        .iter()
        .zip(recursive_schema.fields())
        .map(|((qualifier, static_field), recursive_field)| {
            let nullable = static_field.is_nullable() || recursive_field.is_nullable();
            (
                qualifier.cloned(),
                static_field.as_ref().clone().with_nullable(nullable).into(),
            )
        })
        .collect::<Vec<_>>();

    DFSchema::new_with_metadata(fields, static_schema.metadata().clone())
        .map(DFSchemaRef::new)
}

/// Values expression. See
/// [Postgres VALUES](https://www.postgresql.org/docs/current/queries-values.html)
/// documentation for more details.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Values {
    /// The table schema
    pub schema: DFSchemaRef,
    /// Values
    pub values: Vec<Vec<Expr>>,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Values {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.values
            .partial_cmp(&other.values)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Evaluates an arbitrary list of expressions (essentially a
/// SELECT with an expression list) on its input.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
// mark non_exhaustive to encourage use of try_new/new()
#[non_exhaustive]
pub struct Projection {
    /// The list of expressions
    pub expr: Vec<Expr>,
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// The schema description of the output
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Projection {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.expr.partial_cmp(&other.expr) {
            Some(Ordering::Equal) => self.input.partial_cmp(&other.input),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl Projection {
    /// Create a new Projection
    pub fn try_new(expr: Vec<Expr>, input: Arc<LogicalPlan>) -> Result<Self> {
        let projection_schema = projection_schema(&input, &expr)?;
        Self::try_new_with_schema(expr, input, projection_schema)
    }

    /// Create a new Projection using the specified output schema
    pub fn try_new_with_schema(
        expr: Vec<Expr>,
        input: Arc<LogicalPlan>,
        schema: DFSchemaRef,
    ) -> Result<Self> {
        if expr.len() != schema.fields().len() {
            return plan_err!(
                "Projection has mismatch between number of expressions ({}) and number of fields in schema ({})",
                expr.len(),
                schema.fields().len()
            );
        }
        Ok(Self {
            expr,
            input,
            schema,
        })
    }

    /// Create a new Projection using the specified output schema
    pub fn new_from_schema(input: Arc<LogicalPlan>, schema: DFSchemaRef) -> Self {
        let expr: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        Self {
            expr,
            input,
            schema,
        }
    }
}

/// Computes the schema of the result produced by applying a projection to the input logical plan.
///
/// # Arguments
///
/// * `input`: A reference to the input `LogicalPlan` for which the projection schema
///   will be computed.
/// * `exprs`: A slice of `Expr` expressions representing the projection operation to apply.
///
/// # Metadata Handling
///
/// - **Schema-level metadata**: Passed through unchanged from the input schema
/// - **Field-level metadata**: Determined by each expression via [`exprlist_to_fields`], which
///   calls [`Expr::to_field`] to handle expression-specific metadata (literals, aliases, etc.)
///
/// # Returns
///
/// A `Result` containing an `Arc<DFSchema>` representing the schema of the result
/// produced by the projection operation. If the schema computation is successful,
/// the `Result` will contain the schema; otherwise, it will contain an error.
pub fn projection_schema(input: &LogicalPlan, exprs: &[Expr]) -> Result<Arc<DFSchema>> {
    // Preserve input schema metadata at the schema level
    let metadata = input.schema().metadata().clone();

    // Convert expressions to fields with Field properties determined by `Expr::to_field`
    let schema =
        DFSchema::new_with_metadata(exprlist_to_fields(exprs, input)?, metadata)?
            .with_functional_dependencies(calc_func_dependencies_for_project(
                exprs, input,
            )?)?;

    Ok(Arc::new(schema))
}

/// Aliased subquery
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
// mark non_exhaustive to encourage use of try_new/new()
#[non_exhaustive]
pub struct SubqueryAlias {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// The alias for the input relation
    pub alias: TableReference,
    /// The schema with qualified field names
    pub schema: DFSchemaRef,
}

impl SubqueryAlias {
    pub fn try_new(
        plan: Arc<LogicalPlan>,
        alias: impl Into<TableReference>,
    ) -> Result<Self> {
        let alias = alias.into();

        // Since SubqueryAlias will replace all field qualification for the output schema of `plan`,
        // no field must share the same column name as this would lead to ambiguity when referencing
        // columns in parent logical nodes.

        // Compute unique aliases, if any, for each column of the input's schema.
        let aliases = unique_field_aliases(plan.schema().fields());
        let is_projection_needed = aliases.iter().any(Option::is_some);

        // Insert a projection node, if needed, to make sure aliases are applied.
        let plan = if is_projection_needed {
            let projection_expressions = aliases
                .iter()
                .zip(plan.schema().iter())
                .map(|(alias, (qualifier, field))| {
                    let column =
                        Expr::Column(Column::new(qualifier.cloned(), field.name()));
                    match alias {
                        None => column,
                        Some(alias) => {
                            Expr::Alias(Alias::new(column, qualifier.cloned(), alias))
                        }
                    }
                })
                .collect();
            let projection = Projection::try_new(projection_expressions, plan)?;
            Arc::new(LogicalPlan::Projection(projection))
        } else {
            plan
        };

        // Requalify fields with the new `alias`.
        let fields = plan.schema().fields().clone();
        let meta_data = plan.schema().metadata().clone();
        let func_dependencies = plan.schema().functional_dependencies().clone();

        let schema = DFSchema::from_unqualified_fields(fields, meta_data)?;
        let schema = schema.as_arrow();

        let schema = DFSchemaRef::new(
            DFSchema::try_from_qualified_schema(alias.clone(), schema)?
                .with_functional_dependencies(func_dependencies)?,
        );
        Ok(SubqueryAlias {
            input: plan,
            alias,
            schema,
        })
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for SubqueryAlias {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.input.partial_cmp(&other.input) {
            Some(Ordering::Equal) => self.alias.partial_cmp(&other.alias),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Filters rows from its input that do not match an
/// expression (essentially a WHERE clause with a predicate
/// expression).
///
/// Semantically, `<predicate>` is evaluated for each row of the input;
/// If the value of `<predicate>` is true, the input row is passed to
/// the output. If the value of `<predicate>` is false, the row is
/// discarded.
///
/// Filter should not be created directly but instead use `try_new()`
/// and that these fields are only pub to support pattern matching
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
#[non_exhaustive]
pub struct Filter {
    /// The predicate expression, which must have Boolean type.
    pub predicate: Expr,
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
}

impl Filter {
    /// Create a new filter operator.
    ///
    /// Skips the type-checking, window function check and dealiasing done in
    /// [Self::try_new].
    ///
    /// **Preconditions:**
    /// - the `predicate` expression returns a boolean value
    /// - the `predicate` expression is not aliased
    /// - the `predicate` expression contains no window function calls
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn new(predicate: Expr, input: Arc<LogicalPlan>) -> Self {
        Self { predicate, input }
    }

    /// Create a new filter operator.
    ///
    /// Returns an error if the predicate is not boolean or contains a window
    /// function call, which cannot be evaluated by a filter (see
    /// [`check_no_window_functions`]).
    ///
    /// Notes: as Aliases have no effect on the output of a filter operator,
    /// they are removed from the predicate expression.
    pub fn try_new(predicate: Expr, input: Arc<LogicalPlan>) -> Result<Self> {
        Self::try_new_internal(predicate, input)
    }

    fn is_allowed_filter_type(data_type: &DataType) -> bool {
        match data_type {
            // Interpret NULL as a missing boolean value.
            DataType::Boolean | DataType::Null => true,
            DataType::Dictionary(_, value_type) => {
                Filter::is_allowed_filter_type(value_type.as_ref())
            }
            _ => false,
        }
    }

    fn try_new_internal(predicate: Expr, input: Arc<LogicalPlan>) -> Result<Self> {
        // Filters are evaluated before window functions are computed, so a
        // window call in the predicate has no physical equivalent. Reject it
        // here rather than failing during physical planning.
        check_no_window_functions(&predicate, "filter predicates")?;

        // Filter predicates must return a boolean value so we try and validate that here.
        // Note that it is not always possible to resolve the predicate expression during plan
        // construction (such as with correlated subqueries) so we make a best effort here and
        // ignore errors resolving the expression against the schema.
        if let Ok(predicate_type) = predicate.get_type(input.schema())
            && !Filter::is_allowed_filter_type(&predicate_type)
        {
            return plan_err!(
                "Cannot create filter with non-boolean predicate '{predicate}' returning {predicate_type}"
            );
        }

        Ok(Self {
            predicate: predicate.unalias_nested().data,
            input,
        })
    }

    /// Is this filter guaranteed to return 0 or 1 row in a given instantiation?
    ///
    /// This function will return `true` if its predicate contains a conjunction of
    /// `col(a) = <expr>`, where its schema has a unique filter that is covered
    /// by this conjunction.
    ///
    /// For example, for the table:
    /// ```sql
    /// CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER);
    /// ```
    /// `Filter(a = 2).is_scalar() == true`
    /// , whereas
    /// `Filter(b = 2).is_scalar() == false`
    /// and
    /// `Filter(a = 2 OR b = 2).is_scalar() == false`
    fn is_scalar(&self) -> bool {
        let schema = self.input.schema();

        let functional_dependencies = self.input.schema().functional_dependencies();
        let unique_keys = functional_dependencies.iter().filter(|dep| {
            let nullable = dep.nullable
                && dep
                    .source_indices
                    .iter()
                    .any(|&source| schema.field(source).is_nullable());
            !nullable
                && dep.mode == Dependency::Single
                && dep.target_indices.len() == schema.fields().len()
        });

        let exprs = split_conjunction(&self.predicate);
        let eq_pred_cols: HashSet<_> = exprs
            .iter()
            .filter_map(|expr| {
                let Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Eq,
                    right,
                }) = expr
                else {
                    return None;
                };
                // This is a no-op filter expression
                if left == right {
                    return None;
                }

                match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(_), Expr::Column(_)) => None,
                    (Expr::Column(c), _) | (_, Expr::Column(c)) => {
                        Some(schema.index_of_column(c).unwrap())
                    }
                    _ => None,
                }
            })
            .collect();

        // If we have a functional dependence that is a subset of our predicate,
        // this filter is scalar
        for key in unique_keys {
            if key.source_indices.iter().all(|c| eq_pred_cols.contains(c)) {
                return true;
            }
        }
        false
    }
}

/// Window its input based on a set of window spec and window function (e.g. SUM or RANK)
///
/// # Output Schema
///
/// The output schema is the input schema followed by the window function
/// expressions, in order.
///
/// For example, given the input schema `"A", "B", "C"` and the window function
/// `SUM(A) OVER (PARTITION BY B+1 ORDER BY C)`, the output schema will be `"A",
/// "B", "C", "SUM(A) OVER ..."` where `"SUM(A) OVER ..."` is the name of the
/// output column.
///
/// Note that the `PARTITION BY` expression "B+1" is not produced in the output
/// schema.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Window {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// The window function expression
    pub window_expr: Vec<Expr>,
    /// The schema description of the window output
    pub schema: DFSchemaRef,
}

impl Window {
    /// Create a new window operator.
    pub fn try_new(window_expr: Vec<Expr>, input: Arc<LogicalPlan>) -> Result<Self> {
        // Reject e.g. `sum(sum(x) OVER ()) OVER ()` here rather than letting it
        // reach physical planning, which has no equivalent for a nested window
        // function.
        check_aggregate_and_window_nesting(window_expr.iter())?;

        let fields: Vec<(Option<TableReference>, Arc<Field>)> = input
            .schema()
            .iter()
            .map(|(q, f)| (q.cloned(), Arc::clone(f)))
            .collect();
        let input_len = fields.len();
        let mut window_fields = fields;
        let expr_fields = exprlist_to_fields(window_expr.as_slice(), &input)?;
        window_fields.extend_from_slice(expr_fields.as_slice());
        let metadata = input.schema().metadata().clone();

        // Update functional dependencies for window:
        let mut window_func_dependencies =
            input.schema().functional_dependencies().clone();
        window_func_dependencies.extend_target_indices(window_fields.len());

        // Since we know that ROW_NUMBER outputs will be unique (i.e. it consists
        // of consecutive numbers per partition), we can represent this fact with
        // functional dependencies.
        let mut new_dependencies = window_expr
            .iter()
            .enumerate()
            .filter_map(|(idx, expr)| {
                let Expr::WindowFunction(window_fun) = expr else {
                    return None;
                };
                let WindowFunction {
                    fun: WindowFunctionDefinition::WindowUDF(udwf),
                    params: WindowFunctionParams { partition_by, .. },
                } = window_fun.as_ref()
                else {
                    return None;
                };
                // When there is no PARTITION BY, row number will be unique
                // across the entire table.
                if udwf.name() == "row_number" && partition_by.is_empty() {
                    Some(idx + input_len)
                } else {
                    None
                }
            })
            .map(|idx| {
                FunctionalDependence::new(vec![idx], vec![], false)
                    .with_mode(Dependency::Single)
            })
            .collect::<Vec<_>>();

        if !new_dependencies.is_empty() {
            for dependence in new_dependencies.iter_mut() {
                dependence.target_indices = (0..window_fields.len()).collect();
            }
            // Add the dependency introduced because of ROW_NUMBER window function to the functional dependency
            let new_deps = FunctionalDependencies::new(new_dependencies);
            window_func_dependencies.extend(new_deps);
        }

        // Validate that FILTER clauses are only used with aggregate window functions
        if let Some(e) = window_expr.iter().find(|e| {
            matches!(
                e,
                Expr::WindowFunction(wf)
                    if !matches!(wf.fun, WindowFunctionDefinition::AggregateUDF(_))
                        && wf.params.filter.is_some()
            )
        }) {
            return plan_err!(
                "FILTER clause can only be used with aggregate window functions. Found in '{e}'"
            );
        }

        Self::try_new_with_schema(
            window_expr,
            input,
            Arc::new(
                DFSchema::new_with_metadata(window_fields, metadata)?
                    .with_functional_dependencies(window_func_dependencies)?,
            ),
        )
    }

    /// Create a new window function using the provided schema to avoid the overhead of
    /// building the schema again when the schema is already known.
    ///
    /// This method should only be called when you are absolutely sure that the schema being
    /// provided is correct for the window function. If in doubt, call [try_new](Self::try_new) instead.
    pub fn try_new_with_schema(
        window_expr: Vec<Expr>,
        input: Arc<LogicalPlan>,
        schema: DFSchemaRef,
    ) -> Result<Self> {
        let input_fields_count = input.schema().fields().len();
        if schema.fields().len() != input_fields_count + window_expr.len() {
            return plan_err!(
                "Window schema has wrong number of fields. Expected {} got {}",
                input_fields_count + window_expr.len(),
                schema.fields().len()
            );
        }

        Ok(Window {
            input,
            window_expr,
            schema,
        })
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Window {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.input.partial_cmp(&other.input)? {
            Ordering::Equal => {} // continue
            not_equal => return Some(not_equal),
        }

        match self.window_expr.partial_cmp(&other.window_expr)? {
            Ordering::Equal => {} // continue
            not_equal => return Some(not_equal),
        }

        // Contract for PartialOrd and PartialEq consistency requires that
        // a == b if and only if partial_cmp(a, b) == Some(Equal).
        if self == other {
            Some(Ordering::Equal)
        } else {
            None
        }
    }
}

/// Produces rows from a table provider by reference or from the context
///
/// # Row order
///
/// A `TableScan` combines several operators in one node. It produces rows in
/// this order:
///
/// ```text
/// source rows -> filters -> skip -> fetch -> projection
/// ```
///
/// The filters step means the filters that the source applies exactly (see
/// [`TableProviderFilterPushDown::Exact`]). The skip and the fetch apply to
/// the rows that pass these filters.
///
/// This order goes in one direction only:
///
/// * `Limit(Filter(scan))` can fold into one scan with filters and a fetch.
/// * `Filter(scan)` cannot move into the scan when the scan has a skip or a
///   fetch. Inside the scan, the filter runs before the skip and the fetch,
///   so the scan keeps different rows.
///
/// Use [`TableScan::try_with_filters`] to add filters to a scan. It refuses
/// a scan with a skip or a fetch.
///
/// [`TableProviderFilterPushDown::Exact`]: crate::TableProviderFilterPushDown::Exact
#[derive(Clone)]
pub struct TableScan {
    /// The name of the table
    pub table_name: TableReference,
    /// The source of the table
    pub source: Arc<dyn TableSource>,
    /// Optional column indices to use as a projection
    pub projection: Option<Vec<usize>>,
    /// The schema description of the output
    pub projected_schema: DFSchemaRef,
    /// Optional expressions to be used as filters by the table provider
    pub filters: Vec<Expr>,
    /// Optional number of rows to read. The fetch applies after the filters
    /// and the skip. See [Row order](TableScan#row-order).
    pub fetch: Option<usize>,
    /// Optional number of rows to skip. The skip applies after the filters
    /// and before the fetch. See [Row order](TableScan#row-order).
    pub skip: Option<usize>,
    /// Statistics the planner would like the provider to answer for this
    /// scan, typically attached by a custom optimizer rule from the
    /// surrounding plan (e.g. Min/Max for sort keys).
    ///
    /// A [`BTreeSet`], not a `Vec` to keep the resulting plan deterministic.
    ///
    // Boxed to keep this rarely-populated field from growing every
    // `TableScan` (and thus `LogicalPlan`) by its own size;
    // see `test_size_of_logical_plan`.
    pub statistics_requests: Box<BTreeSet<StatisticsRequest>>,
}

impl Debug for TableScan {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("TableScan")
            .field("table_name", &self.table_name)
            .field("source", &"...")
            .field("projection", &self.projection)
            .field("projected_schema", &self.projected_schema)
            .field("filters", &self.filters)
            .field("fetch", &self.fetch)
            .field("skip", &self.skip)
            .finish_non_exhaustive()
    }
}

impl PartialEq for TableScan {
    fn eq(&self, other: &Self) -> bool {
        self.table_name == other.table_name
            && self.projection == other.projection
            && self.projected_schema == other.projected_schema
            && self.filters == other.filters
            && self.fetch == other.fetch
            && self.skip == other.skip
    }
}

impl Eq for TableScan {}

// Manual implementation needed because of `source` and `projected_schema` fields.
// Comparison excludes these field.
impl PartialOrd for TableScan {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableTableScan<'a> {
            /// The name of the table
            pub table_name: &'a TableReference,
            /// Optional column indices to use as a projection
            pub projection: &'a Option<Vec<usize>>,
            /// Optional expressions to be used as filters by the table provider
            pub filters: &'a Vec<Expr>,
            /// Optional number of rows to read
            pub fetch: &'a Option<usize>,
            /// Optional number of rows to skip
            pub skip: &'a Option<usize>,
        }
        let comparable_self = ComparableTableScan {
            table_name: &self.table_name,
            projection: &self.projection,
            filters: &self.filters,
            fetch: &self.fetch,
            skip: &self.skip,
        };
        let comparable_other = ComparableTableScan {
            table_name: &other.table_name,
            projection: &other.projection,
            filters: &other.filters,
            fetch: &other.fetch,
            skip: &other.skip,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl Hash for TableScan {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.table_name.hash(state);
        self.projection.hash(state);
        self.projected_schema.hash(state);
        self.filters.hash(state);
        self.fetch.hash(state);
        self.skip.hash(state);
    }
}

impl TableScan {
    /// Initialize TableScan with appropriate schema from the given
    /// arguments.
    #[deprecated(since = "54.0.0", note = "use `TableScanBuilder` instead")]
    pub fn try_new(
        table_name: impl Into<TableReference>,
        table_source: Arc<dyn TableSource>,
        projection: Option<Vec<usize>>,
        filters: Vec<Expr>,
        fetch: Option<usize>,
    ) -> Result<Self> {
        TableScanBuilder::new(table_name, table_source)
            .with_projection(projection)
            .with_filters(filters)
            .with_fetch(fetch)
            .build()
    }

    /// Returns this scan with its filters replaced by `filters`.
    ///
    /// Returns `Err(self)` unchanged when the scan has a nonzero skip or any
    /// fetch, because the filters apply before both. See
    /// [Row order](TableScan#row-order).
    #[expect(clippy::result_large_err)]
    pub fn try_with_filters(
        mut self,
        filters: Vec<Expr>,
    ) -> std::result::Result<Self, Self> {
        if self.fetch.is_some() || self.skip.is_some_and(|n| n > 0) {
            return Err(self);
        }
        self.filters = filters;
        Ok(self)
    }
}

/// Builder for [`TableScan`].
///
/// Prefer this over constructing a [`TableScan`] directly: it derives the
/// `projected_schema` from the source schema and projection, and is resilient
/// to new fields being added to [`TableScan`]. An existing scan can be turned
/// back into a builder with `TableScanBuilder::from(scan)`, tweaked, and
/// rebuilt with [`TableScanBuilder::build`].
pub struct TableScanBuilder {
    table_name: TableReference,
    source: Arc<dyn TableSource>,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    fetch: Option<usize>,
    skip: Option<usize>,
    #[expect(clippy::box_collection)] // additional indirection for smaller size_of()
    statistics_requests: Box<BTreeSet<StatisticsRequest>>,
}

impl TableScanBuilder {
    /// Create a new builder for a scan of `source` named `table_name`.
    pub fn new(
        table_name: impl Into<TableReference>,
        source: Arc<dyn TableSource>,
    ) -> Self {
        Self {
            table_name: table_name.into(),
            source,
            projection: None,
            filters: vec![],
            fetch: None,
            skip: None,
            statistics_requests: Box::default(),
        }
    }

    /// Set the column projection (indices into the source schema).
    pub fn with_projection(mut self, projection: Option<Vec<usize>>) -> Self {
        self.projection = projection;
        self
    }

    /// Set the filter expressions offered to the table provider.
    pub fn with_filters(mut self, filters: Vec<Expr>) -> Self {
        self.filters = filters;
        self
    }

    /// Set the maximum number of rows to read.
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Set the number of rows to skip.
    pub fn with_skip(mut self, skip: Option<usize>) -> Self {
        self.skip = skip;
        self
    }

    /// Set the statistics requests for the scan. See
    /// [`TableScan::statistics_requests`].
    pub fn with_statistics_requests(
        mut self,
        statistics_requests: BTreeSet<StatisticsRequest>,
    ) -> Self {
        self.statistics_requests = Box::new(statistics_requests);
        self
    }

    /// Build the [`TableScan`], deriving its `projected_schema` from the
    /// source schema and projection.
    pub fn build(self) -> Result<TableScan> {
        let TableScanBuilder {
            table_name,
            source,
            projection,
            filters,
            fetch,
            skip,
            statistics_requests,
        } = self;

        if table_name.table().is_empty() {
            return plan_err!("table_name cannot be empty");
        }
        let schema = source.schema();
        let func_dependencies = FunctionalDependencies::new_from_constraints(
            source.constraints(),
            schema.fields.len(),
        );
        let projected_schema = projection
            .as_ref()
            .map(|p| {
                let projected_func_dependencies =
                    func_dependencies.project_functional_dependencies(p, p.len());

                let df_schema = DFSchema::new_with_metadata(
                    p.iter()
                        .map(|i| {
                            (Some(table_name.clone()), Arc::clone(&schema.fields()[*i]))
                        })
                        .collect(),
                    schema.metadata.clone(),
                )?;
                df_schema.with_functional_dependencies(projected_func_dependencies)
            })
            .unwrap_or_else(|| {
                let df_schema =
                    DFSchema::try_from_qualified_schema(table_name.clone(), &schema)?;
                df_schema.with_functional_dependencies(func_dependencies)
            })?;
        let projected_schema = Arc::new(projected_schema);

        Ok(TableScan {
            table_name,
            source,
            projection,
            projected_schema,
            filters,
            fetch,
            skip,
            statistics_requests,
        })
    }
}

impl From<TableScan> for TableScanBuilder {
    fn from(scan: TableScan) -> Self {
        Self {
            table_name: scan.table_name,
            source: scan.source,
            projection: scan.projection,
            filters: scan.filters,
            fetch: scan.fetch,
            skip: scan.skip,
            statistics_requests: scan.statistics_requests,
        }
    }
}

// Repartition the plan based on a partitioning scheme.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct Repartition {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// The partitioning scheme
    pub partitioning_scheme: Partitioning,
}

/// Union multiple inputs
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Union {
    /// Inputs to merge
    pub inputs: Vec<Arc<LogicalPlan>>,
    /// Union schema. Should be the same for all inputs.
    pub schema: DFSchemaRef,
}

impl Union {
    /// Constructs new Union instance deriving schema from inputs.
    /// Schema data types must match exactly.
    pub fn try_new(inputs: Vec<Arc<LogicalPlan>>) -> Result<Self> {
        let schema = Self::derive_schema_from_inputs(&inputs, false, false)?;
        Ok(Union { inputs, schema })
    }

    /// Constructs new Union instance deriving schema from inputs.
    /// Infers common output types without inserting casts into the inputs.
    /// If a common type cannot be inferred, keeps the first input's type so
    /// the analyzer can resolve or reject the inputs later.
    // TODO (https://github.com/apache/datafusion/issues/14380): Inputs are still
    // uncast until the analyzer runs.
    pub fn try_new_with_loose_types(inputs: Vec<Arc<LogicalPlan>>) -> Result<Self> {
        let schema = Self::derive_schema_from_inputs(&inputs, true, false)?;
        Ok(Union { inputs, schema })
    }

    /// Constructs a new Union instance that combines rows from different tables by name,
    /// instead of by position. This means that the specified inputs need not have schemas
    /// that are all the same width.
    ///
    /// Like [`Self::try_new_with_loose_types`], this infers common output types
    /// without inserting casts. Missing columns contribute `NULL` at their input
    /// position. For example, a missing `Dictionary(Int32, Utf8)` column and a
    /// present one produce `Utf8` in either input order.
    pub fn try_new_by_name(inputs: Vec<Arc<LogicalPlan>>) -> Result<Self> {
        let schema = Self::derive_schema_from_inputs(&inputs, true, true)?;
        let inputs = Self::rewrite_inputs_from_schema(&schema, inputs)?;

        Ok(Union { inputs, schema })
    }

    /// When constructing a `UNION BY NAME`, we need to wrap inputs
    /// in an additional `Projection` to account for absence of columns
    /// in input schemas or differing projection orders.
    fn rewrite_inputs_from_schema(
        schema: &Arc<DFSchema>,
        inputs: Vec<Arc<LogicalPlan>>,
    ) -> Result<Vec<Arc<LogicalPlan>>> {
        let schema_width = schema.iter().count();
        let mut wrapped_inputs = Vec::with_capacity(inputs.len());
        for input in inputs {
            // Any columns that exist within the derived schema but do not exist
            // within an input's schema should be replaced with `NULL` aliased
            // to the appropriate column in the derived schema.
            let mut expr = Vec::with_capacity(schema_width);
            for column in schema.columns() {
                if input
                    .schema()
                    .has_column_with_unqualified_name(column.name())
                {
                    expr.push(Expr::Column(column));
                } else {
                    expr.push(
                        Expr::Literal(ScalarValue::Null, None).alias(column.name()),
                    );
                }
            }
            wrapped_inputs.push(Arc::new(LogicalPlan::Projection(
                Projection::try_new_with_schema(expr, input, Arc::clone(schema))?,
            )));
        }

        Ok(wrapped_inputs)
    }

    /// Constructs new Union instance deriving schema from inputs.
    ///
    /// If `loose_types` is true, infers common types where possible without
    /// inserting casts. Otherwise, input types must match exactly.
    ///
    /// If `by_name` is `true`, input schemas need not be the same width. That is,
    /// the constructed schema follows `UNION BY NAME` semantics.
    fn derive_schema_from_inputs(
        inputs: &[Arc<LogicalPlan>],
        loose_types: bool,
        by_name: bool,
    ) -> Result<DFSchemaRef> {
        if inputs.len() < 2 {
            return plan_err!("UNION requires at least two inputs");
        }

        if by_name {
            Self::derive_schema_from_inputs_by_name(inputs, loose_types)
        } else {
            Self::derive_schema_from_inputs_by_position(inputs, loose_types)
        }
    }

    fn derive_schema_from_inputs_by_name(
        inputs: &[Arc<LogicalPlan>],
        loose_types: bool,
    ) -> Result<DFSchemaRef> {
        let mut cols: Vec<(&str, Vec<Option<&Field>>)> = Vec::new();
        for (input_index, input) in inputs.iter().enumerate() {
            for field in input.schema().fields() {
                if let Some((_, fields)) =
                    cols.iter_mut().find(|(name, _)| name == field.name())
                {
                    fields[input_index] = Some(field.as_ref());
                } else {
                    let mut fields = vec![None; inputs.len()];
                    fields[input_index] = Some(field.as_ref());
                    cols.push((field.name(), fields));
                }
            }
        }

        // The analyzer sees missing fields as NULL literals in the alignment
        // projections. Include them so both passes infer the same type.
        let null_field = Field::new("", DataType::Null, true);
        let union_fields = cols
            .into_iter()
            .map(|(name, fields)| {
                let first_type = fields
                    .iter()
                    .flatten()
                    .next()
                    .expect("column has at least one input field")
                    .data_type();
                let data_type = if loose_types {
                    coerce_union_type(
                        fields.iter().map(|field| field.unwrap_or(&null_field)),
                    )
                    .unwrap_or_else(|_| first_type.clone())
                } else {
                    if fields
                        .iter()
                        .flatten()
                        .any(|field| field.data_type() != first_type)
                    {
                        return plan_err!("Found different types for field {name}");
                    }
                    first_type.clone()
                };
                let nullable = fields
                    .iter()
                    .any(|field| field.is_none_or(|field| field.is_nullable()));
                let metadata = merge_metadata_for_union(
                    fields.iter().flatten().map(|field| field.metadata()),
                );
                Ok((
                    None,
                    Arc::new(
                        Field::new(name, data_type, nullable).with_metadata(metadata),
                    ),
                ))
            })
            .collect::<Result<Vec<(Option<TableReference>, _)>>>()?;

        let union_schema_metadata = merge_metadata_for_union(
            inputs.iter().map(|input| input.schema().metadata()),
        );

        // Functional Dependencies are not preserved after UNION operation
        let schema = DFSchema::new_with_metadata(union_fields, union_schema_metadata)?;
        let schema = Arc::new(schema);

        Ok(schema)
    }

    fn derive_schema_from_inputs_by_position(
        inputs: &[Arc<LogicalPlan>],
        loose_types: bool,
    ) -> Result<DFSchemaRef> {
        let first_schema = inputs[0].schema();
        let fields_count = first_schema.fields().len();
        for input in inputs.iter().skip(1) {
            if fields_count != input.schema().fields().len() {
                return plan_err!(
                    "UNION queries have different number of columns: \
                    left has {} columns whereas right has {} columns",
                    fields_count,
                    input.schema().fields().len()
                );
            }
        }

        let mut name_counts: HashMap<String, usize> =
            HashMap::with_capacity(fields_count);
        let mut fields: Vec<&FieldRef> = Vec::with_capacity(inputs.len());
        let union_fields = (0..fields_count)
            .map(|i| {
                fields.clear();
                fields.extend(inputs.iter().map(|input| input.schema().field(i)));
                let first_field = fields[0];
                let base_name = first_field.name().to_string();

                let data_type = if loose_types {
                    coerce_union_type(fields.iter().map(|field| field.as_ref()))
                        .unwrap_or_else(|_| first_field.data_type().clone())
                } else {
                    fields
                        .iter()
                        .skip(1)
                        .try_fold(first_field.data_type(), |acc, field| {
                            if acc != field.data_type() {
                                return plan_err!(
                                    "UNION field {i} have different type in inputs: \
                                    left has {} whereas right has {}",
                                    first_field.data_type(),
                                    field.data_type()
                                );
                            }
                            Ok(acc)
                        })?
                        .clone()
                };
                let nullable = fields.iter().any(|field| field.is_nullable());

                // Generate unique field name
                let name = if let Some(count) = name_counts.get_mut(&base_name) {
                    *count += 1;
                    format!("{base_name}_{count}")
                } else {
                    name_counts.insert(base_name.clone(), 0);
                    base_name
                };

                let mut field = Field::new(&name, data_type, nullable);
                let field_metadata =
                    merge_metadata_for_union(fields.iter().map(|field| field.metadata()));
                field.set_metadata(field_metadata);
                Ok((None, Arc::new(field)))
            })
            .collect::<Result<_>>()?;
        let union_schema_metadata = merge_metadata_for_union(
            inputs.iter().map(|input| input.schema().metadata()),
        );

        // Functional Dependencies are not preserved after UNION operation
        let schema = DFSchema::new_with_metadata(union_fields, union_schema_metadata)?;
        let schema = Arc::new(schema);

        Ok(schema)
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Union {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.inputs
            .partial_cmp(&other.inputs)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// A `SHOW`-class SQL statement: `SHOW TABLES`, `SHOW COLUMNS`, `SHOW
/// FUNCTIONS`, `SHOW <variable>`, `SHOW CREATE TABLE`, and `DESCRIBE`.
///
/// # Example output (`DESCRIBE`):
///
/// ```sql
/// > describe traces;
/// +--------------------+-----------------------------+-------------+
/// | column_name        | data_type                   | is_nullable |
/// +--------------------+-----------------------------+-------------+
/// | attributes         | Utf8                        | YES         |
/// | duration_nano      | Int64                       | YES         |
/// | end_time_unix_nano | Int64                       | YES         |
/// | service.name       | Dictionary(Int32, Utf8)     | YES         |
/// | span.kind          | Utf8                        | YES         |
/// | span.name          | Utf8                        | YES         |
/// | span_id            | Dictionary(Int32, Utf8)     | YES         |
/// | time               | Timestamp(Nanosecond, None) | NO          |
/// | trace_id           | Dictionary(Int32, Utf8)     | YES         |
/// | otel.status_code   | Utf8                        | YES         |
/// | parent_span_id     | Utf8                        | YES         |
/// +--------------------+-----------------------------+-------------+
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Show {
    /// Which `SHOW`-class statement this is, and any parameters it carries
    pub kind: ShowKind,
    /// schema of the output produced by this statement
    pub output_schema: DFSchemaRef,
}

/// The specific `SHOW`-class statement carried by a [`Show`] plan.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ShowKind {
    /// `DESCRIBE <query>`
    Describe {
        /// The schema to describe
        schema: Arc<Schema>,
    },
    /// `SHOW TABLES`
    Tables,
    /// `SHOW [FULL|EXTENDED] COLUMNS FROM <table>` and `DESCRIBE <table>`
    Columns {
        /// Table to describe
        table_ref: TableReference,
        /// How detailed the output should be
        detail: ColumnsDetail,
    },
    /// `SHOW CREATE TABLE <table>`
    CreateTable {
        /// Table to describe
        table_ref: TableReference,
    },
    /// `SHOW <variable>` / `SHOW ALL`
    Variables {
        /// The name of the variable to show, or `None` if all variables should be shown.
        name: Option<String>,
        /// Whether to include the `description` column (`SHOW ... VERBOSE`)
        verbose: bool,
    },
    /// `SHOW FUNCTIONS [LIKE <pattern>]`
    Functions {
        /// The `LIKE` pattern to filter function names by, if any
        filter: Option<String>,
    },
}

// Manual implementation of `PartialOrd`, returning none since there are no comparable types in
// `Show`. This allows `LogicalPlan` to derive `PartialOrd`.
impl PartialOrd for Show {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        // There is no relevant comparison for schemas
        None
    }
}

/// Options for EXPLAIN
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExplainOption {
    /// Include detailed debug info
    pub verbose: bool,
    /// Actually execute the plan and report metrics
    pub analyze: bool,
    /// Output syntax/format
    pub format: ExplainFormat,
    /// Statement-level override for `datafusion.explain.show_statistics`.
    /// `None` means "fall back to session config".
    pub show_statistics: Option<bool>,
    /// Statement-level override for `datafusion.explain.analyze_level`.
    /// `None` means "fall back to session config".
    pub analyze_level: Option<MetricType>,
    /// Statement-level override for `datafusion.explain.analyze_categories`.
    /// `None` means "fall back to session config".
    pub analyze_categories: Option<ExplainAnalyzeCategories>,
}

impl Default for ExplainOption {
    fn default() -> Self {
        ExplainOption {
            verbose: false,
            analyze: false,
            format: ExplainFormat::Indent,
            show_statistics: None,
            analyze_level: None,
            analyze_categories: None,
        }
    }
}

impl ExplainOption {
    /// Builder‐style setter for `verbose`
    pub fn with_verbose(mut self, verbose: bool) -> Self {
        self.verbose = verbose;
        self
    }

    /// Builder‐style setter for `analyze`
    pub fn with_analyze(mut self, analyze: bool) -> Self {
        self.analyze = analyze;
        self
    }

    /// Builder‐style setter for `format`
    pub fn with_format(mut self, format: ExplainFormat) -> Self {
        self.format = format;
        self
    }

    /// Builder-style setter for a statement-level override of
    /// `datafusion.explain.show_statistics`.
    pub fn with_show_statistics(mut self, show_statistics: Option<bool>) -> Self {
        self.show_statistics = show_statistics;
        self
    }

    /// Builder-style setter for a statement-level override of
    /// `datafusion.explain.analyze_level`.
    pub fn with_analyze_level(mut self, analyze_level: Option<MetricType>) -> Self {
        self.analyze_level = analyze_level;
        self
    }

    /// Builder-style setter for a statement-level override of
    /// `datafusion.explain.analyze_categories`.
    pub fn with_analyze_categories(
        mut self,
        analyze_categories: Option<ExplainAnalyzeCategories>,
    ) -> Self {
        self.analyze_categories = analyze_categories;
        self
    }
}

/// Produces a relation with string representations of
/// various parts of the plan
///
/// See [the documentation] for more information
///
/// [the documentation]: https://datafusion.apache.org/user-guide/sql/explain.html
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Explain {
    /// Should extra (detailed, intermediate plans) be included?
    pub verbose: bool,
    /// Output format for explain, if specified.
    /// If none, defaults to `text`
    pub explain_format: ExplainFormat,
    /// The logical plan that is being EXPLAIN'd
    pub plan: Arc<LogicalPlan>,
    /// Represent the various stages plans have gone through
    pub stringified_plans: Vec<StringifiedPlan>,
    /// The output schema of the explain (2 columns of text)
    pub schema: DFSchemaRef,
    /// Used by physical planner to check if should proceed with planning
    pub logical_optimization_succeeded: bool,
    /// Statement-level override for `datafusion.explain.show_statistics`.
    /// When `None`, the session-config value is used.
    pub show_statistics: Option<bool>,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Explain {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableExplain<'a> {
            /// Should extra (detailed, intermediate plans) be included?
            pub verbose: &'a bool,
            /// The logical plan that is being EXPLAIN'd
            pub plan: &'a Arc<LogicalPlan>,
            /// Represent the various stages plans have gone through
            pub stringified_plans: &'a Vec<StringifiedPlan>,
            /// Used by physical planner to check if should proceed with planning
            pub logical_optimization_succeeded: &'a bool,
            /// Statement-level override for show_statistics
            pub show_statistics: &'a Option<bool>,
        }
        let comparable_self = ComparableExplain {
            verbose: &self.verbose,
            plan: &self.plan,
            stringified_plans: &self.stringified_plans,
            logical_optimization_succeeded: &self.logical_optimization_succeeded,
            show_statistics: &self.show_statistics,
        };
        let comparable_other = ComparableExplain {
            verbose: &other.verbose,
            plan: &other.plan,
            stringified_plans: &other.stringified_plans,
            logical_optimization_succeeded: &other.logical_optimization_succeeded,
            show_statistics: &other.show_statistics,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Runs the actual plan, and then prints the physical plan with
/// with execution metrics.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Analyze {
    /// Should extra detail be included?
    pub verbose: bool,
    /// Output syntax/format for the rendered physical plan + metrics.
    pub format: ExplainFormat,
    /// The logical plan that is being EXPLAIN ANALYZE'd
    pub input: Arc<LogicalPlan>,
    /// The output schema of the explain (2 columns of text)
    pub schema: DFSchemaRef,
    /// Statement-level override for `datafusion.explain.analyze_level`.
    /// When `None`, the session-config value is used.
    pub analyze_level: Option<MetricType>,
    /// Statement-level override for `datafusion.explain.analyze_categories`.
    /// When `None`, the session-config value is used.
    pub analyze_categories: Option<ExplainAnalyzeCategories>,
}

// Manual implementation needed because of `schema` field and the lack of
// `PartialOrd` on `MetricType` / `ExplainAnalyzeCategories`. Ordering is
// defined over `(verbose, input)` and then falls back to `==` for the
// remaining statement-level override fields.
impl PartialOrd for Analyze {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.verbose.partial_cmp(&other.verbose) {
            Some(Ordering::Equal) => self.input.partial_cmp(&other.input),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Extension operator defined outside of DataFusion
// TODO(clippy): This clippy `allow` should be removed if
// the manual `PartialEq` is removed in favor of a derive.
// (see `PartialEq` the impl for details.)
#[allow(clippy::allow_attributes)]
#[allow(clippy::derived_hash_with_manual_eq)]
#[derive(Debug, Clone, Eq, Hash)]
pub struct Extension {
    /// The runtime extension operator
    pub node: Arc<dyn UserDefinedLogicalNode>,
}

// `PartialEq` cannot be derived for types containing `Arc<dyn Trait>`.
// This manual implementation should be removed if
// https://github.com/rust-lang/rust/issues/39128 is fixed.
impl PartialEq for Extension {
    fn eq(&self, other: &Self) -> bool {
        self.node.eq(&other.node)
    }
}

impl PartialOrd for Extension {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.node.partial_cmp(&other.node)
    }
}

/// Produces the first `n` tuples from its input and discards the rest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct Limit {
    /// Number of rows to skip before fetch
    pub skip: Option<Box<Expr>>,
    /// Maximum number of rows to fetch,
    /// None means fetching all rows
    pub fetch: Option<Box<Expr>>,
    /// The logical plan
    pub input: Arc<LogicalPlan>,
}

/// Different types of skip expression in Limit plan.
pub enum SkipType {
    /// The skip expression is a literal value.
    Literal(usize),
    /// Currently only supports expressions that can be folded into constants.
    UnsupportedExpr,
}

/// Different types of fetch expression in Limit plan.
pub enum FetchType {
    /// The fetch expression is a literal value.
    /// `Literal(None)` means the fetch expression is not provided.
    Literal(Option<usize>),
    /// Currently only supports expressions that can be folded into constants.
    UnsupportedExpr,
}

impl Limit {
    /// Get the skip type from the limit plan.
    pub fn get_skip_type(&self) -> Result<SkipType> {
        match self.skip.as_deref() {
            Some(expr) => match *expr {
                Expr::Literal(ScalarValue::Int64(s), _) => {
                    // `skip = NULL` is equivalent to `skip = 0`
                    let s = s.unwrap_or(0);
                    if s >= 0 {
                        let s = usize::try_from(s).map_err(|_| {
                            plan_datafusion_err!(
                                "OFFSET value {s} cannot be represented as usize"
                            )
                        })?;
                        Ok(SkipType::Literal(s))
                    } else {
                        plan_err!("OFFSET must be >=0, '{}' was provided", s)
                    }
                }
                _ => Ok(SkipType::UnsupportedExpr),
            },
            // `skip = None` is equivalent to `skip = 0`
            None => Ok(SkipType::Literal(0)),
        }
    }

    /// Get the fetch type from the limit plan.
    pub fn get_fetch_type(&self) -> Result<FetchType> {
        match self.fetch.as_deref() {
            Some(expr) => match *expr {
                Expr::Literal(ScalarValue::Int64(Some(s)), _) => {
                    if s >= 0 {
                        let s = usize::try_from(s).map_err(|_| {
                            plan_datafusion_err!(
                                "LIMIT value {s} cannot be represented as usize"
                            )
                        })?;
                        Ok(FetchType::Literal(Some(s)))
                    } else {
                        plan_err!("LIMIT must be >= 0, '{}' was provided", s)
                    }
                }
                Expr::Literal(ScalarValue::Int64(None), _) => {
                    Ok(FetchType::Literal(None))
                }
                _ => Ok(FetchType::UnsupportedExpr),
            },
            None => Ok(FetchType::Literal(None)),
        }
    }
}

/// Removes duplicate rows from the input
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum Distinct {
    /// Plain `DISTINCT` referencing all selection expressions
    All(Arc<LogicalPlan>),
    /// The `Postgres` addition, allowing separate control over DISTINCT'd and selected columns
    On(DistinctOn),
}

impl Distinct {
    /// return a reference to the nodes input
    pub fn input(&self) -> &Arc<LogicalPlan> {
        match self {
            Distinct::All(input) => input,
            Distinct::On(DistinctOn { input, .. }) => input,
        }
    }
}

/// Removes duplicate rows from the input
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DistinctOn {
    /// The `DISTINCT ON` clause expression list
    pub on_expr: Vec<Expr>,
    /// The selected projection expression list
    pub select_expr: Vec<Expr>,
    /// The `ORDER BY` clause, whose initial expressions must match those of the `ON` clause when
    /// present. Note that those matching expressions actually wrap the `ON` expressions with
    /// additional info pertaining to the sorting procedure (i.e. ASC/DESC, and NULLS FIRST/LAST).
    pub sort_expr: Option<Vec<SortExpr>>,
    /// The logical plan that is being DISTINCT'd
    pub input: Arc<LogicalPlan>,
    /// The schema description of the DISTINCT ON output
    pub schema: DFSchemaRef,
}

impl DistinctOn {
    /// Create a new `DistinctOn` struct.
    pub fn try_new(
        on_expr: Vec<Expr>,
        select_expr: Vec<Expr>,
        sort_expr: Option<Vec<SortExpr>>,
        input: Arc<LogicalPlan>,
    ) -> Result<Self> {
        if on_expr.is_empty() {
            return plan_err!("No `ON` expressions provided");
        }

        let on_expr = normalize_cols(on_expr, input.as_ref())?;
        let qualified_fields = exprlist_to_fields(select_expr.as_slice(), &input)?
            .into_iter()
            .collect();

        let dfschema = DFSchema::new_with_metadata(
            qualified_fields,
            input.schema().metadata().clone(),
        )?;

        let mut distinct_on = DistinctOn {
            on_expr,
            select_expr,
            sort_expr: None,
            input,
            schema: Arc::new(dfschema),
        };

        if let Some(sort_expr) = sort_expr {
            distinct_on = distinct_on.with_sort_expr(sort_expr)?;
        }

        Ok(distinct_on)
    }

    /// Try to update `self` with a new sort expressions.
    ///
    /// Validates that the sort expressions are a super-set of the `ON` expressions.
    pub fn with_sort_expr(mut self, sort_expr: Vec<SortExpr>) -> Result<Self> {
        let sort_expr = normalize_sorts(sort_expr, self.input.as_ref())?;

        // Check that the left-most sort expressions are the same as the `ON` expressions.
        let mut matched = true;
        for (on, sort) in self.on_expr.iter().zip(sort_expr.iter()) {
            if on != &sort.expr {
                matched = false;
                break;
            }
        }

        if self.on_expr.len() > sort_expr.len() || !matched {
            return plan_err!(
                "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
            );
        }

        self.sort_expr = Some(sort_expr);
        Ok(self)
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for DistinctOn {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableDistinctOn<'a> {
            /// The `DISTINCT ON` clause expression list
            pub on_expr: &'a Vec<Expr>,
            /// The selected projection expression list
            pub select_expr: &'a Vec<Expr>,
            /// The `ORDER BY` clause, whose initial expressions must match those of the `ON` clause when
            /// present. Note that those matching expressions actually wrap the `ON` expressions with
            /// additional info pertaining to the sorting procedure (i.e. ASC/DESC, and NULLS FIRST/LAST).
            pub sort_expr: &'a Option<Vec<SortExpr>>,
            /// The logical plan that is being DISTINCT'd
            pub input: &'a Arc<LogicalPlan>,
        }
        let comparable_self = ComparableDistinctOn {
            on_expr: &self.on_expr,
            select_expr: &self.select_expr,
            sort_expr: &self.sort_expr,
            input: &self.input,
        };
        let comparable_other = ComparableDistinctOn {
            on_expr: &other.on_expr,
            select_expr: &other.select_expr,
            sort_expr: &other.sort_expr,
            input: &other.input,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Aggregates its input based on a set of grouping and aggregate
/// expressions (e.g. SUM).
///
/// # Output Schema
///
/// The output schema is the group expressions followed by the aggregate
/// expressions in order.
///
/// For example, given the input schema `"A", "B", "C"` and the aggregate
/// `SUM(A) GROUP BY C+B`, the output schema will be `"C+B", "SUM(A)"` where
/// "C+B" and "SUM(A)" are the names of the output columns. Note that "C+B" is a
/// single new column
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
// mark non_exhaustive to encourage use of try_new/new()
#[non_exhaustive]
pub struct Aggregate {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// Grouping expressions
    pub group_expr: Vec<Expr>,
    /// Aggregate expressions.
    ///
    /// Note these *must* be either [`Expr::AggregateFunction`] or [`Expr::Alias`]
    pub aggr_expr: Vec<Expr>,
    /// The schema description of the aggregate output
    pub schema: DFSchemaRef,
}

impl Aggregate {
    /// Create a new aggregate operator.
    pub fn try_new(
        input: Arc<LogicalPlan>,
        group_expr: Vec<Expr>,
        aggr_expr: Vec<Expr>,
    ) -> Result<Self> {
        // Reject e.g. `sum(sum(x))` here rather than letting it reach physical
        // planning, which has no equivalent for a nested aggregate.
        check_aggregate_and_window_nesting(group_expr.iter().chain(aggr_expr.iter()))?;

        let group_expr = enumerate_grouping_sets(group_expr)?;

        let is_grouping_set = matches!(group_expr.as_slice(), [Expr::GroupingSet(_)]);

        let grouping_expr: Vec<&Expr> = grouping_set_to_exprlist(group_expr.as_slice())?;

        // Each distinct grouping column needs a bit in __grouping_id, whose largest
        // supported type is UInt64. Reject before constructing its schema or rewriting GROUPING.
        if is_grouping_set && grouping_expr.len() > u64::BITS as usize {
            return not_impl_err!(
                "Grouping sets with more than 64 columns are not supported, got {}",
                grouping_expr.len()
            );
        }

        let mut qualified_fields = exprlist_to_fields(grouping_expr, &input)?;

        // Even columns that cannot be null will become nullable when used in a grouping set.
        if is_grouping_set {
            qualified_fields = qualified_fields
                .into_iter()
                .map(|(q, f)| (q, f.as_ref().clone().with_nullable(true).into()))
                .collect::<Vec<_>>();
            let max_ordinal = max_grouping_set_duplicate_ordinal(&group_expr);
            qualified_fields.push((
                None,
                Field::new(
                    Self::INTERNAL_GROUPING_ID,
                    Self::grouping_id_type(qualified_fields.len(), max_ordinal),
                    false,
                )
                .into(),
            ));
        }

        qualified_fields.extend(exprlist_to_fields(aggr_expr.as_slice(), &input)?);

        let schema = DFSchema::new_with_metadata(
            qualified_fields,
            input.schema().metadata().clone(),
        )?;

        Self::try_new_with_schema(input, group_expr, aggr_expr, Arc::new(schema))
    }

    /// Create a new aggregate operator using the provided schema to avoid the overhead of
    /// building the schema again when the schema is already known.
    ///
    /// This method should only be called when you are absolutely sure that the schema being
    /// provided is correct for the aggregate. If in doubt, call [try_new](Self::try_new) instead.
    pub fn try_new_with_schema(
        input: Arc<LogicalPlan>,
        group_expr: Vec<Expr>,
        aggr_expr: Vec<Expr>,
        schema: DFSchemaRef,
    ) -> Result<Self> {
        if group_expr.is_empty() && aggr_expr.is_empty() {
            return plan_err!(
                "Aggregate requires at least one grouping or aggregate expression. \
                Aggregate without grouping expressions nor aggregate expressions is \
                logically equivalent to, but less efficient than, VALUES producing \
                single row. Please use VALUES instead."
            );
        }
        let group_expr_count = grouping_set_expr_count(&group_expr)?;
        if schema.fields().len() != group_expr_count + aggr_expr.len() {
            return plan_err!(
                "Aggregate schema has wrong number of fields. Expected {} got {}",
                group_expr_count + aggr_expr.len(),
                schema.fields().len()
            );
        }

        let aggregate_func_dependencies =
            calc_func_dependencies_for_aggregate(&group_expr, &input, &schema)?;
        let new_schema = Arc::unwrap_or_clone(schema);
        let schema = Arc::new(
            new_schema.with_functional_dependencies(aggregate_func_dependencies)?,
        );
        Ok(Self {
            input,
            group_expr,
            aggr_expr,
            schema,
        })
    }

    fn is_grouping_set(&self) -> bool {
        matches!(self.group_expr.as_slice(), [Expr::GroupingSet(_)])
    }

    /// Get the output expressions.
    pub(crate) fn output_expressions(&self) -> Result<Vec<&Expr>> {
        static INTERNAL_ID_EXPR: LazyLock<Expr> = LazyLock::new(|| {
            Expr::Column(Column::from_name(Aggregate::INTERNAL_GROUPING_ID))
        });
        let mut exprs = grouping_set_to_exprlist(self.group_expr.as_slice())?;
        if self.is_grouping_set() {
            exprs.push(&INTERNAL_ID_EXPR);
        }
        exprs.extend(self.aggr_expr.iter());
        debug_assert_eq!(exprs.len(), self.schema.fields().len());
        Ok(exprs)
    }

    /// Get the length of the group by expression in the output schema
    /// This is not simply group by expression length. Expression may be
    /// GroupingSet, etc. In these case we need to get inner expression lengths.
    pub fn group_expr_len(&self) -> Result<usize> {
        grouping_set_expr_count(&self.group_expr)
    }

    /// Returns the data type of the grouping id.
    ///
    /// The grouping ID packs two pieces of information into a single integer:
    /// - The low `group_exprs` bits are the semantic bitmask (a set bit means the
    ///   corresponding grouping expression is NULL for this grouping set).
    /// - The bits above position `group_exprs` encode a duplicate ordinal that
    ///   distinguishes multiple occurrences of the same grouping set pattern.
    ///
    /// `max_ordinal` is the highest ordinal value that will appear (0 when there
    /// are no duplicate grouping sets).  The type is chosen to be the smallest
    /// unsigned integer that can represent both parts.
    pub fn grouping_id_type(group_exprs: usize, max_ordinal: usize) -> DataType {
        let ordinal_bits = usize::BITS as usize - max_ordinal.leading_zeros() as usize;
        let total_bits = group_exprs + ordinal_bits;
        if total_bits <= 8 {
            DataType::UInt8
        } else if total_bits <= 16 {
            DataType::UInt16
        } else if total_bits <= 32 {
            DataType::UInt32
        } else {
            DataType::UInt64
        }
    }

    /// Internal column used when the aggregation is a grouping set.
    ///
    /// This column packs two values into a single unsigned integer:
    ///
    /// - **Low bits (positions 0 .. n-1)**: a semantic bitmask where each bit
    ///   represents one of the `n` grouping expressions.  The least significant
    ///   bit corresponds to the rightmost grouping expression.  A `1` bit means
    ///   the corresponding column is replaced with `NULL` for this grouping set;
    ///   a `0` bit means it is included.
    /// - **High bits (positions n and above)**: a *duplicate ordinal* that
    ///   distinguishes multiple occurrences of the same semantic grouping set
    ///   pattern within a single query.  The ordinal is `0` for the first
    ///   occurrence, `1` for the second, and so on.
    ///
    /// The integer type is chosen by [`Self::grouping_id_type`] to be the
    /// smallest `UInt8 / UInt16 / UInt32 / UInt64` that can represent both
    /// parts.
    ///
    /// For example, for the grouping expressions CUBE(a, b) (no duplicates),
    /// the grouping ID column will have the following values:
    ///     0b00: Both `a` and `b` are included
    ///     0b01: `b` is excluded
    ///     0b10: `a` is excluded
    ///     0b11: Both `a` and `b` are excluded
    ///
    /// When the same set appears twice and `n = 2`, the duplicate ordinal is
    /// packed into bit 2:
    ///     first occurrence:  `0b0_01` (ordinal = 0, mask = 0b01)
    ///     second occurrence: `0b1_01` (ordinal = 1, mask = 0b01)
    ///
    /// The GROUPING function always masks the value with `(1 << n) - 1` before
    /// interpreting it so the ordinal bits are invisible to user-facing SQL.
    pub const INTERNAL_GROUPING_ID: &'static str = "__grouping_id";
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Aggregate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.input.partial_cmp(&other.input) {
            Some(Ordering::Equal) => {
                match self.group_expr.partial_cmp(&other.group_expr) {
                    Some(Ordering::Equal) => self.aggr_expr.partial_cmp(&other.aggr_expr),
                    cmp => cmp,
                }
            }
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Returns the highest duplicate ordinal across all grouping sets in `group_expr`.
///
/// The ordinal for each occurrence of a grouping set pattern is its 0-based
/// index among identical entries. For example, if the same set appears three
/// times, the ordinals are 0, 1, 2 and this function returns 2.
/// Returns 0 when no grouping set is duplicated.
#[allow(clippy::allow_attributes, clippy::mutable_key_type)] // Expr contains Arc with interior mutability but is intentionally used as hash key
fn max_grouping_set_duplicate_ordinal(group_expr: &[Expr]) -> usize {
    if let Some(Expr::GroupingSet(GroupingSet::GroupingSets(sets))) = group_expr.first() {
        let mut counts: HashMap<&[Expr], usize> = HashMap::with_capacity(sets.len());
        for set in sets {
            *counts.entry(set).or_insert(0) += 1;
        }
        counts.into_values().max().unwrap_or(0).saturating_sub(1)
    } else {
        0
    }
}

/// Checks whether any expression in `group_expr` contains `Expr::GroupingSet`.
fn contains_grouping_set(group_expr: &[Expr]) -> bool {
    group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
}

/// Calculates functional dependencies for aggregate expressions.
fn calc_func_dependencies_for_aggregate(
    // Expressions in the GROUP BY clause:
    group_expr: &[Expr],
    // Input plan of the aggregate:
    input: &LogicalPlan,
    // Aggregate schema
    aggr_schema: &DFSchema,
) -> Result<FunctionalDependencies> {
    // We can do a case analysis on how to propagate functional dependencies based on
    // whether the GROUP BY in question contains a grouping set expression:
    // - If so, the functional dependencies will be empty because we cannot guarantee
    //   that GROUP BY expression results will be unique.
    // - Otherwise, it may be possible to propagate functional dependencies.
    if !contains_grouping_set(group_expr) {
        // One entry per GROUP BY output field, in the order of `aggr_schema`
        let group_exprs = grouping_set_to_exprlist(group_expr)?;
        let group_by_input_indices = group_exprs
            .iter()
            .map(|item| passthrough_field_index(item, input.schema()))
            .collect::<Vec<_>>();
        let computed_input_indices = group_exprs
            .iter()
            .zip(&group_by_input_indices)
            .map(|(item, input_idx)| match input_idx {
                Some(_) => None,
                None => deterministic_input_indices(item, input.schema()),
            })
            .collect::<Vec<_>>();
        let aggregate_func_dependencies =
            aggregate_functional_dependencies_with_computed_inputs(
                input.schema(),
                &group_by_input_indices,
                &computed_input_indices,
                aggr_schema,
            );
        Ok(aggregate_func_dependencies)
    } else {
        Ok(FunctionalDependencies::empty())
    }
}

/// Returns the input fields that `expr` reads, or `None` if `expr` is volatile,
/// contains a subquery or reads a column that is not an input field.
fn deterministic_input_indices(expr: &Expr, schema: &DFSchema) -> Option<Vec<usize>> {
    let has_subquery = expr
        .exists(|e| {
            Ok(matches!(
                e,
                Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
                    | Expr::OuterReferenceColumn(..)
            ))
        })
        .unwrap_or(true);
    if expr.is_volatile() || has_subquery {
        return None;
    }
    expr.column_refs()
        .into_iter()
        .map(|column| schema.index_of_column(column).ok())
        .collect()
}

/// This function projects functional dependencies of the `input` plan according
/// to projection expressions `exprs`.
fn calc_func_dependencies_for_project(
    exprs: &[Expr],
    input: &LogicalPlan,
) -> Result<FunctionalDependencies> {
    // Sentinel for projection outputs that do not map back to any input field.
    const COMPUTED_EXPR_INDEX: usize = usize::MAX;

    let input_func_dependencies = input.schema().functional_dependencies();
    // Projecting an empty set of dependencies always yields an empty set, so
    // skip resolving projection expressions against the input fields. This is
    // the common case because table sources carry no constraints by default.
    if input_func_dependencies.is_empty() {
        return Ok(FunctionalDependencies::empty());
    }

    let input_schema = input.schema();

    // Map each projection output position to its input column index.
    let proj_indices = exprs
        .iter()
        .map(|expr| {
            passthrough_field_index(expr, input_schema).unwrap_or(COMPUTED_EXPR_INDEX)
        })
        .collect::<Vec<_>>();

    Ok(input_func_dependencies
        .project_functional_dependencies(&proj_indices, exprs.len()))
}

/// Sorts its input according to a list of sort expressions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct Sort {
    /// The sort expressions
    pub expr: Vec<SortExpr>,
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// Optional fetch limit
    pub fetch: Option<usize>,
}

/// Join two logical plans on one or more join columns
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Join {
    /// Left input
    pub left: Arc<LogicalPlan>,
    /// Right input
    pub right: Arc<LogicalPlan>,
    /// Equijoin clause expressed as pairs of (left, right) join expressions
    pub on: Vec<(Expr, Expr)>,
    /// Filters applied during join (non-equi conditions)
    pub filter: Option<Expr>,
    /// Join type
    pub join_type: JoinType,
    /// Join constraint
    pub join_constraint: JoinConstraint,
    /// The output schema, containing fields from the left and right inputs
    pub schema: DFSchemaRef,
    /// Defines the null equality for the join.
    pub null_equality: NullEquality,
    /// Whether this join needs null-aware NOT IN semantics.
    ///
    /// For `LeftAnti`, if the right side contains any NULL in join keys, no rows are output and
    /// left rows with NULL join keys are also excluded.
    ///
    /// For `LeftMark`, the generated `mark` column becomes nullable so unmatched rows can produce
    /// `NULL` rather than `false` when SQL three-valued logic requires it.
    pub null_aware: bool,
    /// Number of `NOT IN` value keys of a null-aware join; ignored unless
    /// [`Self::null_aware`] is set.
    ///
    /// A scalar `x NOT IN (SELECT y ...)` has one value key, a multi-column
    /// `(a, b) NOT IN (SELECT x, y ...)` one per tuple element that can be
    /// NULL in scope. A tuple element that cannot be NULL on either side never
    /// makes the comparison UNKNOWN, so it is a scope key instead. The value keys
    /// are the leading equi-join keys (`on[..n]`, or the leading equality
    /// conjuncts of `filter` before they are extracted into `on`); any keys
    /// after them are correlation scope keys of a correlated subquery. A NULL
    /// in a value key follows SQL three-valued logic across the whole tuple,
    /// while the scope keys only select which subquery rows are compared.
    ///
    /// `0` leaves the count unset, which is the default of [`Self::try_new`]
    /// and the `LogicalPlanBuilder` join methods. Physical planning accepts an
    /// unset count only for a single-key join, a scalar `NOT IN`, and rejects
    /// it for more keys: no default can tell which of them are value keys.
    pub null_aware_value_keys: usize,
}

/// The ordered comparison used by an [`AsOfJoin`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct AsOfMatch {
    /// Expression evaluated against the left input.
    pub left: Expr,
    /// One of [`Operator::Lt`], [`Operator::LtEq`], [`Operator::Gt`], or
    /// [`Operator::GtEq`].
    pub op: Operator,
    /// Expression evaluated against the right input.
    pub right: Expr,
}

impl AsOfMatch {
    /// Creates an ordered ASOF match condition.
    pub fn new(left: Expr, op: Operator, right: Expr) -> Self {
        Self { left, op, right }
    }
}

impl TryFrom<Expr> for AsOfMatch {
    type Error = DataFusionError;

    fn try_from(condition: Expr) -> Result<Self> {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = condition else {
            return plan_err!("ASOF MATCH_CONDITION must be a single comparison");
        };
        if !matches!(
            op,
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return plan_err!(
                "ASOF MATCH_CONDITION requires <, <=, >, or >=, found {op}"
            );
        }
        Ok(Self::new(*left, op, *right))
    }
}

impl Display for AsOfMatch {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}", self.left, self.op, self.right)
    }
}

/// Match each left row with at most one ordered row from the right input.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AsOfJoin {
    /// Left input. Every left row is preserved exactly once.
    pub left: Arc<LogicalPlan>,
    /// Right input.
    pub right: Arc<LogicalPlan>,
    /// Equality clauses expressed as pairs of left and right expressions.
    pub on: Vec<(Expr, Expr)>,
    /// Ordered match condition.
    pub match_condition: Box<AsOfMatch>,
    /// Whether equality keys came from `ON` or `USING`.
    pub join_constraint: JoinConstraint,
    /// Output schema.
    pub schema: DFSchemaRef,
}

impl AsOfJoin {
    /// Creates an ASOF join and validates its logical contract.
    ///
    /// This is the pre-coercion boundary. The physical ASOF constructor repeats
    /// the shared operator, side-ownership, and determinism checks for direct
    /// physical-plan callers and adds execution-only constraints. Keep the
    /// shared checks aligned across both entry points.
    pub fn try_new(
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        on: Vec<(Expr, Expr)>,
        match_condition: AsOfMatch,
        join_constraint: JoinConstraint,
    ) -> Result<Self> {
        if !matches!(
            match_condition.op,
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return plan_err!(
                "ASOF MATCH_CONDITION requires <, <=, >, or >=, found {}",
                match_condition.op
            );
        }

        Self::validate_side(&match_condition.left, left.schema(), "left match")?;
        Self::validate_side(&match_condition.right, right.schema(), "right match")?;
        if match_condition.left.is_volatile() || match_condition.right.is_volatile() {
            return plan_err!("ASOF MATCH_CONDITION must be deterministic");
        }

        let left_type = match_condition.left.get_type(left.schema())?;
        let right_type = match_condition.right.get_type(right.schema())?;
        if crate::type_coercion::binary::comparison_coercion(&left_type, &right_type)
            .is_none()
        {
            return plan_err!(
                "ASOF match expressions have incompatible types {left_type} and {right_type}"
            );
        }

        for (left_expr, right_expr) in &on {
            Self::validate_side(left_expr, left.schema(), "left equality")?;
            Self::validate_side(right_expr, right.schema(), "right equality")?;
            if left_expr.is_volatile() || right_expr.is_volatile() {
                return plan_err!("ASOF equality expressions must be deterministic");
            }
            let left_type = left_expr.get_type(left.schema())?;
            let right_type = right_expr.get_type(right.schema())?;
            let Some(common_type) = crate::type_coercion::binary::comparison_coercion(
                &left_type,
                &right_type,
            ) else {
                return plan_err!(
                    "ASOF equality expressions have incompatible types {left_type} and {right_type}"
                );
            };
            if !crate::utils::can_hash(&common_type) {
                return plan_err!(
                    "ASOF equality expressions have unsupported hash type {common_type}"
                );
            }
        }

        if join_constraint == JoinConstraint::Using
            && on.iter().any(|(left, right)| {
                left.get_as_join_column().is_none()
                    || right.get_as_join_column().is_none()
            })
        {
            return plan_err!("ASOF USING keys must be columns");
        }

        let schema = build_asof_join_schema(left.schema(), right.schema())?;
        Ok(Self {
            left,
            right,
            on,
            match_condition: Box::new(match_condition),
            join_constraint,
            schema: Arc::new(schema),
        })
    }

    fn validate_side(expr: &Expr, schema: &DFSchema, name: &str) -> Result<()> {
        let mut columns = HashSet::new();
        expr_to_columns(expr, &mut columns)?;
        if columns.is_empty() {
            return plan_err!("ASOF {name} expression must reference its input");
        }
        if let Some(column) = columns
            .iter()
            .find(|column| !schema.is_column_from_schema(column))
        {
            return plan_err!(
                "ASOF {name} expression references column {column} outside its input"
            );
        }
        Ok(())
    }
}

impl PartialOrd for AsOfJoin {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.left,
            &self.right,
            &self.on,
            &self.match_condition,
            &self.join_constraint,
        )
            .partial_cmp(&(
                &other.left,
                &other.right,
                &other.on,
                &other.match_condition,
                &other.join_constraint,
            ))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl Join {
    /// Creates a new Join operator with automatically computed schema.
    ///
    /// This constructor computes the schema based on the join type and inputs,
    /// removing the need to manually specify the schema or call `recompute_schema`.
    ///
    /// # Arguments
    ///
    /// * `left` - Left input plan
    /// * `right` - Right input plan
    /// * `on` - Join condition as a vector of (left_expr, right_expr) pairs
    /// * `filter` - Optional filter expression (for non-equijoin conditions)
    /// * `join_type` - Type of join (Inner, Left, Right, etc.)
    /// * `join_constraint` - Join constraint (On, Using)
    /// * `null_equality` - How to handle nulls in join comparisons
    /// * `null_aware` - Whether this join needs null-aware NOT IN semantics
    ///
    /// # Returns
    ///
    /// A new Join operator with the computed schema
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        on: Vec<(Expr, Expr)>,
        filter: Option<Expr>,
        join_type: JoinType,
        join_constraint: JoinConstraint,
        null_equality: NullEquality,
        null_aware: bool,
    ) -> Result<Self> {
        let join_schema = build_join_schema(left.schema(), right.schema(), &join_type)?;

        Ok(Join {
            left,
            right,
            on,
            filter,
            join_type,
            join_constraint,
            schema: Arc::new(join_schema),
            null_equality,
            null_aware,
            null_aware_value_keys: 0,
        })
    }

    /// Sets the number of `NOT IN` value keys of a null-aware join, see
    /// [`Self::null_aware_value_keys`].
    pub fn with_null_aware_value_keys(mut self, null_aware_value_keys: usize) -> Self {
        self.null_aware_value_keys = null_aware_value_keys;
        self
    }

    /// Create Join with input which wrapped with projection, this method is used in physical planning only to help
    /// create the physical join.
    pub fn try_new_with_project_input(
        original: &LogicalPlan,
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        column_on: (Vec<Column>, Vec<Column>),
    ) -> Result<(Self, bool)> {
        let LogicalPlan::Join(original_join) = original else {
            return plan_err!("Could not create join with project input");
        };

        let mut left_sch = LogicalPlanBuilder::from(Arc::clone(&left));
        let mut right_sch = LogicalPlanBuilder::from(Arc::clone(&right));

        let mut requalified = false;

        // By definition, the resulting schema of an inner/left/right & full join will have first the left side fields and then the right,
        // potentially having duplicate field names. Note this will only qualify fields if they have not been qualified before.
        if original_join.join_type == JoinType::Inner
            || original_join.join_type == JoinType::Left
            || original_join.join_type == JoinType::Right
            || original_join.join_type == JoinType::Full
        {
            (left_sch, right_sch, requalified) =
                requalify_sides_if_needed(left_sch.clone(), right_sch.clone())?;
        }

        let on: Vec<(Expr, Expr)> = column_on
            .0
            .into_iter()
            .zip(column_on.1)
            .map(|(l, r)| (Expr::Column(l), Expr::Column(r)))
            .collect();

        let join_schema = build_join_schema(
            left_sch.schema(),
            right_sch.schema(),
            &original_join.join_type,
        )?;

        Ok((
            Join {
                left,
                right,
                on,
                filter: original_join.filter.clone(),
                join_type: original_join.join_type,
                join_constraint: original_join.join_constraint,
                schema: Arc::new(join_schema),
                null_equality: original_join.null_equality,
                null_aware: original_join.null_aware,
                null_aware_value_keys: original_join.null_aware_value_keys,
            },
            requalified,
        ))
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Join {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableJoin<'a> {
            /// Left input
            pub left: &'a Arc<LogicalPlan>,
            /// Right input
            pub right: &'a Arc<LogicalPlan>,
            /// Equijoin clause expressed as pairs of (left, right) join expressions
            pub on: &'a Vec<(Expr, Expr)>,
            /// Filters applied during join (non-equi conditions)
            pub filter: &'a Option<Expr>,
            /// Join type
            pub join_type: &'a JoinType,
            /// Join constraint
            pub join_constraint: &'a JoinConstraint,
            /// The null handling behavior for equalities
            pub null_equality: &'a NullEquality,
        }
        let comparable_self = ComparableJoin {
            left: &self.left,
            right: &self.right,
            on: &self.on,
            filter: &self.filter,
            join_type: &self.join_type,
            join_constraint: &self.join_constraint,
            null_equality: &self.null_equality,
        };
        let comparable_other = ComparableJoin {
            left: &other.left,
            right: &other.right,
            on: &other.on,
            filter: &other.filter,
            join_type: &other.join_type,
            join_constraint: &other.join_constraint,
            null_equality: &other.null_equality,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Subquery
#[derive(Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct Subquery {
    /// The subquery
    pub subquery: Arc<LogicalPlan>,
    /// The outer references used in the subquery
    pub outer_ref_columns: Vec<Expr>,
    /// Span information for subquery projection columns
    pub spans: Spans,
}

impl Normalizeable for Subquery {
    fn can_normalize(&self) -> bool {
        false
    }
}

impl NormalizeEq for Subquery {
    fn normalize_eq(&self, other: &Self) -> bool {
        // TODO: may be implement NormalizeEq for LogicalPlan?
        *self.subquery == *other.subquery
            && self.outer_ref_columns.len() == other.outer_ref_columns.len()
            && self
                .outer_ref_columns
                .iter()
                .zip(other.outer_ref_columns.iter())
                .all(|(a, b)| a.normalize_eq(b))
    }
}

impl Subquery {
    pub fn try_from_expr(plan: &Expr) -> Result<&Subquery> {
        match plan {
            Expr::ScalarSubquery(it) => Ok(it),
            Expr::Cast(cast) => Subquery::try_from_expr(cast.expr.as_ref()),
            _ => plan_err!("Could not coerce into ScalarSubquery!"),
        }
    }

    pub fn with_plan(&self, plan: Arc<LogicalPlan>) -> Subquery {
        Subquery {
            subquery: plan,
            outer_ref_columns: self.outer_ref_columns.clone(),
            spans: Spans::new(),
        }
    }
}

impl Debug for Subquery {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "<subquery>")
    }
}

/// Logical partitioning schemes.
///
/// A scheme can describe either requested repartitioning in
/// [`LogicalPlan::Repartition`] or a partitioning property declared by a source.
/// Some schemes are only valid as metadata until planner support is added.
///
/// For physical execution partitioning, see
/// [`datafusion_physical_expr::Partitioning`].
///
/// [`datafusion_physical_expr::Partitioning`]: https://docs.rs/datafusion/latest/datafusion/physical_expr/enum.Partitioning.html#
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum Partitioning {
    /// Allocate batches using a round-robin algorithm and the specified number of partitions
    RoundRobinBatch(usize),
    /// Allocate rows based on a hash of one of more expressions and the specified number
    /// of partitions.
    Hash(Vec<Expr>, usize),
    /// Partition rows by ranges.
    /// See [`RangePartitioning`] for the logical contract.
    Range(RangePartitioning),
    /// The DISTRIBUTE BY clause is used to repartition the data based on the input expressions
    DistributeBy(Vec<Expr>),
}

impl Partitioning {
    /// Return the number of partitions, if known.
    pub fn partition_count(&self) -> Option<usize> {
        match self {
            Self::RoundRobinBatch(partition_count) | Self::Hash(_, partition_count) => {
                Some(*partition_count)
            }
            Self::Range(range) => Some(range.partition_count()),
            Self::DistributeBy(_) => None,
        }
    }
}

/// Logical range partitioning.
///
/// [`RangePartitioning`] describes an ordered logical key space with split points.
///
/// - `ordering` defines the partitioning key and ordering using logical
///   [`SortExpr`]s.
/// - `split_points` define the boundaries between adjacent partitions.
///
/// Comparisons use the lexicographic order defined by `ordering`,
/// including `ASC`/`DESC` and null ordering. Split points must be ordered
/// according to that ordering, and each split point must have one value per
/// ordering expression. See [`SplitPoint`] for the shared boundary contract.
///
/// The expressions are resolved against the declaring plan's schema. This
/// constructor does not validate split point value types against the resolved
/// expression types. Like other user-specified data properties such as
/// sortedness, if a source declares range partitioning, it is responsible for
/// placing each row in the partition described by the split points. DataFusion
/// will not validate this is upheld.
///
/// NOTE: Range-aware optimizer and execution behavior will be introduced
/// incrementally. See
/// <https://github.com/apache/datafusion/issues/22395>.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct RangePartitioning {
    /// Ordered logical partitioning key.
    ordering: Vec<SortExpr>,
    /// Boundaries between adjacent partitions.
    split_points: Vec<SplitPoint>,
}

impl RangePartitioning {
    /// Creates logical range partitioning metadata and validates split point
    /// shape and ordering.
    pub fn try_new(
        ordering: Vec<SortExpr>,
        split_points: Vec<SplitPoint>,
    ) -> Result<Self> {
        if ordering.is_empty() {
            return plan_err!("Range partitioning requires non-empty ordering");
        }

        validate_range_split_points(&split_points, &logical_sort_options(&ordering))?;

        Ok(Self {
            ordering,
            split_points,
        })
    }

    /// Return the number of partitions.
    pub fn partition_count(&self) -> usize {
        self.split_points.len() + 1
    }

    /// Returns the ordering that defines the range key.
    pub fn ordering(&self) -> &[SortExpr] {
        &self.ordering
    }

    /// Returns the ordered split points between partitions.
    pub fn split_points(&self) -> &[SplitPoint] {
        &self.split_points
    }
}

fn logical_sort_options(ordering: &[SortExpr]) -> Vec<SortOptions> {
    ordering
        .iter()
        .map(|sort_expr| SortOptions {
            descending: !sort_expr.asc,
            nulls_first: sort_expr.nulls_first,
        })
        .collect()
}

impl Display for RangePartitioning {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let ordering = self.ordering().iter().map(ToString::to_string).join(", ");
        let split_points = self
            .split_points()
            .iter()
            .map(ToString::to_string)
            .join(", ");
        write!(
            f,
            "Range([{ordering}], [{split_points}], {})",
            self.partition_count()
        )
    }
}

/// Represent the unnesting operation on a list column, such as the recursion depth and
/// the output column name after unnesting
///
/// Example: given `ColumnUnnestList { output_column: "output_name", depth: 2 }`
///
/// ```text
///   input             output_name
///  ┌─────────┐      ┌─────────┐
///  │{{1,2}}  │      │ 1       │
///  ├─────────┼─────►├─────────┤
///  │{{3}}    │      │ 2       │
///  ├─────────┤      ├─────────┤
///  │{{4},{5}}│      │ 3       │
///  └─────────┘      ├─────────┤
///                   │ 4       │
///                   ├─────────┤
///                   │ 5       │
///                   └─────────┘
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ColumnUnnestList {
    pub output_column: Column,
    pub depth: usize,
}

impl Display for ColumnUnnestList {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}|depth={}", self.output_column, self.depth)
    }
}

/// Unnest a column that contains a nested list type. See
/// [`UnnestOptions`] for more details.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Unnest {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// Columns to run unnest on, can be a list of (List/Struct) columns
    pub exec_columns: Vec<Column>,
    /// refer to the indices(in the input schema) of columns
    /// that have type list to run unnest on
    pub list_type_columns: Vec<(usize, ColumnUnnestList)>,
    /// refer to the indices (in the input schema) of columns
    /// that have type struct to run unnest on
    pub struct_type_columns: Vec<usize>,
    /// Having items aligned with the output columns
    /// representing which column in the input schema each output column depends on
    pub dependency_indices: Vec<usize>,
    /// The output schema, containing the unnested field column.
    pub schema: DFSchemaRef,
    /// Options
    pub options: UnnestOptions,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for Unnest {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableUnnest<'a> {
            /// The incoming logical plan
            pub input: &'a Arc<LogicalPlan>,
            /// Columns to run unnest on, can be a list of (List/Struct) columns
            pub exec_columns: &'a Vec<Column>,
            /// refer to the indices(in the input schema) of columns
            /// that have type list to run unnest on
            pub list_type_columns: &'a Vec<(usize, ColumnUnnestList)>,
            /// refer to the indices (in the input schema) of columns
            /// that have type struct to run unnest on
            pub struct_type_columns: &'a Vec<usize>,
            /// Having items aligned with the output columns
            /// representing which column in the input schema each output column depends on
            pub dependency_indices: &'a Vec<usize>,
            /// Options
            pub options: &'a UnnestOptions,
        }
        let comparable_self = ComparableUnnest {
            input: &self.input,
            exec_columns: &self.exec_columns,
            list_type_columns: &self.list_type_columns,
            struct_type_columns: &self.struct_type_columns,
            dependency_indices: &self.dependency_indices,
            options: &self.options,
        };
        let comparable_other = ComparableUnnest {
            input: &other.input,
            exec_columns: &other.exec_columns,
            list_type_columns: &other.list_type_columns,
            struct_type_columns: &other.struct_type_columns,
            dependency_indices: &other.dependency_indices,
            options: &other.options,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl Unnest {
    pub fn try_new(
        input: Arc<LogicalPlan>,
        exec_columns: Vec<Column>,
        options: UnnestOptions,
    ) -> Result<Self> {
        if exec_columns.is_empty() {
            return plan_err!("unnest plan requires at least 1 column to unnest");
        }

        let mut list_columns: Vec<(usize, ColumnUnnestList)> = vec![];
        let mut struct_columns = vec![];
        let indices_to_unnest = exec_columns
            .iter()
            .map(|c| Ok((input.schema().index_of_column(c)?, c)))
            .collect::<Result<HashMap<usize, &Column>>>()?;

        let input_schema = input.schema();

        let mut dependency_indices = Vec::with_capacity(input_schema.fields().len());
        // Transform input schema into new schema
        // Given this comprehensive example
        //
        // input schema:
        // 1.col1_unnest_placeholder: list[list[int]],
        // 2.col1: list[list[int]]
        // 3.col2: list[int]
        // with unnest on unnest(col1,depth=2), unnest(col1,depth=1) and unnest(col2,depth=1)
        // output schema:
        // 1.unnest_col1_depth_2: int
        // 2.unnest_col1_depth_1: list[int]
        // 3.col1: list[list[int]]
        // 4.unnest_col2_depth_1: int
        // Meaning the placeholder column will be replaced by its unnested variation(s), note
        // the plural.
        let fields = input_schema
            .iter()
            .enumerate()
            .map(|(index, (original_qualifier, original_field))| {
                match indices_to_unnest.get(&index) {
                    Some(column_to_unnest) => {
                        let recursions_on_column = options
                            .recursions
                            .iter()
                            .filter(|p| -> bool { &p.input_column == *column_to_unnest })
                            .collect::<Vec<_>>();
                        let mut transformed_columns = recursions_on_column
                            .iter()
                            .map(|r| {
                                list_columns.push((
                                    index,
                                    ColumnUnnestList {
                                        output_column: r.output_column.clone(),
                                        depth: r.depth,
                                    },
                                ));
                                Ok(get_unnested_columns(
                                    &r.output_column.name,
                                    original_field,
                                    r.depth,
                                )?
                                .into_iter()
                                .next()
                                .unwrap()) // because unnesting a list column always result into one result
                            })
                            .collect::<Result<Vec<(Column, Arc<Field>)>>>()?;
                        if transformed_columns.is_empty() {
                            transformed_columns = get_unnested_columns(
                                &column_to_unnest.name,
                                original_field,
                                1,
                            )?;
                            match original_field.data_type() {
                                DataType::Struct(_) => {
                                    struct_columns.push(index);
                                }
                                DataType::List(_)
                                | DataType::FixedSizeList(_, _)
                                | DataType::LargeList(_)
                                | DataType::ListView(_)
                                | DataType::LargeListView(_) => {
                                    list_columns.push((
                                        index,
                                        ColumnUnnestList {
                                            output_column: Column::from_name(
                                                &column_to_unnest.name,
                                            ),
                                            depth: 1,
                                        },
                                    ));
                                }
                                _ => {}
                            }
                        }

                        // new columns dependent on the same original index
                        dependency_indices.extend(std::iter::repeat_n(
                            index,
                            transformed_columns.len(),
                        ));
                        Ok(transformed_columns
                            .iter()
                            .map(|(col, field)| {
                                (col.relation.to_owned(), field.to_owned())
                            })
                            .collect())
                    }
                    None => {
                        dependency_indices.push(index);
                        Ok(vec![(
                            original_qualifier.cloned(),
                            Arc::clone(original_field),
                        )])
                    }
                }
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        let metadata = input_schema.metadata().clone();
        let df_schema = DFSchema::new_with_metadata(fields, metadata)?;
        let list_indices: HashSet<_> =
            list_columns.iter().map(|(index, _)| *index).collect();
        // Struct unnest may replace one input column with several output columns,
        // so remap dependencies using the input index of each output column.
        let remap_indices = |indices: &[usize], exclude_lists: bool| {
            dependency_indices
                .iter()
                .enumerate()
                .filter_map(|(output_index, input_index)| {
                    (indices.contains(input_index)
                        && (!exclude_lists || !list_indices.contains(input_index)))
                    .then_some(output_index)
                })
                .collect()
        };
        let deps = FunctionalDependencies::new(
            input_schema
                .functional_dependencies()
                .iter()
                // A list input no longer determines the rows produced by unnest.
                // A struct input is also unsafe as a source: a null struct and
                // a non-null struct with all-null fields have the same outputs.
                .filter(|dep| {
                    dep.source_indices.iter().all(|index| {
                        !list_indices.contains(index) && !struct_columns.contains(index)
                    })
                })
                .map(|dep| FunctionalDependence {
                    source_indices: remap_indices(&dep.source_indices, false),
                    // The unnested values are not determined by the input key.
                    target_indices: remap_indices(&dep.target_indices, true),
                    // One input row can produce multiple output rows.
                    mode: if list_indices.is_empty() {
                        dep.mode
                    } else {
                        Dependency::Multi
                    },
                    ..dep.clone()
                })
                .collect(),
        );
        let schema = Arc::new(df_schema.with_functional_dependencies(deps)?);

        Ok(Unnest {
            input,
            exec_columns,
            list_type_columns: list_columns,
            struct_type_columns: struct_columns,
            dependency_indices,
            schema,
            options,
        })
    }
}

// Based on data type, either struct or a variant of list
// return a set of columns as the result of unnesting
// the input columns.
// For example, given a column with name "a",
// - List(Element) returns ["a"] with data type Element
// - Struct(field1, field2) returns ["a.field1","a.field2"]
// For list data type, an argument depth is used to specify
// the recursion level
fn get_unnested_columns(
    col_name: &String,
    field: &Field,
    depth: usize,
) -> Result<Vec<(Column, Arc<Field>)>> {
    let data_type = field.data_type();
    let mut qualified_columns = Vec::with_capacity(1);

    match data_type {
        DataType::List(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => {
            let field = get_unnested_list_field(data_type, depth)?;
            let new_field = Arc::new(
                field
                    .clone()
                    .with_name(col_name)
                    // Unnesting may produce NULLs even if the list is not null.
                    // For example: unnest([1], []) -> 1, null
                    .with_nullable(true),
            );
            let column = Column::from_name(col_name);
            // let column = Column::from((None, &new_field));
            qualified_columns.push((column, new_field));
        }
        DataType::Struct(fields) => {
            qualified_columns.extend(fields.iter().map(|f| {
                let new_name = format!("{}.{}", col_name, f.name());
                let column = Column::from_name(&new_name);
                let new_field = f
                    .as_ref()
                    .clone()
                    .with_name(new_name)
                    .with_nullable(field.is_nullable() || f.is_nullable());
                // let column = Column::from((None, &f));
                (column, Arc::new(new_field))
            }))
        }
        _ => {
            return internal_err!("trying to unnest on invalid data type {data_type}");
        }
    }
    Ok(qualified_columns)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::LogicalTableSource;
    use crate::logical_plan::table_scan;
    use crate::select_expr::SelectExpr;
    use crate::test::function_stub::{count, count_udaf};
    use crate::{
        GroupingSet, binary_expr, col, exists, in_subquery, lit, placeholder,
        scalar_subquery,
    };
    use arrow::datatypes::Metadata;
    use datafusion_common::metadata::ScalarAndMetadata;
    use datafusion_common::tree_node::{
        TransformedResult, TreeNodeRewriter, TreeNodeVisitor,
    };
    use datafusion_common::{Constraint, RecursionUnnestOption, not_impl_err};
    use insta::{assert_debug_snapshot, assert_snapshot};
    use std::hash::DefaultHasher;

    /// `LogicalPlan` is moved/swapped on every step of the planning hot path
    /// (every `mem::take` in an in-place rewriter, every `Arc<LogicalPlan>`
    /// write, every owned `map_*` traversal). Its size is set by the largest
    /// variant, so an oversized variant balloons cost for every other variant.
    ///
    /// Today the size-setter should be `Join` (~176 bytes); `DdlStatement` is
    /// boxed precisely so it does not dominate. If you grow a variant, please
    /// box the new large fields rather than letting this number creep up —
    /// see the analogous `test_size_of_expr` in `expr.rs`.
    #[test]
    fn test_size_of_logical_plan() {
        // `LogicalPlan` enum on aarch64 / x86_64. Today this matches
        // `Join`'s 176 bytes (the enum discriminant fits in `Join`'s
        // alignment padding); if `Join` grows or another variant overtakes
        // it, this number will move with the new size-setter.
        assert_eq!(size_of::<LogicalPlan>(), 176);
        // `DdlStatement` is `Ddl(DdlStatement)`'s payload; keep it below the
        // `Join` ceiling so it never re-becomes the size-setter.
        assert!(
            size_of::<DdlStatement>() < size_of::<Join>(),
            "DdlStatement ({} bytes) should stay smaller than Join ({} bytes); \
             box the new large variant rather than letting it dominate `LogicalPlan`.",
            size_of::<DdlStatement>(),
            size_of::<Join>(),
        );
        // Sanity check the two boxed variants stay boxed (so the payload
        // sits on the heap, not in the enum).
        assert_eq!(
            size_of::<Box<crate::CreateExternalTable>>(),
            8,
            "CreateExternalTable should be Box'd inside DdlStatement"
        );
        assert_eq!(
            size_of::<Box<crate::CreateFunction>>(),
            8,
            "CreateFunction should be Box'd inside DdlStatement"
        );
    }

    #[test]
    fn limit_literals_use_checked_usize_conversion() -> Result<()> {
        let value = i64::from(u32::MAX) + 1;
        let input = Arc::new(LogicalPlanBuilder::empty(false).build()?);
        let limit = Limit {
            skip: Some(Box::new(lit(value))),
            fetch: Some(Box::new(lit(value))),
            input,
        };

        if usize::BITS < 64 {
            assert!(limit.get_skip_type().is_err());
            assert!(limit.get_fetch_type().is_err());
        } else {
            let expected = usize::try_from(value).unwrap();
            let SkipType::Literal(skip) = limit.get_skip_type()? else {
                panic!("expected literal skip")
            };
            let FetchType::Literal(Some(fetch)) = limit.get_fetch_type()? else {
                panic!("expected literal fetch")
            };
            assert_eq!(skip, expected);
            assert_eq!(fetch, expected);
        }
        Ok(())
    }

    fn employee_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("first_name", DataType::Utf8, false),
            Field::new("last_name", DataType::Utf8, false),
            Field::new("state", DataType::Utf8, false),
            Field::new("salary", DataType::Int32, false),
        ])
    }

    #[test]
    fn unnest_remaps_functional_dependencies() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new_struct(
                "s",
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Int32, true),
                ],
                true,
            ),
            Field::new("k", DataType::Int32, false),
            Field::new_list(
                "xs",
                Field::new_list(
                    "item",
                    Field::new_list_field(DataType::Int32, true),
                    true,
                ),
                true,
            ),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let constraints = Constraints::new_unverified(vec![
            Constraint::PrimaryKey(vec![1]),
            Constraint::Unique(vec![0]),
            Constraint::Unique(vec![2]),
        ]);
        let source: Arc<dyn TableSource> =
            Arc::new(LogicalTableSource::new(schema).with_constraints(constraints));

        // Expanding a struct preserves row count and remaps keys and targets,
        // but a dependency sourced from the struct itself cannot be kept.
        let struct_only = LogicalPlanBuilder::scan("t", Arc::clone(&source), None)?
            .unnest_column("s")?
            .build()?;
        assert_eq!(
            struct_only.schema().functional_dependencies(),
            &FunctionalDependencies::new(vec![
                FunctionalDependence::new(vec![2], vec![0, 1, 2, 3, 4], false)
                    .with_mode(Dependency::Single),
                FunctionalDependence::new(vec![3], vec![0, 1, 2, 3, 4], true)
                    .with_mode(Dependency::Single),
            ])
        );

        // The two recursion outputs both replace the same list input. Neither
        // is determined by k, and a list-sourced dependency is no longer valid.
        let options = UnnestOptions::default()
            .with_recursions(RecursionUnnestOption {
                input_column: "xs".into(),
                output_column: "xs_depth_1".into(),
                depth: 1,
            })
            .with_recursions(RecursionUnnestOption {
                input_column: "xs".into(),
                output_column: "xs_depth_2".into(),
                depth: 2,
            });
        let plan = LogicalPlanBuilder::scan("t", source, None)?
            .unnest_columns_with_options(vec!["s".into(), "xs".into()], options)?
            .build()?;
        assert_eq!(plan.schema().fields().len(), 6);
        assert_eq!(
            plan.schema().functional_dependencies(),
            &FunctionalDependencies::new(vec![
                FunctionalDependence::new(vec![2], vec![0, 1, 2, 5], false,)
                    .with_mode(Dependency::Multi)
            ])
        );

        Ok(())
    }

    #[test]
    fn projection_with_leading_computed_column_preserves_pk() -> Result<()> {
        let constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let source = Arc::new(
            LogicalTableSource::new(Arc::new(employee_schema()))
                .with_constraints(constraints),
        );
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .project(vec![
                lit(1i32).alias("__common_expr_1"),
                col("id"),
                col("first_name"),
                col("salary"),
            ])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![1]);

        Ok(())
    }

    #[test]
    fn projection_with_leading_computed_column_and_wildcard_preserves_pk() -> Result<()> {
        let constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let source = Arc::new(
            LogicalTableSource::new(Arc::new(employee_schema()))
                .with_constraints(constraints),
        );
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .project(vec![
                SelectExpr::Expression(lit(1i32).alias("__common_expr_1")),
                SelectExpr::Wildcard(Default::default()),
            ])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert_eq!(plan.schema().fields().len(), 6);
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![1]);
        assert_eq!(deps[0].target_indices, vec![0, 1, 2, 3, 4, 5]);

        Ok(())
    }

    #[test]
    fn projection_with_alias_preserves_pk() -> Result<()> {
        let constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let source = Arc::new(
            LogicalTableSource::new(Arc::new(employee_schema()))
                .with_constraints(constraints),
        );
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .project(vec![col("id").alias("emp_id"), col("first_name")])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![0]);
        assert_eq!(deps[0].target_indices, vec![0, 1]);

        Ok(())
    }

    #[test]
    fn projection_over_unconstrained_table_has_no_dependencies() -> Result<()> {
        let source = Arc::new(LogicalTableSource::new(Arc::new(employee_schema())));
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .project(vec![col("id"), col("first_name")])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert!(deps.is_empty());

        Ok(())
    }

    #[test]
    fn aggregate_group_by_repeated_key_keeps_key_dependency() -> Result<()> {
        let constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let source = Arc::new(
            LogicalTableSource::new(Arc::new(employee_schema()))
                .with_constraints(constraints),
        );
        // `id` is in the GROUP BY list two times: as itself and as `k`.
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .aggregate(
                vec![col("id"), col("state"), col("id").alias("k")],
                Vec::<Expr>::new(),
            )?
            .build()?;

        // `id` alone still determines the row.
        let deps = plan.schema().functional_dependencies();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![0]);
        assert_eq!(deps[0].target_indices, vec![0, 1, 2]);

        Ok(())
    }

    #[test]
    fn projection_resolves_columns_not_flattened_names() -> Result<()> {
        // Build an input schema where a qualified field (`orders`.`id`) and an
        // unqualified field that is literally named `"orders.id"` (the name of
        // e.g. `CAST(orders.id AS INT)`) have the same flattened name. The
        // projection must resolve the column it references, not the first
        // field with the same flattened name.
        let schema = DFSchema::new_with_metadata(
            vec![
                (
                    Some(TableReference::bare("orders")),
                    Arc::new(Field::new("id", DataType::Int32, false)),
                ),
                (
                    None,
                    Arc::new(Field::new("orders.id", DataType::Int32, false)),
                ),
            ],
            Metadata::default(),
        )?
        .with_functional_dependencies(FunctionalDependencies::new(vec![
            FunctionalDependence::new(vec![0], vec![0, 1], false)
                .with_mode(Dependency::Single),
        ]))?;
        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(schema),
        });

        // References the *unqualified* second field, which is not a key.
        let exprs = vec![Expr::Column(Column::new_unqualified("orders.id"))];
        let deps = calc_func_dependencies_for_project(&exprs, &input)?;
        assert!(deps.is_empty());

        // References the qualified first field, which is a key.
        let exprs = vec![Expr::Column(Column::new(Some("orders"), "id"))];
        let deps = calc_func_dependencies_for_project(&exprs, &input)?;
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![0]);

        Ok(())
    }

    #[test]
    fn aggregate_group_by_on_primary_key_reports_single_dependency() -> Result<()> {
        let constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let source = Arc::new(
            LogicalTableSource::new(Arc::new(employee_schema()))
                .with_constraints(constraints),
        );
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .aggregate(vec![col("id")], vec![count(lit(true))])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![0]);
        assert_eq!(deps[0].mode, Dependency::Single);

        Ok(())
    }

    #[test]
    fn aggregate_group_by_without_constraints_still_reports_single_dependency()
    -> Result<()> {
        // Grouping guarantees uniqueness of the GROUP BY key regardless of
        // whether the input table carries any PRIMARY KEY / UNIQUE
        // constraints, so `aggregate_functional_dependencies` must still
        // report a `Single` dependency spanning the whole aggregate output.
        // This pins that behavior so the early return added for the (far
        // more common) case of an input with no functional dependencies at
        // all cannot be mistakenly widened to also skip this GROUP BY-only
        // dependency.
        let source = Arc::new(LogicalTableSource::new(Arc::new(employee_schema())));
        let plan = LogicalPlanBuilder::scan("employee_csv", source, None)?
            .aggregate(vec![col("id")], vec![count(lit(true))])?
            .build()?;

        let deps = plan.schema().functional_dependencies();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].source_indices, vec![0]);
        assert_eq!(deps[0].mode, Dependency::Single);

        Ok(())
    }

    fn i32_split_point(value: i32) -> SplitPoint {
        SplitPoint::new(vec![ScalarValue::Int32(Some(value))])
    }

    fn null_i32_split_point() -> SplitPoint {
        SplitPoint::new(vec![ScalarValue::Int32(None)])
    }

    #[test]
    fn logical_range_partitioning_validates_shape() {
        let range = RangePartitioning::try_new(
            vec![col("id").sort(true, true)],
            vec![i32_split_point(10), i32_split_point(20)],
        )
        .unwrap();
        assert_eq!(range.partition_count(), 3);

        let range = RangePartitioning::try_new(
            vec![col("id").sort(false, true)],
            vec![i32_split_point(20), i32_split_point(10)],
        )
        .unwrap();
        assert_eq!(range.partition_count(), 3);

        let err = RangePartitioning::try_new(vec![], vec![]).unwrap_err();
        assert!(err.to_string().contains("non-empty ordering"));

        let err = RangePartitioning::try_new(
            vec![col("id").sort(true, true), col("salary").sort(true, true)],
            vec![i32_split_point(10)],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("split point 0 has width 1, but ordering has width 2")
        );

        let err = RangePartitioning::try_new(
            vec![col("id").sort(true, true)],
            vec![i32_split_point(20), i32_split_point(10)],
        )
        .unwrap_err();
        assert!(err.to_string().contains("split points must be ordered"));

        let range = RangePartitioning::try_new(
            vec![col("id").sort(true, true)],
            vec![i32_split_point(10), i32_split_point(10)],
        )
        .unwrap();
        assert_eq!(range.partition_count(), 3);

        let range = RangePartitioning::try_new(
            vec![col("id").sort(true, true)],
            vec![null_i32_split_point(), i32_split_point(10)],
        )
        .unwrap();
        assert_eq!(range.partition_count(), 3);
    }

    #[test]
    fn logical_partitioning_reports_known_partition_count() -> Result<()> {
        let range = RangePartitioning::try_new(
            vec![col("id").sort(true, true)],
            vec![i32_split_point(10)],
        )?;

        assert_eq!(Partitioning::RoundRobinBatch(4).partition_count(), Some(4));
        assert_eq!(
            Partitioning::Hash(vec![col("id")], 8).partition_count(),
            Some(8)
        );
        assert_eq!(Partitioning::Range(range).partition_count(), Some(2));
        assert_eq!(
            Partitioning::DistributeBy(vec![col("id")]).partition_count(),
            None
        );

        Ok(())
    }

    #[test]
    fn logical_range_partitioning_participates_in_expression_rewrite() -> Result<()> {
        let input =
            table_scan(Some("employee_csv"), &employee_schema(), None)?.build()?;
        let plan = LogicalPlan::Repartition(Repartition {
            input: Arc::new(input),
            partitioning_scheme: Partitioning::Range(RangePartitioning::try_new(
                vec![col("id").sort(true, true)],
                vec![i32_split_point(10)],
            )?),
        });

        let mut visited_exprs = vec![];
        plan.apply_expressions(|expr| {
            visited_exprs.push(expr.to_string());
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(visited_exprs, vec!["id"]);

        let plan = plan
            .map_expressions(|expr| {
                if expr == col("id") {
                    Ok(Transformed::yes(col("salary")))
                } else {
                    Ok(Transformed::no(expr))
                }
            })?
            .data;

        let LogicalPlan::Repartition(Repartition {
            partitioning_scheme: Partitioning::Range(range),
            ..
        }) = plan
        else {
            unreachable!("expected range repartition");
        };
        assert_eq!(range.ordering()[0].expr, col("salary"));
        assert_eq!(range.partition_count(), 2);

        Ok(())
    }

    fn display_plan() -> Result<LogicalPlan> {
        let plan1 = table_scan(Some("employee_csv"), &employee_schema(), Some(vec![3]))?
            .build()?;

        table_scan(Some("employee_csv"), &employee_schema(), Some(vec![0, 3]))?
            .filter(in_subquery(col("state"), Arc::new(plan1)))?
            .project(vec![col("id")])?
            .build()
    }

    fn recursive_term_scan(name: &str, fields: Vec<Field>) -> Result<Arc<LogicalPlan>> {
        Ok(Arc::new(
            table_scan(Some(name), &Schema::new(fields), None)?.build()?,
        ))
    }

    #[test]
    fn recursive_query_widens_nullability_per_column() -> Result<()> {
        // Column `a` is non-nullable in both terms and must stay non-nullable;
        // column `b` is non-nullable in the static term but nullable in the
        // recursive term, so the output must widen it to nullable.
        let static_term = recursive_term_scan(
            "static",
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ],
        )?;
        let recursive_term = recursive_term_scan(
            "rec",
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, true),
            ],
        )?;

        let query =
            RecursiveQuery::try_new("t".to_string(), static_term, recursive_term, false)?;

        // Names and types are taken from the static term.
        assert_eq!(query.schema.field(0).name(), "a");
        assert_eq!(query.schema.field(1).name(), "b");
        assert_eq!(query.schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(query.schema.field(1).data_type(), &DataType::Int32);
        // Nullability is widened independently per column.
        assert!(!query.schema.field(0).is_nullable());
        assert!(query.schema.field(1).is_nullable());
        // `schema()` returns the widened recursive-query schema.
        assert_eq!(
            LogicalPlan::RecursiveQuery(query.clone()).schema(),
            &query.schema
        );
        Ok(())
    }

    #[test]
    fn recursive_query_rejects_column_count_mismatch() -> Result<()> {
        let static_term =
            recursive_term_scan("static", vec![Field::new("a", DataType::Int32, false)])?;
        let recursive_term = recursive_term_scan(
            "rec",
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ],
        )?;

        let err =
            RecursiveQuery::try_new("t".to_string(), static_term, recursive_term, false)
                .unwrap_err();
        assert!(
            err.strip_backtrace()
                .contains("must have the same number of columns"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn test_display_indent() -> Result<()> {
        let plan = display_plan()?;

        assert_snapshot!(plan.display_indent(), @r"
        Projection: employee_csv.id
          Filter: employee_csv.state IN (<subquery>)
            Subquery:
              TableScan: employee_csv projection=[state]
            TableScan: employee_csv projection=[id, state]
        ");
        Ok(())
    }

    #[test]
    fn test_display_indent_schema() -> Result<()> {
        let plan = display_plan()?;

        assert_snapshot!(plan.display_indent_schema(), @r"
        Projection: employee_csv.id [id:Int32]
          Filter: employee_csv.state IN (<subquery>) [id:Int32, state:Utf8]
            Subquery: [state:Utf8]
              TableScan: employee_csv projection=[state] [state:Utf8]
            TableScan: employee_csv projection=[id, state] [id:Int32, state:Utf8]
        ");
        Ok(())
    }

    #[test]
    fn test_display_subquery_alias() -> Result<()> {
        let plan1 = table_scan(Some("employee_csv"), &employee_schema(), Some(vec![3]))?
            .build()?;
        let plan1 = Arc::new(plan1);

        let plan =
            table_scan(Some("employee_csv"), &employee_schema(), Some(vec![0, 3]))?
                .project(vec![col("id"), exists(plan1).alias("exists")])?
                .build();

        assert_snapshot!(plan?.display_indent(), @r"
        Projection: employee_csv.id, EXISTS (<subquery>) AS exists
          Subquery:
            TableScan: employee_csv projection=[state]
          TableScan: employee_csv projection=[id, state]
        ");
        Ok(())
    }

    #[test]
    fn test_display_graphviz() -> Result<()> {
        let plan = display_plan()?;

        // just test for a few key lines in the output rather than the
        // whole thing to make test maintenance easier.
        assert_snapshot!(plan.display_graphviz(), @r#"
        // Begin DataFusion GraphViz Plan,
        // display it online here: https://dreampuf.github.io/GraphvizOnline

        digraph {
          subgraph cluster_1
          {
            graph[label="LogicalPlan"]
            2[shape=box label="Projection: employee_csv.id"]
            3[shape=box label="Filter: employee_csv.state IN (<subquery>)"]
            2 -> 3 [arrowhead=none, arrowtail=normal, dir=back]
            4[shape=box label="Subquery:"]
            3 -> 4 [arrowhead=none, arrowtail=normal, dir=back]
            5[shape=box label="TableScan: employee_csv projection=[state]"]
            4 -> 5 [arrowhead=none, arrowtail=normal, dir=back]
            6[shape=box label="TableScan: employee_csv projection=[id, state]"]
            3 -> 6 [arrowhead=none, arrowtail=normal, dir=back]
          }
          subgraph cluster_7
          {
            graph[label="Detailed LogicalPlan"]
            8[shape=box label="Projection: employee_csv.id\nSchema: [id:Int32]"]
            9[shape=box label="Filter: employee_csv.state IN (<subquery>)\nSchema: [id:Int32, state:Utf8]"]
            8 -> 9 [arrowhead=none, arrowtail=normal, dir=back]
            10[shape=box label="Subquery:\nSchema: [state:Utf8]"]
            9 -> 10 [arrowhead=none, arrowtail=normal, dir=back]
            11[shape=box label="TableScan: employee_csv projection=[state]\nSchema: [state:Utf8]"]
            10 -> 11 [arrowhead=none, arrowtail=normal, dir=back]
            12[shape=box label="TableScan: employee_csv projection=[id, state]\nSchema: [id:Int32, state:Utf8]"]
            9 -> 12 [arrowhead=none, arrowtail=normal, dir=back]
          }
        }
        // End DataFusion GraphViz Plan
        "#);
        Ok(())
    }

    #[test]
    fn test_display_pg_json() -> Result<()> {
        let plan = display_plan()?;

        assert_snapshot!(plan.display_pg_json(), @r#"
        [
          {
            "Plan": {
              "Node Type": "Projection",
              "Expressions": [
                "employee_csv.id"
              ],
              "Plans": [
                {
                  "Node Type": "Filter",
                  "Condition": "employee_csv.state IN (<subquery>)",
                  "Plans": [
                    {
                      "Node Type": "Subquery",
                      "Plans": [
                        {
                          "Node Type": "TableScan",
                          "Relation Name": "employee_csv",
                          "Plans": [],
                          "Output": [
                            "state"
                          ]
                        }
                      ],
                      "Output": [
                        "state"
                      ]
                    },
                    {
                      "Node Type": "TableScan",
                      "Relation Name": "employee_csv",
                      "Plans": [],
                      "Output": [
                        "id",
                        "state"
                      ]
                    }
                  ],
                  "Output": [
                    "id",
                    "state"
                  ]
                }
              ],
              "Output": [
                "id"
              ]
            }
          }
        ]
        "#);
        Ok(())
    }

    /// Tests for the Visitor trait and walking logical plan nodes
    #[derive(Debug, Default)]
    struct OkVisitor {
        strings: Vec<String>,
    }

    impl<'n> TreeNodeVisitor<'n> for OkVisitor {
        type Node = LogicalPlan;

        fn f_down(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            let s = match plan {
                LogicalPlan::Projection { .. } => "pre_visit Projection",
                LogicalPlan::Filter { .. } => "pre_visit Filter",
                LogicalPlan::TableScan { .. } => "pre_visit TableScan",
                _ => {
                    return not_impl_err!("unknown plan type");
                }
            };

            self.strings.push(s.into());
            Ok(TreeNodeRecursion::Continue)
        }

        fn f_up(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            let s = match plan {
                LogicalPlan::Projection { .. } => "post_visit Projection",
                LogicalPlan::Filter { .. } => "post_visit Filter",
                LogicalPlan::TableScan { .. } => "post_visit TableScan",
                _ => {
                    return not_impl_err!("unknown plan type");
                }
            };

            self.strings.push(s.into());
            Ok(TreeNodeRecursion::Continue)
        }
    }

    #[test]
    fn visit_order() {
        let mut visitor = OkVisitor::default();
        let plan = test_plan();
        let res = plan.visit_with_subqueries(&mut visitor);
        assert!(res.is_ok());

        assert_debug_snapshot!(visitor.strings, @r#"
        [
            "pre_visit Projection",
            "pre_visit Filter",
            "pre_visit TableScan",
            "post_visit TableScan",
            "post_visit Filter",
            "post_visit Projection",
        ]
        "#);
    }

    #[derive(Debug, Default)]
    /// Counter than counts to zero and returns true when it gets there
    struct OptionalCounter {
        val: Option<usize>,
    }

    impl OptionalCounter {
        fn new(val: usize) -> Self {
            Self { val: Some(val) }
        }
        // Decrements the counter by 1, if any, returning true if it hits zero
        fn dec(&mut self) -> bool {
            if Some(0) == self.val {
                true
            } else {
                self.val = self.val.take().map(|i| i - 1);
                false
            }
        }
    }

    #[derive(Debug, Default)]
    /// Visitor that returns false after some number of visits
    struct StoppingVisitor {
        inner: OkVisitor,
        /// When Some(0) returns false from pre_visit
        return_false_from_pre_in: OptionalCounter,
        /// When Some(0) returns false from post_visit
        return_false_from_post_in: OptionalCounter,
    }

    impl<'n> TreeNodeVisitor<'n> for StoppingVisitor {
        type Node = LogicalPlan;

        fn f_down(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if self.return_false_from_pre_in.dec() {
                return Ok(TreeNodeRecursion::Stop);
            }
            self.inner.f_down(plan)?;

            Ok(TreeNodeRecursion::Continue)
        }

        fn f_up(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if self.return_false_from_post_in.dec() {
                return Ok(TreeNodeRecursion::Stop);
            }

            self.inner.f_up(plan)
        }
    }

    /// test early stopping in pre-visit
    #[test]
    fn early_stopping_pre_visit() {
        let mut visitor = StoppingVisitor {
            return_false_from_pre_in: OptionalCounter::new(2),
            ..Default::default()
        };
        let plan = test_plan();
        let res = plan.visit_with_subqueries(&mut visitor);
        assert!(res.is_ok());

        assert_debug_snapshot!(
            visitor.inner.strings,
            @r#"
        [
            "pre_visit Projection",
            "pre_visit Filter",
        ]
        "#
        );
    }

    #[test]
    fn early_stopping_post_visit() {
        let mut visitor = StoppingVisitor {
            return_false_from_post_in: OptionalCounter::new(1),
            ..Default::default()
        };
        let plan = test_plan();
        let res = plan.visit_with_subqueries(&mut visitor);
        assert!(res.is_ok());

        assert_debug_snapshot!(
            visitor.inner.strings,
            @r#"
        [
            "pre_visit Projection",
            "pre_visit Filter",
            "pre_visit TableScan",
            "post_visit TableScan",
        ]
        "#
        );
    }

    #[derive(Debug, Default)]
    /// Visitor that returns an error after some number of visits
    struct ErrorVisitor {
        inner: OkVisitor,
        /// When Some(0) returns false from pre_visit
        return_error_from_pre_in: OptionalCounter,
        /// When Some(0) returns false from post_visit
        return_error_from_post_in: OptionalCounter,
    }

    impl<'n> TreeNodeVisitor<'n> for ErrorVisitor {
        type Node = LogicalPlan;

        fn f_down(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if self.return_error_from_pre_in.dec() {
                return not_impl_err!("Error in pre_visit");
            }

            self.inner.f_down(plan)
        }

        fn f_up(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if self.return_error_from_post_in.dec() {
                return not_impl_err!("Error in post_visit");
            }

            self.inner.f_up(plan)
        }
    }

    #[test]
    fn error_pre_visit() {
        let mut visitor = ErrorVisitor {
            return_error_from_pre_in: OptionalCounter::new(2),
            ..Default::default()
        };
        let plan = test_plan();
        let res = plan.visit_with_subqueries(&mut visitor).unwrap_err();
        assert_snapshot!(
            res.strip_backtrace(),
            @"This feature is not implemented: Error in pre_visit"
        );
        assert_debug_snapshot!(
            visitor.inner.strings,
            @r#"
        [
            "pre_visit Projection",
            "pre_visit Filter",
        ]
        "#
        );
    }

    #[test]
    fn error_post_visit() {
        let mut visitor = ErrorVisitor {
            return_error_from_post_in: OptionalCounter::new(1),
            ..Default::default()
        };
        let plan = test_plan();
        let res = plan.visit_with_subqueries(&mut visitor).unwrap_err();
        assert_snapshot!(
            res.strip_backtrace(),
            @"This feature is not implemented: Error in post_visit"
        );
        assert_debug_snapshot!(
            visitor.inner.strings,
            @r#"
        [
            "pre_visit Projection",
            "pre_visit Filter",
            "pre_visit TableScan",
            "post_visit TableScan",
        ]
        "#
        );
    }

    #[test]
    fn test_partial_eq_hash_and_partial_ord() {
        let empty_values = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        }));

        let count_window_function = |schema| {
            Window::try_new_with_schema(
                vec![Expr::WindowFunction(Box::new(WindowFunction::new(
                    WindowFunctionDefinition::AggregateUDF(count_udaf()),
                    vec![],
                )))],
                Arc::clone(&empty_values),
                Arc::new(schema),
            )
            .unwrap()
        };

        let schema_without_metadata = || {
            DFSchema::from_unqualified_fields(
                vec![Field::new("count", DataType::Int64, false)].into(),
                HashMap::new(),
            )
            .unwrap()
        };

        let schema_with_metadata = || {
            DFSchema::from_unqualified_fields(
                vec![Field::new("count", DataType::Int64, false)].into(),
                Metadata::new().with("key", "value"),
            )
            .unwrap()
        };

        // A Window
        let f = count_window_function(schema_without_metadata());

        // Same like `f`, different instance
        let f2 = count_window_function(schema_without_metadata());
        assert_eq!(f, f2);
        assert_eq!(hash(&f), hash(&f2));
        assert_eq!(f.partial_cmp(&f2), Some(Ordering::Equal));

        // Same like `f`, except for schema metadata
        let o = count_window_function(schema_with_metadata());
        assert_ne!(f, o);
        assert_ne!(hash(&f), hash(&o)); // hash can collide for different values but does not collide in this test
        assert_eq!(f.partial_cmp(&o), None);
    }

    fn hash<T: Hash>(value: &T) -> u64 {
        let hasher = &mut DefaultHasher::new();
        value.hash(hasher);
        hasher.finish()
    }

    #[test]
    fn projection_expr_schema_mismatch() -> Result<()> {
        let empty_schema = Arc::new(DFSchema::empty());
        let p = Projection::try_new_with_schema(
            vec![col("a")],
            Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::clone(&empty_schema),
            })),
            empty_schema,
        );
        assert_snapshot!(p.unwrap_err().strip_backtrace(), @"Error during planning: Projection has mismatch between number of expressions (1) and number of fields in schema (0)");
        Ok(())
    }

    fn test_plan() -> LogicalPlan {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("state", DataType::Utf8, false),
        ]);

        table_scan(TableReference::none(), &schema, Some(vec![0, 1]))
            .unwrap()
            .filter(col("state").eq(lit("CO")))
            .unwrap()
            .project(vec![col("id")])
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn min_rows_is_a_conservative_lower_bound() -> Result<()> {
        let no_rows = LogicalPlanBuilder::empty(false).build()?;
        let one_row = LogicalPlanBuilder::empty(true).build()?;
        assert_eq!(no_rows.min_rows(), 0);
        assert_eq!(no_rows.max_rows(), Some(0));
        assert_eq!(one_row.min_rows(), 1);
        assert_eq!(one_row.max_rows(), Some(1));

        let projection = LogicalPlanBuilder::from(one_row.clone())
            .project(vec![lit(1)])?
            .build()?;
        assert_eq!(projection.min_rows(), 1);

        let filter = LogicalPlanBuilder::from(projection.clone())
            .filter(lit(true))?
            .build()?;
        assert_eq!(filter.min_rows(), 0);

        let aggregate = LogicalPlanBuilder::from(no_rows)
            .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])?
            .build()?;
        assert_eq!(aggregate.min_rows(), 1);

        let offset = LogicalPlanBuilder::from(projection.clone())
            .limit(1, None)?
            .build()?;
        assert_eq!(offset.min_rows(), 0);

        let union = LogicalPlanBuilder::from(projection.clone())
            .union(projection)?
            .build()?;
        assert_eq!(union.min_rows(), 2);
        assert_eq!(
            LogicalPlanBuilder::from(union)
                .distinct()?
                .build()?
                .min_rows(),
            1
        );

        let values =
            LogicalPlanBuilder::values(vec![vec![lit(1)], vec![lit(2)]])?.build()?;
        assert_eq!(values.min_rows(), 2);

        let sort_key = col("column1").sort(true, false);
        let sort = LogicalPlanBuilder::from(values.clone())
            .sort(vec![sort_key.clone()])?
            .build()?;
        assert_eq!(sort.min_rows(), 2);
        let sort_with_fetch = LogicalPlanBuilder::from(values.clone())
            .sort_with_limit(vec![sort_key], Some(1))?
            .build()?;
        assert_eq!(sort_with_fetch.min_rows(), 1);

        let limit = LogicalPlanBuilder::from(values.clone())
            .limit(1, Some(5))?
            .build()?;
        assert_eq!(limit.min_rows(), 1);

        let grouped = LogicalPlanBuilder::from(values)
            .aggregate(vec![col("column1")], vec![count(lit(1))])?
            .build()?;
        assert_eq!(grouped.min_rows(), 0);

        let scan = table_scan(Some("employee"), &employee_schema(), None)?.build()?;
        assert_eq!(scan.min_rows(), 0);

        Ok(())
    }

    #[test]
    fn min_rows_of_joins() -> Result<()> {
        let two_rows = LogicalPlanBuilder::values(vec![vec![lit(1)], vec![lit(2)]])?
            .alias("l")?
            .build()?;
        let one_row = LogicalPlanBuilder::values(vec![vec![lit(1)]])?
            .alias("r")?
            .build()?;

        let cross_join = LogicalPlanBuilder::from(two_rows.clone())
            .cross_join(one_row.clone())?
            .build()?;
        assert_eq!(cross_join.min_rows(), 2);

        let asof_join = LogicalPlanBuilder::from(two_rows.clone())
            .asof_join_on(
                one_row.clone(),
                None,
                col("l.column1").gt_eq(col("r.column1")),
            )?
            .build()?;
        assert_eq!(asof_join.min_rows(), 2);

        for (join_type, expected_min_rows) in [
            // An inner join with a join condition may filter out every row,
            // while outer joins preserve the rows of the outer side(s).
            (JoinType::Inner, 0),
            (JoinType::Left, 2),
            (JoinType::Right, 1),
            (JoinType::Full, 2),
            (JoinType::LeftSemi, 0),
        ] {
            let join = LogicalPlanBuilder::from(two_rows.clone())
                .join_on(
                    one_row.clone(),
                    join_type,
                    [col("l.column1").eq(col("r.column1"))],
                )?
                .build()?;
            assert_eq!(join.min_rows(), expected_min_rows, "{join_type} join");
        }

        Ok(())
    }

    #[test]
    fn test_replace_invalid_placeholder() {
        // test empty placeholder
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .filter(col("id").eq(placeholder("")))
            .unwrap()
            .build()
            .unwrap();

        let param_values = vec![ScalarValue::Int32(Some(42))];
        plan.replace_params_with_values(&param_values.clone().into())
            .expect_err("unexpectedly succeeded to replace an invalid placeholder");

        // test $0 placeholder
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .filter(col("id").eq(placeholder("$0")))
            .unwrap()
            .build()
            .unwrap();

        plan.replace_params_with_values(&param_values.clone().into())
            .expect_err("unexpectedly succeeded to replace an invalid placeholder");

        // test $00 placeholder
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .filter(col("id").eq(placeholder("$00")))
            .unwrap()
            .build()
            .unwrap();

        plan.replace_params_with_values(&param_values.into())
            .expect_err("unexpectedly succeeded to replace an invalid placeholder");
    }

    #[test]
    fn test_replace_placeholder_mismatched_metadata() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        // Create a prepared statement with explicit fields that do not have metadata
        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .filter(col("id").eq(placeholder("$1")))
            .unwrap()
            .build()
            .unwrap();
        let prepared_builder = LogicalPlanBuilder::new(plan)
            .prepare(
                "".to_string(),
                vec![Field::new("", DataType::Int32, true).into()],
            )
            .unwrap();

        // Attempt to bind a parameter with metadata
        let mut scalar_meta = HashMap::new();
        scalar_meta.insert("some_key".to_string(), "some_value".to_string());
        let param_values = ParamValues::List(vec![ScalarAndMetadata::new(
            ScalarValue::Int32(Some(42)),
            Some(scalar_meta.into()),
        )]);
        prepared_builder
            .plan()
            .clone()
            .with_param_values(param_values)
            .expect_err("prepared field metadata mismatch unexpectedly succeeded");
    }

    #[test]
    fn test_replace_placeholder_empty_relation_valid_schema() {
        // SELECT $1, $2;
        let plan = LogicalPlanBuilder::empty(false)
            .project(vec![
                SelectExpr::from(placeholder("$1")),
                SelectExpr::from(placeholder("$2")),
            ])
            .unwrap()
            .build()
            .unwrap();

        // original
        assert_snapshot!(plan.display_indent_schema(), @r"
        Projection: $1, $2 [$1:Null;N, $2:Null;N]
          EmptyRelation: rows=0 []
        ");

        let plan = plan
            .with_param_values(vec![ScalarValue::from(1i32), ScalarValue::from("s")])
            .unwrap();

        // replaced
        assert_snapshot!(plan.display_indent_schema(), @r#"
        Projection: Int32(1) AS $1, Utf8("s") AS $2 [$1:Int32, $2:Utf8]
          EmptyRelation: rows=0 []
        "#);
    }

    #[test]
    fn test_nullable_schema_after_grouping_set() {
        let schema = Schema::new(vec![
            Field::new("foo", DataType::Int32, false),
            Field::new("bar", DataType::Int32, false),
        ]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .aggregate(
                vec![Expr::GroupingSet(GroupingSet::GroupingSets(vec![
                    vec![col("foo")],
                    vec![col("bar")],
                ]))],
                vec![count(lit(true))],
            )
            .unwrap()
            .build()
            .unwrap();

        let output_schema = plan.schema();

        assert!(
            output_schema
                .field_with_name(None, "foo")
                .unwrap()
                .is_nullable(),
        );
        assert!(
            output_schema
                .field_with_name(None, "bar")
                .unwrap()
                .is_nullable()
        );
    }

    #[test]
    fn grouping_id_type_accounts_for_duplicate_ordinal_bits() {
        // 8 grouping columns fit in UInt8 when there are no duplicate ordinals,
        // but adding one duplicate ordinal bit widens the type to UInt16.
        assert_eq!(Aggregate::grouping_id_type(8, 0), DataType::UInt8);
        assert_eq!(Aggregate::grouping_id_type(8, 1), DataType::UInt16);
    }

    #[test]
    fn test_filter_is_scalar() {
        // test empty placeholder
        let schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let source = Arc::new(LogicalTableSource::new(schema));
        let schema = Arc::new(
            DFSchema::try_from_qualified_schema(
                TableReference::bare("tab"),
                &source.schema(),
            )
            .unwrap(),
        );
        let scan = Arc::new(LogicalPlan::TableScan(TableScan {
            table_name: TableReference::bare("tab"),
            source: Arc::clone(&source) as Arc<dyn TableSource>,
            projection: None,
            projected_schema: Arc::clone(&schema),
            filters: vec![],
            fetch: None,
            skip: None,
            statistics_requests: Box::default(),
        }));
        let col = schema.field_names()[0].clone();

        let filter = Filter::try_new(
            Expr::Column(col.into()).eq(Expr::Literal(ScalarValue::Int32(Some(1)), None)),
            scan,
        )
        .unwrap();
        assert!(!filter.is_scalar());
        let unique_schema = Arc::new(
            schema
                .as_ref()
                .clone()
                .with_functional_dependencies(
                    FunctionalDependencies::new_from_constraints(
                        Some(&Constraints::new_unverified(vec![Constraint::Unique(
                            vec![0],
                        )])),
                        1,
                    ),
                )
                .unwrap(),
        );
        let scan = Arc::new(LogicalPlan::TableScan(TableScan {
            table_name: TableReference::bare("tab"),
            source,
            projection: None,
            projected_schema: Arc::clone(&unique_schema),
            filters: vec![],
            fetch: None,
            skip: None,
            statistics_requests: Box::default(),
        }));
        let col = schema.field_names()[0].clone();

        let filter =
            Filter::try_new(Expr::Column(col.into()).eq(lit(1i32)), scan).unwrap();
        assert!(filter.is_scalar());
    }

    #[test]
    fn test_transform_explain() {
        let schema = Schema::new(vec![
            Field::new("foo", DataType::Int32, false),
            Field::new("bar", DataType::Int32, false),
        ]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .explain(false, false)
            .unwrap()
            .build()
            .unwrap();

        let external_filter = col("foo").eq(lit(true));

        // after transformation, because plan is not the same anymore,
        // the parent plan is built again with call to LogicalPlan::with_new_inputs -> with_new_exprs
        let plan = plan
            .transform(|plan| match plan {
                LogicalPlan::TableScan(table) => {
                    let filter = Filter::try_new(
                        external_filter.clone(),
                        Arc::new(LogicalPlan::TableScan(table)),
                    )
                    .unwrap();
                    Ok(Transformed::yes(LogicalPlan::Filter(filter)))
                }
                x => Ok(Transformed::no(x)),
            })
            .data()
            .unwrap();

        let actual = format!("{}", plan.display_indent());
        assert_snapshot!(actual, @r"
        Explain
          Filter: foo = Boolean(true)
            TableScan: ?table?
        ")
    }

    #[test]
    fn test_plan_partial_ord() {
        let empty_relation = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });

        let describe_table = LogicalPlan::Show(Show {
            kind: ShowKind::Describe {
                schema: Arc::new(Schema::new(vec![Field::new(
                    "foo",
                    DataType::Int32,
                    false,
                )])),
            },
            output_schema: DFSchemaRef::new(DFSchema::empty()),
        });

        let describe_table_clone = LogicalPlan::Show(Show {
            kind: ShowKind::Describe {
                schema: Arc::new(Schema::new(vec![Field::new(
                    "foo",
                    DataType::Int32,
                    false,
                )])),
            },
            output_schema: DFSchemaRef::new(DFSchema::empty()),
        });

        assert_eq!(
            empty_relation.partial_cmp(&describe_table),
            Some(Ordering::Less)
        );
        assert_eq!(
            describe_table.partial_cmp(&empty_relation),
            Some(Ordering::Greater)
        );
        assert_eq!(describe_table.partial_cmp(&describe_table_clone), None);
    }

    #[test]
    fn test_limit_with_new_children() {
        let input = Arc::new(LogicalPlan::Values(Values {
            schema: Arc::new(DFSchema::empty()),
            values: vec![vec![]],
        }));
        let cases = [
            LogicalPlan::Limit(Limit {
                skip: None,
                fetch: None,
                input: Arc::clone(&input),
            }),
            LogicalPlan::Limit(Limit {
                skip: None,
                fetch: Some(Box::new(Expr::Literal(
                    ScalarValue::new_ten(&DataType::UInt32).unwrap(),
                    None,
                ))),
                input: Arc::clone(&input),
            }),
            LogicalPlan::Limit(Limit {
                skip: Some(Box::new(Expr::Literal(
                    ScalarValue::new_ten(&DataType::UInt32).unwrap(),
                    None,
                ))),
                fetch: None,
                input: Arc::clone(&input),
            }),
            LogicalPlan::Limit(Limit {
                skip: Some(Box::new(Expr::Literal(
                    ScalarValue::new_one(&DataType::UInt32).unwrap(),
                    None,
                ))),
                fetch: Some(Box::new(Expr::Literal(
                    ScalarValue::new_ten(&DataType::UInt32).unwrap(),
                    None,
                ))),
                input,
            }),
        ];

        for limit in cases {
            let new_limit = limit
                .with_new_exprs(
                    limit.expressions(),
                    limit.inputs().into_iter().cloned().collect(),
                )
                .unwrap();
            assert_eq!(limit, new_limit);
        }
    }

    #[test]
    fn test_with_subqueries_jump() {
        // The test plan contains a `Project` node above a `Filter` node, and the
        // `Project` node contains a subquery plan with a `Filter` root node, so returning
        // `TreeNodeRecursion::Jump` on `Project` should cause not visiting any of the
        // `Filter`s.
        let subquery_schema =
            Schema::new(vec![Field::new("sub_id", DataType::Int32, false)]);

        let subquery_plan =
            table_scan(TableReference::none(), &subquery_schema, Some(vec![0]))
                .unwrap()
                .filter(col("sub_id").eq(lit(0)))
                .unwrap()
                .build()
                .unwrap();

        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let plan = table_scan(TableReference::none(), &schema, Some(vec![0]))
            .unwrap()
            .filter(col("id").eq(lit(0)))
            .unwrap()
            .project(vec![col("id"), scalar_subquery(Arc::new(subquery_plan))])
            .unwrap()
            .build()
            .unwrap();

        let mut filter_found = false;
        plan.apply_with_subqueries(|plan| {
            match plan {
                LogicalPlan::Projection(..) => return Ok(TreeNodeRecursion::Jump),
                LogicalPlan::Filter(..) => filter_found = true,
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(!filter_found);

        struct ProjectJumpVisitor {
            filter_found: bool,
        }

        impl ProjectJumpVisitor {
            fn new() -> Self {
                Self {
                    filter_found: false,
                }
            }
        }

        impl<'n> TreeNodeVisitor<'n> for ProjectJumpVisitor {
            type Node = LogicalPlan;

            fn f_down(&mut self, node: &'n Self::Node) -> Result<TreeNodeRecursion> {
                match node {
                    LogicalPlan::Projection(..) => return Ok(TreeNodeRecursion::Jump),
                    LogicalPlan::Filter(..) => self.filter_found = true,
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            }
        }

        let mut visitor = ProjectJumpVisitor::new();
        plan.visit_with_subqueries(&mut visitor).unwrap();
        assert!(!visitor.filter_found);

        let mut filter_found = false;
        plan.clone()
            .transform_down_with_subqueries(|plan| {
                match plan {
                    LogicalPlan::Projection(..) => {
                        return Ok(Transformed::new(
                            plan,
                            false,
                            TreeNodeRecursion::Jump,
                        ));
                    }
                    LogicalPlan::Filter(..) => filter_found = true,
                    _ => {}
                }
                Ok(Transformed::no(plan))
            })
            .unwrap();
        assert!(!filter_found);

        let mut filter_found = false;
        plan.clone()
            .transform_down_up_with_subqueries(
                |plan| {
                    match plan {
                        LogicalPlan::Projection(..) => {
                            return Ok(Transformed::new(
                                plan,
                                false,
                                TreeNodeRecursion::Jump,
                            ));
                        }
                        LogicalPlan::Filter(..) => filter_found = true,
                        _ => {}
                    }
                    Ok(Transformed::no(plan))
                },
                |plan| Ok(Transformed::no(plan)),
            )
            .unwrap();
        assert!(!filter_found);

        struct ProjectJumpRewriter {
            filter_found: bool,
        }

        impl ProjectJumpRewriter {
            fn new() -> Self {
                Self {
                    filter_found: false,
                }
            }
        }

        impl TreeNodeRewriter for ProjectJumpRewriter {
            type Node = LogicalPlan;

            fn f_down(&mut self, node: Self::Node) -> Result<Transformed<Self::Node>> {
                match node {
                    LogicalPlan::Projection(..) => {
                        return Ok(Transformed::new(
                            node,
                            false,
                            TreeNodeRecursion::Jump,
                        ));
                    }
                    LogicalPlan::Filter(..) => self.filter_found = true,
                    _ => {}
                }
                Ok(Transformed::no(node))
            }
        }

        let mut rewriter = ProjectJumpRewriter::new();
        plan.rewrite_with_subqueries(&mut rewriter).unwrap();
        assert!(!rewriter.filter_found);
    }

    #[test]
    fn test_with_unresolved_placeholders() {
        let field_name = "id";
        let placeholder_value = "$1";
        let schema = Schema::new(vec![Field::new(field_name, DataType::Int32, false)]);

        let plan = table_scan(TableReference::none(), &schema, None)
            .unwrap()
            .filter(col(field_name).eq(placeholder(placeholder_value)))
            .unwrap()
            .build()
            .unwrap();

        // Check that the placeholder parameters have not received a DataType.
        let params = plan.get_parameter_fields().unwrap();
        assert_eq!(params.len(), 1);

        let parameter_type = params.clone().get(placeholder_value).unwrap().clone();
        assert_eq!(parameter_type, None);
    }

    #[test]
    fn test_join_with_new_exprs() -> Result<()> {
        fn create_test_join(
            on: Vec<(Expr, Expr)>,
            filter: Option<Expr>,
        ) -> Result<LogicalPlan> {
            let schema = Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ]);

            let left_schema = DFSchema::try_from_qualified_schema("t1", &schema)?;
            let right_schema = DFSchema::try_from_qualified_schema("t2", &schema)?;

            Ok(LogicalPlan::Join(Join {
                left: Arc::new(
                    table_scan(Some("t1"), left_schema.as_arrow(), None)?.build()?,
                ),
                right: Arc::new(
                    table_scan(Some("t2"), right_schema.as_arrow(), None)?.build()?,
                ),
                on,
                filter,
                join_type: JoinType::Inner,
                join_constraint: JoinConstraint::On,
                schema: Arc::new(left_schema.join(&right_schema)?),
                null_equality: NullEquality::NullEqualsNothing,
                null_aware: false,
                null_aware_value_keys: 0,
            }))
        }

        {
            let join = create_test_join(vec![(col("t1.a"), (col("t2.a")))], None)?;
            let LogicalPlan::Join(join) = join.with_new_exprs(
                join.expressions(),
                join.inputs().into_iter().cloned().collect(),
            )?
            else {
                unreachable!()
            };
            assert_eq!(join.on, vec![(col("t1.a"), (col("t2.a")))]);
            assert_eq!(join.filter, None);
        }

        {
            let join = create_test_join(vec![], Some(col("t1.a").gt(col("t2.a"))))?;
            let LogicalPlan::Join(join) = join.with_new_exprs(
                join.expressions(),
                join.inputs().into_iter().cloned().collect(),
            )?
            else {
                unreachable!()
            };
            assert_eq!(join.on, vec![]);
            assert_eq!(join.filter, Some(col("t1.a").gt(col("t2.a"))));
        }

        {
            let join = create_test_join(
                vec![(col("t1.a"), (col("t2.a")))],
                Some(col("t1.b").gt(col("t2.b"))),
            )?;
            let LogicalPlan::Join(join) = join.with_new_exprs(
                join.expressions(),
                join.inputs().into_iter().cloned().collect(),
            )?
            else {
                unreachable!()
            };
            assert_eq!(join.on, vec![(col("t1.a"), (col("t2.a")))]);
            assert_eq!(join.filter, Some(col("t1.b").gt(col("t2.b"))));
        }

        {
            let join = create_test_join(
                vec![(col("t1.a"), (col("t2.a"))), (col("t1.b"), (col("t2.b")))],
                None,
            )?;
            let LogicalPlan::Join(join) = join.with_new_exprs(
                vec![
                    binary_expr(col("t1.a"), Operator::Plus, lit(1)),
                    binary_expr(col("t2.a"), Operator::Plus, lit(2)),
                    col("t1.b"),
                    col("t2.b"),
                    lit(true),
                ],
                join.inputs().into_iter().cloned().collect(),
            )?
            else {
                unreachable!()
            };
            assert_eq!(
                join.on,
                vec![
                    (
                        binary_expr(col("t1.a"), Operator::Plus, lit(1)),
                        binary_expr(col("t2.a"), Operator::Plus, lit(2))
                    ),
                    (col("t1.b"), (col("t2.b")))
                ]
            );
            assert_eq!(join.filter, Some(lit(true)));
        }

        Ok(())
    }

    #[test]
    fn test_join_try_new() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);

        let left_scan = table_scan(Some("t1"), &schema, None)?.build()?;

        let right_scan = table_scan(Some("t2"), &schema, None)?.build()?;

        let join_types = vec![
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
            JoinType::LeftMark,
        ];

        for join_type in join_types {
            let join = Join::try_new(
                Arc::new(left_scan.clone()),
                Arc::new(right_scan.clone()),
                vec![(col("t1.a"), col("t2.a"))],
                Some(col("t1.b").gt(col("t2.b"))),
                join_type,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )?;

            match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => {
                    assert_eq!(join.schema.fields().len(), 2);

                    let fields = join.schema.fields();
                    assert_eq!(
                        fields[0].name(),
                        "a",
                        "First field should be 'a' from left table"
                    );
                    assert_eq!(
                        fields[1].name(),
                        "b",
                        "Second field should be 'b' from left table"
                    );
                }
                JoinType::RightSemi | JoinType::RightAnti => {
                    assert_eq!(join.schema.fields().len(), 2);

                    let fields = join.schema.fields();
                    assert_eq!(
                        fields[0].name(),
                        "a",
                        "First field should be 'a' from right table"
                    );
                    assert_eq!(
                        fields[1].name(),
                        "b",
                        "Second field should be 'b' from right table"
                    );
                }
                JoinType::LeftMark => {
                    assert_eq!(join.schema.fields().len(), 3);

                    let fields = join.schema.fields();
                    assert_eq!(
                        fields[0].name(),
                        "a",
                        "First field should be 'a' from left table"
                    );
                    assert_eq!(
                        fields[1].name(),
                        "b",
                        "Second field should be 'b' from left table"
                    );
                    assert_eq!(
                        fields[2].name(),
                        "mark",
                        "Third field should be the mark column"
                    );

                    assert!(!fields[0].is_nullable());
                    assert!(!fields[1].is_nullable());
                    // The mark column is always nullable: null-aware `LeftMark`
                    // joins use NULL to represent SQL UNKNOWN for `NOT IN`.
                    assert!(fields[2].is_nullable());
                }
                _ => {
                    assert_eq!(join.schema.fields().len(), 4);

                    let fields = join.schema.fields();
                    assert_eq!(
                        fields[0].name(),
                        "a",
                        "First field should be 'a' from left table"
                    );
                    assert_eq!(
                        fields[1].name(),
                        "b",
                        "Second field should be 'b' from left table"
                    );
                    assert_eq!(
                        fields[2].name(),
                        "a",
                        "Third field should be 'a' from right table"
                    );
                    assert_eq!(
                        fields[3].name(),
                        "b",
                        "Fourth field should be 'b' from right table"
                    );

                    if join_type == JoinType::Left {
                        // Left side fields (first two) shouldn't be nullable
                        assert!(!fields[0].is_nullable());
                        assert!(!fields[1].is_nullable());
                        // Right side fields (third and fourth) should be nullable
                        assert!(fields[2].is_nullable());
                        assert!(fields[3].is_nullable());
                    } else if join_type == JoinType::Right {
                        // Left side fields (first two) should be nullable
                        assert!(fields[0].is_nullable());
                        assert!(fields[1].is_nullable());
                        // Right side fields (third and fourth) shouldn't be nullable
                        assert!(!fields[2].is_nullable());
                        assert!(!fields[3].is_nullable());
                    } else if join_type == JoinType::Full {
                        assert!(fields[0].is_nullable());
                        assert!(fields[1].is_nullable());
                        assert!(fields[2].is_nullable());
                        assert!(fields[3].is_nullable());
                    }
                }
            }

            assert_eq!(join.on, vec![(col("t1.a"), col("t2.a"))]);
            assert_eq!(join.filter, Some(col("t1.b").gt(col("t2.b"))));
            assert_eq!(join.join_type, join_type);
            assert_eq!(join.join_constraint, JoinConstraint::On);
            assert_eq!(join.null_equality, NullEquality::NullEqualsNothing);
        }

        Ok(())
    }

    #[test]
    fn test_join_try_new_with_using_constraint_and_overlapping_columns() -> Result<()> {
        let left_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false), // Common column in both tables
            Field::new("name", DataType::Utf8, false), // Unique to left
            Field::new("value", DataType::Int32, false), // Common column, different meaning
        ]);

        let right_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false), // Common column in both tables
            Field::new("category", DataType::Utf8, false), // Unique to right
            Field::new("value", DataType::Float64, true), // Common column, different meaning
        ]);

        let left_plan = table_scan(Some("t1"), &left_schema, None)?.build()?;

        let right_plan = table_scan(Some("t2"), &right_schema, None)?.build()?;

        // Test 1: USING constraint with a common column
        {
            // In the logical plan, both copies of the `id` column are preserved
            // The USING constraint is handled later during physical execution, where the common column appears once
            let join = Join::try_new(
                Arc::new(left_plan.clone()),
                Arc::new(right_plan.clone()),
                vec![(col("t1.id"), col("t2.id"))],
                None,
                JoinType::Inner,
                JoinConstraint::Using,
                NullEquality::NullEqualsNothing,
                false,
            )?;

            let fields = join.schema.fields();

            assert_eq!(fields.len(), 6);

            assert_eq!(
                fields[0].name(),
                "id",
                "First field should be 'id' from left table"
            );
            assert_eq!(
                fields[1].name(),
                "name",
                "Second field should be 'name' from left table"
            );
            assert_eq!(
                fields[2].name(),
                "value",
                "Third field should be 'value' from left table"
            );
            assert_eq!(
                fields[3].name(),
                "id",
                "Fourth field should be 'id' from right table"
            );
            assert_eq!(
                fields[4].name(),
                "category",
                "Fifth field should be 'category' from right table"
            );
            assert_eq!(
                fields[5].name(),
                "value",
                "Sixth field should be 'value' from right table"
            );

            assert_eq!(join.join_constraint, JoinConstraint::Using);
        }

        // Test 2: Complex join condition with expressions
        {
            // Complex condition: join on id equality AND where left.value < right.value
            let join = Join::try_new(
                Arc::new(left_plan.clone()),
                Arc::new(right_plan.clone()),
                vec![(col("t1.id"), col("t2.id"))], // Equijoin condition
                Some(col("t1.value").lt(col("t2.value"))), // Non-equi filter condition
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )?;

            let fields = join.schema.fields();
            assert_eq!(fields.len(), 6);

            assert_eq!(
                fields[0].name(),
                "id",
                "First field should be 'id' from left table"
            );
            assert_eq!(
                fields[1].name(),
                "name",
                "Second field should be 'name' from left table"
            );
            assert_eq!(
                fields[2].name(),
                "value",
                "Third field should be 'value' from left table"
            );
            assert_eq!(
                fields[3].name(),
                "id",
                "Fourth field should be 'id' from right table"
            );
            assert_eq!(
                fields[4].name(),
                "category",
                "Fifth field should be 'category' from right table"
            );
            assert_eq!(
                fields[5].name(),
                "value",
                "Sixth field should be 'value' from right table"
            );

            assert_eq!(join.filter, Some(col("t1.value").lt(col("t2.value"))));
        }

        // Test 3: Join with null equality behavior set to true
        {
            let join = Join::try_new(
                Arc::new(left_plan.clone()),
                Arc::new(right_plan.clone()),
                vec![(col("t1.id"), col("t2.id"))],
                None,
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNull,
                false,
            )?;

            assert_eq!(join.null_equality, NullEquality::NullEqualsNull);
        }

        Ok(())
    }

    #[test]
    fn test_asof_using_preserves_qualified_keys() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("ts", DataType::Int64, false),
        ]);
        let left = Arc::new(table_scan(Some("t1"), &schema, None)?.build()?);
        let right = Arc::new(table_scan(Some("t2"), &schema, None)?.build()?);
        let join = AsOfJoin::try_new(
            left,
            right,
            vec![(col("t1.id"), col("t2.id"))],
            AsOfMatch::new(col("t1.ts"), Operator::GtEq, col("t2.ts")),
            JoinConstraint::Using,
        )?;

        assert_eq!(join.schema.fields().len(), 4);
        assert_eq!(
            join.schema
                .index_of_column(&Column::from_qualified_name("t2.id"))?,
            2
        );
        assert!(join.schema.field(2).is_nullable());
        Ok(())
    }

    #[test]
    fn test_join_try_new_schema_validation() -> Result<()> {
        let left_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
        ]);

        let right_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("category", DataType::Utf8, true),
            Field::new("code", DataType::Int16, false),
        ]);

        let left_plan = table_scan(Some("t1"), &left_schema, None)?.build()?;

        let right_plan = table_scan(Some("t2"), &right_schema, None)?.build()?;

        let join_types = vec![
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
        ];

        for join_type in join_types {
            let join = Join::try_new(
                Arc::new(left_plan.clone()),
                Arc::new(right_plan.clone()),
                vec![(col("t1.id"), col("t2.id"))],
                Some(col("t1.value").gt(lit(5.0))),
                join_type,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )?;

            let fields = join.schema.fields();
            assert_eq!(fields.len(), 6, "Expected 6 fields for {join_type} join");

            for (i, field) in fields.iter().enumerate() {
                let expected_nullable = match (i, &join_type) {
                    // Left table fields (indices 0, 1, 2)
                    (0, JoinType::Right | JoinType::Full) => true, // id becomes nullable in RIGHT/FULL
                    (1, JoinType::Right | JoinType::Full) => true, // name becomes nullable in RIGHT/FULL
                    (2, _) => true, // value is already nullable

                    // Right table fields (indices 3, 4, 5)
                    (3, JoinType::Left | JoinType::Full) => true, // id becomes nullable in LEFT/FULL
                    (4, _) => true, // category is already nullable
                    (5, JoinType::Left | JoinType::Full) => true, // code becomes nullable in LEFT/FULL

                    _ => false,
                };

                assert_eq!(
                    field.is_nullable(),
                    expected_nullable,
                    "Field {} ({}) nullability incorrect for {:?} join",
                    i,
                    field.name(),
                    join_type
                );
            }
        }

        let using_join = Join::try_new(
            Arc::new(left_plan.clone()),
            Arc::new(right_plan.clone()),
            vec![(col("t1.id"), col("t2.id"))],
            None,
            JoinType::Inner,
            JoinConstraint::Using,
            NullEquality::NullEqualsNothing,
            false,
        )?;

        assert_eq!(
            using_join.schema.fields().len(),
            6,
            "USING join should have all fields"
        );
        assert_eq!(using_join.join_constraint, JoinConstraint::Using);

        Ok(())
    }

    #[test]
    fn test_unnest_with_new_exprs_accepts_expressions() -> Result<()> {
        use crate::LogicalPlanBuilder;
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Schema::new(vec![
            Field::new("list_col", DataType::new_list(DataType::Int32, true), true),
            Field::new("other_col", DataType::Int32, true),
        ]);
        let plan = table_scan(Some("t"), &schema, None)?.build()?;
        let unnest_plan = LogicalPlanBuilder::from(plan)
            .unnest_column("list_col")?
            .build()?;

        let exprs = unnest_plan.expressions();
        assert!(!exprs.is_empty(), "Unnest should expose exec_columns");
        assert_eq!(exprs.len(), 1);
        assert!(matches!(&exprs[0], Expr::Column(c) if c.name == "list_col"));

        let inputs: Vec<LogicalPlan> =
            unnest_plan.inputs().into_iter().cloned().collect();
        let rebuilt = unnest_plan.with_new_exprs(exprs, inputs)?;
        assert_eq!(rebuilt.schema(), unnest_plan.schema());

        Ok(())
    }

    #[test]
    fn test_unnest_with_new_exprs_empty_preserves_columns() -> Result<()> {
        use crate::LogicalPlanBuilder;
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Schema::new(vec![
            Field::new("list_col", DataType::new_list(DataType::Int32, true), true),
            Field::new("other_col", DataType::Int32, true),
        ]);
        let plan = table_scan(Some("t"), &schema, None)?.build()?;
        let unnest_plan = LogicalPlanBuilder::from(plan)
            .unnest_column("list_col")?
            .build()?;

        let inputs: Vec<LogicalPlan> =
            unnest_plan.inputs().into_iter().cloned().collect();
        let rebuilt = unnest_plan.with_new_exprs(vec![], inputs)?;
        assert_eq!(rebuilt.schema(), unnest_plan.schema());

        Ok(())
    }

    #[test]
    fn union_infers_types_without_rewriting_inputs() -> Result<()> {
        let input = |data_type, nullable, source: &str| {
            table_scan(
                Some(source),
                &Schema::new(vec![
                    Field::new("x", data_type, nullable)
                        .with_metadata(Metadata::new().with("source", source)),
                ]),
                None,
            )?
            .build()
            .map(Arc::new)
        };
        let left = input(DataType::Int16, false, "left")?;
        let right = input(DataType::Int64, true, "right")?;
        let inputs = vec![Arc::clone(&left), Arc::clone(&right)];
        let union = Union::try_new_with_loose_types(inputs.clone())?;
        assert_eq!(union.inputs, inputs);
        assert_eq!(union.schema.field(0).name(), "x");
        assert_eq!(union.schema.field(0).data_type(), &DataType::Int64);
        assert!(union.schema.field(0).is_nullable());
        assert_eq!(
            union
                .schema
                .field(0)
                .metadata()
                .get("source")
                .map(String::as_str),
            Some("right")
        );
        assert!(Union::try_new(inputs.clone()).is_err());
        assert!(Union::try_new_with_loose_types(vec![Arc::clone(&left)]).is_err());

        // Keep the original type when a later input prevents builtin inference.
        // A custom analyzer can still resolve the raw inputs without earlier casts.
        let incompatible = input(DataType::Boolean, false, "third")?;
        let inputs = vec![left, right, incompatible];
        for union in [
            Union::try_new_with_loose_types(inputs.clone())?,
            Union::try_new_by_name(inputs)?,
        ] {
            assert_eq!(union.schema.field(0).data_type(), &DataType::Int16);
        }
        Ok(())
    }

    fn employee_scan() -> Result<TableScan> {
        let LogicalPlan::TableScan(scan) =
            table_scan(Some("employee_csv"), &employee_schema(), None)?.build()?
        else {
            unreachable!()
        };
        Ok(scan)
    }

    #[test]
    fn table_scan_skip() -> Result<()> {
        for (skip, expected) in [(None, None), (Some(0), None), (Some(3), Some(3))] {
            let scan = TableScan {
                skip,
                ..employee_scan()?
            };
            assert_eq!(LogicalPlan::TableScan(scan).skip()?, expected);
        }
        Ok(())
    }

    #[test]
    fn table_scan_skip_in_eq_ord_and_hash() -> Result<()> {
        fn hash_of(scan: &TableScan) -> u64 {
            let mut hasher = DefaultHasher::new();
            scan.hash(&mut hasher);
            hasher.finish()
        }
        let no_skip = employee_scan()?;
        let skip = TableScan {
            skip: Some(3),
            ..employee_scan()?
        };

        assert_ne!(no_skip, skip);
        assert_eq!(no_skip.partial_cmp(&skip), Some(Ordering::Less));
        assert_ne!(hash_of(&no_skip), hash_of(&skip));
        assert_eq!(skip, skip.clone());
        assert_eq!(hash_of(&skip), hash_of(&skip.clone()));
        Ok(())
    }

    #[test]
    fn table_scan_try_with_filters() -> Result<()> {
        let filters = vec![col("id").gt(lit(1))];

        let scan = employee_scan()?.try_with_filters(filters.clone()).unwrap();
        assert_eq!(scan.filters, filters);

        // A zero skip removes no rows, so the filters can move in.
        let scan = TableScan {
            skip: Some(0),
            ..employee_scan()?
        };
        let scan = scan.try_with_filters(filters.clone()).unwrap();
        assert_eq!(scan.filters, filters);

        for (skip, fetch) in [(Some(3), None), (None, Some(5)), (None, Some(0))] {
            let scan = TableScan {
                fetch,
                skip,
                ..employee_scan()?
            };
            let scan = scan.try_with_filters(filters.clone()).unwrap_err();
            assert!(scan.filters.is_empty());
            assert_eq!((scan.skip, scan.fetch), (skip, fetch));
        }
        Ok(())
    }
}
