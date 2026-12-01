// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod dependency; // Submodule containing DependencyMap and Dependencies
mod joins; // Submodule containing join_equivalence_properties
mod union; // Submodule containing calculate_union
mod walk; // Submodule containing SortKeyWalk

pub use joins::*;
pub use union::*;

use std::fmt::{self, Display};
use std::mem;
use std::sync::Arc;

use self::dependency::{
    Dependencies, DependencyMap, construct_prefix_orderings,
    generate_dependency_orderings, referred_dependencies,
};
use self::walk::SortKeyWalk;
use crate::equivalence::ordering::ExplicitNullsOrdering;
use crate::equivalence::{
    AcrossPartitions, EquivalenceGroup, GroupingEquivalenceClass,
    OrderingEquivalenceClass, ProjectionMapping,
};
use crate::expressions::{Column, Literal, with_new_schema};
use crate::{
    ConstExpr, LexOrdering, LexRequirement, PhysicalExpr, PhysicalSortExpr,
    PhysicalSortRequirement,
};

use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::stats::Precision;
use datafusion_common::{
    ColumnStatistics, Constraint, Constraints, HashMap, HashSet, Result, plan_err,
};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;

use hashbrown::DefaultHashBuilder;
use indexmap::{IndexMap, IndexSet};
use itertools::{Either, Itertools};

type ColumnRanges = IndexMap<usize, Interval, DefaultHashBuilder>;

/// `EquivalenceProperties` stores information about how values are distributed
/// across the output of a plan node that can be used to optimize the plan.
///
/// Currently, it tracks:
/// - Sort expressions (orderings),
/// - When all rows of equal values are contiguous for certain tuples (groupings),
/// - Equivalent expressions; i.e. expressions known to have the same value.
/// - Constants expressions; i.e. expressions known to contain a single constant
///   value.
///
/// Please see the [Using Ordering for Better Plans] blog for more details.
///
/// [Using Ordering for Better Plans]: https://datafusion.apache.org/blog/2025/03/11/ordering-analysis/
///
/// This document explains the concepts and how the pieces fit together.
///
/// # Overview
///
/// | Concept                | Example                                   | Stored in                                                           |
/// |------------------------|-------------------------------------------|---------------------------------------------------------------------|
/// | Equivalent expressions | `a` and `b` after the filter `a = b`      | An [`EquivalenceGroup`] of [`EquivalenceClass`]es                   |
/// | Constants              | `a` after the filter `a = 5`              | The `constant` of an [`EquivalenceClass`], added as a [`ConstExpr`] |
/// | Orderings              | `[a ASC, b DESC]` after a sort            | An [`OrderingEquivalenceClass`]                                     |
/// | Groupings              | `[a, b]` declared by a custom data source | A [`GroupingEquivalenceClass`]                                      |
/// | Constraints            | A primary key or unique constraint        | [`Constraints`]                                                     |
///
/// [`EquivalenceClass`]: crate::equivalence::EquivalenceClass
/// [Required orderings]: #required-orderings
/// [`ExecutionPlan::required_input_ordering`]: https://docs.rs/datafusion-physical-plan/latest/datafusion_physical_plan/trait.ExecutionPlan.html#method.required_input_ordering
/// [Checking whether a requirement is satisfied]: #checking-whether-a-requirement-is-satisfied
///
/// # Equivalent sort expressions
///
/// Consider table below:
///
/// ```text
/// ┌-------┐
/// | a | b |
/// |---|---|
/// | 1 | 9 |
/// | 2 | 8 |
/// | 3 | 7 |
/// | 5 | 5 |
/// └---┴---┘
/// ```
///
/// In this case, both `a ASC` and `b DESC` can describe the table ordering.
/// `EquivalenceProperties` tracks these different valid sort expressions and
/// treats `a ASC` and `b DESC` on an equal footing. For example, if the query
/// specifies the output sorted by EITHER `a ASC` or `b DESC`, the sort can be
/// avoided.
///
/// # Equivalent expressions
///
/// Similarly, consider the table below:
///
/// ```text
/// ┌-------┐
/// | a | b |
/// |---|---|
/// | 1 | 1 |
/// | 2 | 2 |
/// | 3 | 3 |
/// | 5 | 5 |
/// └---┴---┘
/// ```
///
/// In this case, columns `a` and `b` always have the same value. DataFusion
/// uses this information to optimize various operations. For example, if the
/// partition requirement is `Hash(a)` and output partitioning is `Hash(b)`,
/// then DataFusion avoids repartitioning the data as the existing partitioning
/// satisfies the requirement.
///
/// # Constants
///
/// A constant is an expression with a single value in the output of a plan
/// node. A constant is *uniform* if it has the same value in every output
/// partition, and *heterogeneous* if it has one value within each output
/// partition but may differ between output partitions (see
/// [`AcrossPartitions`]).
///
/// ## Example: Uniform Constant from a Filter
///
/// Consider an input sorted by `b ASC` and the filter `a = 5`, which produces
/// the following table:
///
/// ```text
/// ┌───┬───┐
/// │ a │ b │
/// ├───┼───┤
/// │ 5 │ 1 │
/// │ 5 │ 2 │
/// │ 5 │ 4 │
/// └───┴───┘
/// ```
///
/// The filter adds `a` as a uniform [`ConstExpr`]. If the query requests
/// sorting on `[a ASC, b ASC]` DataFusion knows it can skip sorting.
///
/// ## Example: Heterogeneous Constant from `UNION ALL`
///
/// Consider `SELECT 1 AS c, x FROM t1 UNION ALL SELECT 2 AS c, x FROM t2`,
/// where each input is sorted by `x ASC` and has one output partition. The
/// union has two output partitions, one from each input:
///
/// ```text
/// Partition 0   Partition 1
/// ┌───┬───┐     ┌───┬───┐
/// │ c │ x │     │ c │ x │
/// ├───┼───┤     ├───┼───┤
/// │ 1 │ 1 │     │ 2 │ 2 │
/// │ 1 │ 3 │     │ 2 │ 5 │
/// └───┴───┘     └───┴───┘
/// ```
///
/// Observations:
/// - Within each output partition `c` has one value, but the values differ
///   between output partitions, so `c` is an
///   [`AcrossPartitions::Heterogeneous`] constant.
/// - Each output partition is sorted by `[x ASC]`, and therefore also by
///   `[c ASC, x ASC]`.
/// - However, when the output partitions are merged by `[x ASC]` alone, the
///   result is NOT sorted by `c`, unlike with an [`AcrossPartitions::Uniform`]
///   constant, which would have the same value in every output partition and
///   thus be sorted by `[c ASC, x ASC]` as well.
///
/// Given those observations, `c` must stay in the ordering `[c ASC, x ASC]`
/// rather than being removed as a uniform constant would be.
///
/// # Window functions
///
/// NOTE: it is important to distinguish between *window partition*, the rows
/// with equal `PARTITION BY` keys, and *output partition*, how the data is
/// divided up across execution units during execution.
///
/// ## Example: Window Functions with `PARTITION BY`
///
/// Consider an input sorted by `k ASC` and the window expression
/// `SUM(x) OVER (PARTITION BY k) AS w`, which produces the following rows:
///
/// ```text
/// ┌───┬───┬────┐
/// │ k │ x │ w  │
/// ├───┼───┼────┤
/// │ 1 │ 3 │  5 │
/// │ 1 │ 2 │  5 │
/// │ 2 │ 4 │ 10 │
/// │ 2 │ 6 │ 10 │
/// │ 3 │ 1 │  1 │
/// └───┴───┴────┘
/// ```
///
/// Observations:
/// - `w` is not a constant because it differs between window partitions.
/// - The output is sorted by `k` (the window partition key), because
///   DataFusion's window implementation keeps the input order.
/// - Within each run of equal `k`, `w` has one value.
///
/// Given those observations, the output is sorted by `[k, w]` in *every*
/// direction of `w`: ascending or descending, nulls first or last:
///
/// - `[k ASC, w ASC NULLS FIRST]`
/// - `[k ASC, w ASC NULLS LAST]`
/// - `[k ASC, w DESC NULLS FIRST]`
/// - `[k ASC, w DESC NULLS LAST]`
///
/// ## Example: Window Functions without `PARTITION BY`
///
/// Consider the same input and the window expression `SUM(x) OVER () AS w`,
/// which produces the following rows:
///
/// ```text
/// ┌───┬───┬────┐
/// │ k │ x │ w  │
/// ├───┼───┼────┤
/// │ 1 │ 3 │ 16 │
/// │ 1 │ 2 │ 16 │
/// │ 2 │ 4 │ 16 │
/// │ 2 │ 6 │ 16 │
/// │ 3 │ 1 │ 16 │
/// └───┴───┴────┘
/// ```
///
/// Observations:
/// - The frame of every row is the whole table, so `w` has one value.
/// - The output is still sorted by `k`, as the input was.
///
/// Given those observations, `w` is added as a constant (a [`ConstExpr`])
/// rather than as orderings.
///
/// ## Example: Set-Monotonic Window Functions
///
/// Consider an input sorted by `[ts ASC]` and the window function
/// `MAX(x) OVER (ORDER BY ts) AS m`, which produces the following rows:
///
/// ```text
/// ┌────┬───┬───┐
/// │ ts │ x │ m │
/// ├────┼───┼───┤
/// │  1 │ 3 │ 3 │
/// │  2 │ 1 │ 3 │
/// │  3 │ 5 │ 5 │
/// │  4 │ 2 │ 5 │
/// └────┴───┴───┘
/// ```
///
/// Observations:
/// - When written with explicit defaults, this query is equivalent to
///   `SELECT ts, x, MAX(x) OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS m`,
///   so each row's frame contains every earlier row's frame.
/// - `MAX` is set-monotonically increasing: adding rows to its input can only
///   raise its value or leave it unchanged (see [`SetMonotonicity`]).
///
/// Given those observations, `m` never decreases as `ts` increases, so the
/// output sorting is described by both `[ts ASC]` and `[m ASC]`.
///
/// If the query had a `PARTITION BY k`, with the input sorted by `k` first,
/// the added ordering would be `[k, m ASC]`.
///
/// A decreasing aggregate such as `MIN` results in `DESC`.
///
/// A frame that shrinks as rows advance, such as `CURRENT ROW` to
/// `UNBOUNDED FOLLOWING`, reverses the direction: `MAX` then results in
/// `DESC`.
///
/// [`SetMonotonicity`]: datafusion_expr::SetMonotonicity
///
/// # Required orderings
///
/// Some operators only work on sorted input. A sort merge join needs
/// inputs sorted on the join keys, and a streaming window needs its input
/// sorted by its `PARTITION BY` and then its `ORDER BY` expressions.
///
/// Each operator describes its requirements via
/// [`ExecutionPlan::required_input_ordering`].
///
/// **Orderings** describe how the data is actually distributed.
/// **Requirements** describe what an operator *needs*. The physical optimizer
/// (`EnforceSorting`) compares orderings to requirements with
/// [`Self::ordering_satisfy_requirement`] and inserts or removes Sort
/// operations so that they match (see [Checking whether a requirement is
/// satisfied]).
///
/// # Normal form
///
/// Orderings and requirements (see [Required orderings]) are compared in
/// *normal form*: every expression is replaced by the first member of its
/// equivalence class, uniform constants and expressions that repeat an earlier
/// one are removed.
///
/// For example, if `a` and `b` are equal and `d` is a uniform constant, the
/// requirement `[b ASC, d DESC, c ASC, a ASC]` normalizes to `[a ASC, c ASC]`.
///
/// # Checking whether a requirement is satisfied
///
/// The requirement `[a, b]` holds if the rows are sorted by `a`, and the rows
/// that tie on `a` are sorted by `b`.
///
/// [`Self::ordering_satisfy_requirement`] checks whether a requirement is
/// satisfied by an ordering, and is quite complex.
///
/// # Discovering orderings
///
/// `EquivalenceProperties` discovers and accounts for additional orderings that
/// may not be obvious from various additional information such as constants and
/// equality.
///
/// ## Example: Ordering Implied by a `CAST`
///
/// Consider a table `t` sorted by `[c ASC, a ASC, b ASC]` and a query `SELECT
/// a, b, c FROM t WHERE c = CAST(a AS BIGINT) ORDER BY a, b` that produces the
/// following rows:
///
/// ```text
/// ┌───┬───┬───┐
/// │ a │ b │ c │
/// ├───┼───┼───┤
/// │ 1 │ 2 │ 1 │
/// │ 1 │ 5 │ 1 │
/// │ 2 │ 1 │ 2 │
/// │ 3 │ 4 │ 3 │
/// └───┴───┴───┘
/// ```
///
/// Observations:
/// - The filter keeps the input order, so the rows are still sorted by
///   `[c ASC, a ASC, b ASC]`.
/// - Casting an `INT` to a `BIGINT` preserves order and never maps two
///   different values to the same one, so rows with different `a` are in the
///   order of `c`, which is the order of `a`.
/// - Rows with equal `c` are sorted by `[a, b]`.
///
/// Given those observations, the rows are also sorted by `[a ASC, b ASC]`,
/// even though `a` is not the leading sort key. `EquivalenceProperties`
/// derives this ordering when the equality is added, so the `ORDER BY a, b`
/// needs no sort.
///
/// This holds in general for a function `f` whose output follows the
/// lexicographical order of its arguments, which `f` declares by setting
/// [`ExprProperties::preserves_lex_ordering`].
///
/// [`Self::add_equal_conditions`] and [`Self::add_constants`] look for such
/// orderings whenever they learn something new.
///
/// # Code Example
/// ```
/// # use std::sync::Arc;
/// # use arrow::datatypes::{Schema, Field, DataType, SchemaRef};
/// # use datafusion_physical_expr::{ConstExpr, EquivalenceProperties};
/// # use datafusion_physical_expr::expressions::col;
/// use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
/// # let schema: SchemaRef = Arc::new(Schema::new(vec![
/// #   Field::new("a", DataType::Int32, false),
/// #   Field::new("b", DataType::Int32, false),
/// #   Field::new("c", DataType::Int32, false),
/// # ]));
/// # let col_a = col("a", &schema).unwrap();
/// # let col_b = col("b", &schema).unwrap();
/// # let col_c = col("c", &schema).unwrap();
/// let mut eq_properties = EquivalenceProperties::new(schema);
/// // Single constant value of b
/// eq_properties.add_constants(vec![ConstExpr::from(col_b)]);
/// // ORDER BY a ASC, c DESC
/// eq_properties.add_ordering([
///     PhysicalSortExpr::new_default(col_a).asc(),
///     PhysicalSortExpr::new_default(col_c).desc(),
/// ]);
///
/// assert_eq!(
///     eq_properties.to_string(),
///     "order: [a@0 ASC NULLS FIRST, c@2 DESC NULLS FIRST]; constant: b@1 (one value per partition)"
/// );
/// ```
#[derive(Clone, Debug)]
pub struct EquivalenceProperties {
    /// Distinct equivalence classes (i.e. expressions with the same value).
    eq_group: EquivalenceGroup,
    /// Equivalent sort expressions (i.e. those define the same ordering).
    oeq_class: OrderingEquivalenceClass,
    /// Complete expression tuples whose values occupy one contiguous run
    /// in each output partition.
    geq_class: GroupingEquivalenceClass,
    /// Cache storing equivalent sort expressions in normal form (i.e. without
    /// constants/duplicates and in standard form) and a map associating leading
    /// terms with full sort expressions.
    oeq_cache: OrderingEquivalenceCache,
    /// Grouping expressions in normal form (i.e. without constants,
    /// duplicates, or non-canonical equivalent expressions).
    geq_cache: GroupingEquivalenceClass,
    /// Table constraints that factor in equivalence calculations. Unlike
    /// constants, constraints have no per-partition form: each one must hold
    /// across all output partitions, since operators that merge partitions
    /// keep them.
    constraints: Constraints,
    /// Schema associated with this object.
    schema: SchemaRef,
    /// Trusted bounds for non-null integer values, independent of estimate precision.
    column_ranges: Option<Arc<ColumnRanges>>,
}

/// This object serves as a cache for storing equivalent sort expressions
/// in normal form, and a map associating leading sort expressions with
/// full lexicographical orderings. With this information, DataFusion can
/// efficiently determine whether a given ordering is satisfied by the
/// existing orderings, and discover new orderings based on the existing
/// equivalence properties.
#[derive(Clone, Debug, Default)]
struct OrderingEquivalenceCache {
    /// Equivalent sort expressions in normal form.
    normal_cls: OrderingEquivalenceClass,
    /// Map associating leading sort expressions with full lexicographical
    /// orderings. Values are indices into `normal_cls`.
    leading_map: HashMap<Arc<dyn PhysicalExpr>, Vec<usize>>,
}

impl OrderingEquivalenceCache {
    /// Creates a new `OrderingEquivalenceCache` object with the given
    /// equivalent orderings, which should be in normal form.
    pub fn new(
        orderings: impl IntoIterator<Item = impl IntoIterator<Item = PhysicalSortExpr>>,
    ) -> Self {
        let normal_cls = OrderingEquivalenceClass::new(orderings);
        let mut cache = Self {
            leading_map: HashMap::with_capacity(normal_cls.len()),
            normal_cls,
        };
        cache.update_map();
        cache
    }

    /// Updates/reconstructs the leading expression map according to the normal
    /// ordering equivalence class within.
    pub fn update_map(&mut self) {
        self.leading_map.clear();
        for (idx, ordering) in self.normal_cls.iter().enumerate() {
            let expr = Arc::clone(&ordering.first().expr);
            self.leading_map.entry(expr).or_default().push(idx);
        }
    }

    /// Clears the cache, removing all orderings and leading expressions.
    pub fn clear(&mut self) {
        self.normal_cls.clear();
        self.leading_map.clear();
    }
}

/// Counts how often [`EquivalenceProperties::project_reusing`] reused a cached
/// equivalence group instead of reprojecting it.
///
/// Thread local rather than a global counter: the test binary runs tests in
/// parallel, and a shared count would let one test observe another's hits.
#[cfg(test)]
mod eq_group_reuse_probe {
    use std::cell::Cell;

    thread_local! {
        static HITS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn record_hit() {
        HITS.with(|h| h.set(h.get() + 1));
    }

    /// Runs `f` and reports how many reuses happened while it did.
    pub(super) fn count<T>(f: impl FnOnce() -> T) -> (T, usize) {
        let before = HITS.with(Cell::get);
        let value = f();
        (value, HITS.with(Cell::get) - before)
    }
}

impl EquivalenceProperties {
    /// Helper used by the ordering equivalence rule when considering whether
    /// an expression can replace an existing sort key without invalidating
    /// the ordering.
    ///
    /// The substitution is only allowed when, treating the sort key as the
    /// only ordered input, the expression reports the same ordering *and*
    /// that it is a one-to-one, order-preserving function of it (see
    /// [`ExprProperties::strictly_order_preserving`]). For example, a
    /// widening `CAST` of the sort key qualifies, while a narrowing one does
    /// not, as it could collapse distinct values and violate the existing
    /// sort order.
    fn substitute_order_preserving_ordering(
        r_expr: Arc<dyn PhysicalExpr>,
        sort_expr: &PhysicalSortExpr,
        schema: &SchemaRef,
        column_ranges: &ColumnRangeCache,
    ) -> Option<PhysicalSortExpr> {
        if r_expr.eq(&sort_expr.expr) {
            // No point in substituting an expression with itself.
            return None;
        }
        let dependencies = Dependencies::new(std::iter::once(sort_expr.clone()));
        let properties =
            get_expr_properties(&r_expr, &dependencies, schema, column_ranges).ok()?;
        (properties.strictly_order_preserving
            && properties.sort_properties == SortProperties::Ordered(sort_expr.options))
        .then(|| PhysicalSortExpr::new(r_expr, sort_expr.options))
    }

    /// Creates an empty `EquivalenceProperties` object.
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            eq_group: EquivalenceGroup::default(),
            oeq_class: OrderingEquivalenceClass::default(),
            geq_class: GroupingEquivalenceClass::default(),
            oeq_cache: OrderingEquivalenceCache::default(),
            geq_cache: GroupingEquivalenceClass::default(),
            constraints: Constraints::default(),
            schema,
            column_ranges: None,
        }
    }

    /// Adds constraints to the properties.
    pub fn set_constraints(&mut self, constraints: Constraints) {
        self.constraints = constraints;
    }

    /// Adds constraints to the properties.
    pub fn with_constraints(mut self, constraints: Constraints) -> Self {
        self.set_constraints(constraints);
        self
    }

    /// Creates a new `EquivalenceProperties` object with the given orderings.
    pub fn new_with_orderings(
        schema: SchemaRef,
        orderings: impl IntoIterator<Item = impl IntoIterator<Item = PhysicalSortExpr>>,
    ) -> Self {
        let eq_group = EquivalenceGroup::default();
        let oeq_class = OrderingEquivalenceClass::new(orderings);
        // Here, we can avoid performing a full normalization, and get by with
        // only removing constants because the equivalence group is empty.
        let normal_orderings = oeq_class.iter().cloned().map(|o| {
            o.into_iter()
                .filter(|sort_expr| eq_group.is_expr_constant(&sort_expr.expr).is_none())
        });
        Self {
            oeq_cache: OrderingEquivalenceCache::new(normal_orderings),
            oeq_class,
            geq_class: GroupingEquivalenceClass::default(),
            geq_cache: GroupingEquivalenceClass::default(),
            eq_group,
            constraints: Constraints::default(),
            schema,
            column_ranges: None,
        }
    }

    /// Sets exact integer extrema for this output's schema and all partitions.
    /// These are bounds on non-null values, not evidence of ordering or constants.
    pub fn with_column_statistics(
        mut self,
        column_statistics: &[ColumnStatistics],
    ) -> Self {
        let ranges = column_statistics
            .iter()
            .zip(self.schema.fields())
            .enumerate()
            .filter_map(|(index, (statistics, field))| {
                integer_range(field.data_type(), statistics).map(|range| (index, range))
            })
            .collect::<ColumnRanges>();
        self.column_ranges = (!ranges.is_empty()).then(|| Arc::new(ranges));
        self
    }

    /// Returns the associated schema.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Returns a reference to the ordering equivalence class within.
    pub fn oeq_class(&self) -> &OrderingEquivalenceClass {
        &self.oeq_class
    }

    /// Returns a reference to the grouping equivalence class within.
    pub fn geq_class(&self) -> &GroupingEquivalenceClass {
        &self.geq_class
    }

    /// Returns a reference to the equivalence group within.
    pub fn eq_group(&self) -> &EquivalenceGroup {
        &self.eq_group
    }

    /// Returns a reference to the constraints within.
    pub fn constraints(&self) -> &Constraints {
        &self.constraints
    }

    /// Returns all the known constants expressions.
    pub fn constants(&self) -> Vec<ConstExpr> {
        self.eq_group
            .iter()
            .flat_map(|c| {
                c.iter().filter_map(|expr| {
                    c.constant
                        .as_ref()
                        .map(|across| ConstExpr::new(Arc::clone(expr), across.clone()))
                })
            })
            .collect()
    }

    /// Returns the output ordering of the properties.
    pub fn output_ordering(&self) -> Option<LexOrdering> {
        let concat = self.oeq_class.iter().flat_map(|o| o.iter().cloned());
        self.normalize_sort_exprs(concat)
    }

    /// Extends this `EquivalenceProperties` with the `other` object.
    pub fn extend(mut self, other: Self) -> Result<Self> {
        self.constraints.extend(other.constraints);
        self.add_equivalence_group(other.eq_group)?;
        self.add_orderings(other.oeq_class);
        if let Some(ranges) = other.column_ranges {
            match &mut self.column_ranges {
                Some(current) => Arc::make_mut(current)
                    .extend(ranges.iter().map(|(index, range)| (*index, range.clone()))),
                None => self.column_ranges = Some(ranges),
            }
        }
        self.add_groupings(other.geq_class);
        Ok(self)
    }

    /// Clears ordering and explicit grouping information.
    ///
    /// Call this method when existing orderings are invalidated. Grouping
    /// assertions are also cleared because the operation may split groups.
    pub fn clear_orderings(&mut self) {
        self.oeq_class.clear();
        self.oeq_cache.clear();
        // Row reordering can also split groups, invalidating their contiguity.
        self.clear_groupings();
    }

    /// Clears explicit grouping information without changing orderings.
    pub fn clear_groupings(&mut self) {
        self.geq_class.clear();
        self.geq_cache.clear();
    }

    /// Removes constant expressions that may change across output partitions.
    /// This method should be used when merging data from different output
    /// partitions.
    pub fn clear_per_partition_constants(&mut self) {
        if self.eq_group.clear_per_partition_constants() {
            // Renormalize orderings if the equivalence group changes:
            let normal_orderings = self
                .oeq_class
                .iter()
                .cloned()
                .map(|o| self.eq_group.normalize_sort_exprs(o));
            self.oeq_cache = OrderingEquivalenceCache::new(normal_orderings);
            self.update_geq_cache();
        }
    }

    /// Adds new orderings into the existing ordering equivalence class, along
    /// with the orderings they imply through known equalities.
    pub fn add_orderings(
        &mut self,
        orderings: impl IntoIterator<Item = impl IntoIterator<Item = PhysicalSortExpr>>,
    ) {
        let orderings: Vec<_> =
            orderings.into_iter().filter_map(LexOrdering::new).collect();
        let normal_orderings: Vec<_> = orderings
            .iter()
            .cloned()
            .filter_map(|o| self.normalize_sort_exprs(o))
            .collect();
        if normal_orderings.is_empty() {
            return;
        }
        // `add_constants` and `add_equal_conditions` discover implied orderings
        // too, and whether an ordering is satisfied must not depend on which of
        // them ran last. Deriving one fails only on an expression that does not
        // match the schema; that ordering is then not implied, which can cost a
        // sort but not a wrong result.
        let mut implied: Vec<LexOrdering> = vec![];
        for ordering in &normal_orderings {
            // Two orderings can imply the same one; expand it only once:
            for ordering in self.implied_by(ordering).unwrap_or_default() {
                if !implied.contains(&ordering) {
                    implied.push(ordering);
                }
            }
        }
        self.oeq_class.extend(orderings);
        // Normalize given orderings to update the cache:
        self.oeq_cache.normal_cls.extend(normal_orderings);
        // TODO: If no ordering is found to be redundant during extension, we
        //       can use a shortcut algorithm to update the leading map.
        self.oeq_cache.update_map();
        // Each implied ordering is shorter than the one implying it, so this
        // terminates:
        self.add_orderings(implied);
    }

    /// Adds a single ordering to the existing ordering equivalence class.
    pub fn add_ordering(&mut self, ordering: impl IntoIterator<Item = PhysicalSortExpr>) {
        self.add_orderings(std::iter::once(ordering));
    }

    /// Adds complete grouping tuples whose values are contiguous within
    /// every output partition.
    ///
    /// This is a correctness assertion. DataFusion does not verify the row
    /// layout, and consumers may act on a tuple as soon as its values change.
    /// Callers must therefore only add tuples that hold for every output
    /// partition.
    ///
    /// Expression order within a tuple is not significant. A tuple only
    /// describes its complete set of expressions: grouping `[a, b]` does not
    /// imply grouping `[a]` or `[b]`.
    pub fn add_groupings(
        &mut self,
        groupings: impl IntoIterator<Item = impl IntoIterator<Item = Arc<dyn PhysicalExpr>>>,
    ) {
        for grouping in GroupingEquivalenceClass::new(groupings) {
            let normal_grouping = self.normalize_grouping(grouping.iter().cloned());
            self.geq_class.add_groupings(std::iter::once(grouping));
            if !normal_grouping.is_empty() {
                self.geq_cache
                    .add_groupings(std::iter::once(normal_grouping));
            }
        }
    }

    /// Adds one complete grouping tuple.
    pub fn add_grouping(
        &mut self,
        grouping: impl IntoIterator<Item = Arc<dyn PhysicalExpr>>,
    ) {
        self.add_groupings(std::iter::once(grouping));
    }

    fn normalize_grouping(
        &self,
        grouping: impl IntoIterator<Item = Arc<dyn PhysicalExpr>>,
    ) -> Vec<Arc<dyn PhysicalExpr>> {
        let mut seen = HashSet::new();
        grouping
            .into_iter()
            .map(|expr| self.eq_group.normalize_expr(expr))
            .filter(|expr| self.eq_group.is_expr_constant(expr).is_none())
            .filter(|expr| seen.insert(Arc::clone(expr)))
            .collect()
    }

    fn update_geq_cache(&mut self) {
        let groupings = self
            .geq_class
            .iter()
            .map(|grouping| self.normalize_grouping(grouping.iter().cloned()))
            .collect::<Vec<_>>();
        self.geq_cache = GroupingEquivalenceClass::new(groupings);
    }

    fn update_oeq_cache(&mut self) -> Result<()> {
        // Renormalize orderings if the equivalence group changes:
        let normal_cls = mem::take(&mut self.oeq_cache.normal_cls);
        let normal_orderings = normal_cls
            .into_iter()
            .map(|o| self.eq_group.normalize_sort_exprs(o));
        self.oeq_cache.normal_cls = OrderingEquivalenceClass::new(normal_orderings);
        self.oeq_cache.update_map();
        // Discover any new orderings based on the new equivalence classes:
        let leading_exprs: Vec<_> = self.oeq_cache.leading_map.keys().cloned().collect();
        for expr in leading_exprs {
            self.discover_new_orderings(&expr)?;
        }
        Ok(())
    }

    /// Incorporates the given equivalence group to into the existing
    /// equivalence group within.
    pub fn add_equivalence_group(
        &mut self,
        other_eq_group: EquivalenceGroup,
    ) -> Result<()> {
        if !other_eq_group.is_empty() {
            self.eq_group.extend(other_eq_group);
            self.update_oeq_cache()?;
            self.update_geq_cache();
        }
        Ok(())
    }

    /// Returns the ordering equivalence class within in normal form.
    /// Normalization standardizes expressions according to the equivalence
    /// group within, and removes constants/duplicates.
    pub fn normalized_oeq_class(&self) -> OrderingEquivalenceClass {
        self.oeq_class
            .iter()
            .cloned()
            .filter_map(|ordering| self.normalize_sort_exprs(ordering))
            .collect::<Vec<_>>()
            .into()
    }

    /// Returns the grouping equivalence class within in normal form.
    pub fn normalized_geq_class(&self) -> GroupingEquivalenceClass {
        self.geq_cache.clone()
    }

    /// Adds a new equality condition into the existing equivalence group.
    /// If the given equality defines a new equivalence class, adds this new
    /// equivalence class to the equivalence group.
    pub fn add_equal_conditions(
        &mut self,
        left: Arc<dyn PhysicalExpr>,
        right: Arc<dyn PhysicalExpr>,
    ) -> Result<()> {
        // Add equal expressions to the state:
        if self.eq_group.add_equal_conditions(left, right) {
            self.update_oeq_cache()?;
        }
        self.update_oeq_cache()?;
        self.update_geq_cache();
        Ok(())
    }

    /// Track/register physical expressions with constant values.
    pub fn add_constants(
        &mut self,
        constants: impl IntoIterator<Item = ConstExpr>,
    ) -> Result<()> {
        // Add the new constant to the equivalence group:
        for constant in constants {
            self.eq_group.add_constant(constant);
        }
        // Renormalize the orderings after adding new constants by removing
        // the constants from existing orderings:
        let normal_cls = mem::take(&mut self.oeq_cache.normal_cls);
        let normal_orderings = normal_cls.into_iter().map(|ordering| {
            ordering.into_iter().filter(|sort_expr| {
                self.eq_group.is_expr_constant(&sort_expr.expr).is_none()
            })
        });
        self.oeq_cache.normal_cls = OrderingEquivalenceClass::new(normal_orderings);
        self.oeq_cache.update_map();
        self.update_geq_cache();
        // Discover any new orderings based on the constants:
        let leading_exprs: Vec<_> = self.oeq_cache.leading_map.keys().cloned().collect();
        for expr in leading_exprs {
            self.discover_new_orderings(&expr)?;
        }
        Ok(())
    }

    /// Discover new valid orderings in light of a new equality. Accepts a single
    /// argument (`normal_expr`) which is used to determine the orderings to update.
    /// When constants or equivalence classes change, there may be new orderings
    /// that can be discovered with the new equivalence properties.
    /// For a discussion, see: <https://github.com/apache/datafusion/issues/9812>
    fn discover_new_orderings(
        &mut self,
        normal_expr: &Arc<dyn PhysicalExpr>,
    ) -> Result<()> {
        let Some(ordering_idxs) = self.oeq_cache.leading_map.get(normal_expr) else {
            return Ok(());
        };
        let mut new_orderings = vec![];
        for idx in ordering_idxs {
            let ordering = &self.oeq_cache.normal_cls[*idx];
            // As in `add_orderings`, an ordering that cannot be derived is
            // not implied, so the result does not depend on the call order:
            new_orderings.extend(self.implied_by(ordering).unwrap_or_default());
        }
        self.add_orderings(new_orderings);
        Ok(())
    }

    /// Returns the orderings that the normal ordering `ordering` implies
    /// through known equalities: for each key that is a function of the keys
    /// after it (see [`Self::implied_ordering`]), `ordering` without that key.
    ///
    /// # Example: a key that is a function of the keys after it
    ///
    /// * Ordering: `[k ASC, a ASC, c ASC]`
    /// * Equality: `a = CAST(c AS DATE)`
    /// * Returns: `[k ASC, c ASC]`
    ///
    /// Among the rows that tie on `k`, the rows are sorted by `a`, and the
    /// rows that also tie on `a` are sorted by `c`. `a` is the date of `c`, so
    /// a row with an earlier `a` also has an earlier `c`, and the rows that
    /// tie on `k` are sorted by `c` alone:
    ///
    /// ```text
    /// ┌───┬────────────┬──────────────────┐
    /// │ k │ a          │ c                │
    /// ├───┼────────────┼──────────────────┤
    /// │ x │ 2026-01-01 │ 2026-01-01 09:00 │
    /// │ x │ 2026-01-02 │ 2026-01-02 01:00 │
    /// │ x │ 2026-01-02 │ 2026-01-02 05:00 │
    /// │ y │ 2026-01-01 │ 2026-01-01 03:00 │
    /// └───┴────────────┴──────────────────┘
    /// ```
    ///
    /// # Example: a constant that differs between partitions
    ///
    /// * Ordering: `[k ASC, a ASC, c ASC]`, where `k` is a constant whose value
    ///   differs between partitions
    /// * Equality: `a = CAST(c AS DATE)`
    /// * Returns: `[c ASC]`
    ///
    /// A normal ordering can keep such a constant (see
    /// `EquivalenceGroup::normalize_sort_exprs`). Within a partition `k` has
    /// one value, so it is left out of the keys and of the result.
    ///
    /// # Example: directions that differ
    ///
    /// * Ordering: `[a ASC, c DESC]`
    /// * Equality: `a = CAST(c AS DATE)`
    /// * Returns: nothing
    ///
    /// `c` descends within a date but ascends across dates, so the rows are
    /// not sorted by `c` in either direction.
    fn implied_by(&self, ordering: &LexOrdering) -> Result<Vec<LexOrdering>> {
        let keys: Vec<_> = ordering
            .iter()
            .filter(|sort_expr| self.eq_group.is_expr_constant(&sort_expr.expr).is_none())
            .collect();
        let mut implied = vec![];
        for (idx, key) in keys.iter().enumerate() {
            if let Some(rest) =
                self.implied_ordering(key, keys[idx + 1..].iter().copied())?
            {
                let prefix = keys[..idx].iter().copied().cloned();
                implied.extend(LexOrdering::new(prefix.chain(rest)));
            }
        }
        Ok(implied)
    }

    /// Returns the ordering that the normal ordering `[leading, rest..]`
    /// implies through an equality on its leading expression, if any.
    ///
    /// If data is sorted by `[c, a, b]` and `c = f(a, b)` for a function `f`
    /// that preserves the lexicographical order of its arguments, the data is
    /// also sorted by `[a, b]`: rows with different `(a, b)` are in the order
    /// of `f(a, b)`, which is the order of `c`, and rows with equal `c` are
    /// sorted by `[a, b]` anyway. Whatever follows `b` stays sorted as well, so
    /// the implied ordering is all of `rest`.
    fn implied_ordering<'b>(
        &self,
        leading: &PhysicalSortExpr,
        rest: impl Iterator<Item = &'b PhysicalSortExpr> + Clone,
    ) -> Result<Option<Vec<PhysicalSortExpr>>> {
        // The expressions equal to `leading`; any of them can play `f(a, b)`:
        let members = match self.eq_group.get_equivalence_class(&leading.expr) {
            Some(class) => Either::Left(class.iter()),
            None => Either::Right(std::iter::once(&leading.expr)),
        };
        for member in members {
            let args = member.children();
            // An expression without arguments, such as a column, implies
            // nothing:
            if args.is_empty() {
                continue;
            }
            // The arguments must be the next expressions of the ordering, in
            // order, and are then sorted the way the ordering says:
            let mut sorted = rest.clone();
            let mut arg_properties = vec![];
            for arg in args {
                match sorted.next() {
                    Some(sort_expr) if sort_expr.expr.eq(arg) => {
                        arg_properties.push(ExprProperties {
                            sort_properties: SortProperties::Ordered(sort_expr.options),
                            range: column_range(
                                arg,
                                &self.schema,
                                self.column_ranges.as_deref(),
                            )?,
                            preserves_lex_ordering: true,
                            strictly_order_preserving: true,
                        });
                    }
                    // This ends the whole search: members after this one are
                    // not tried, even if their arguments would match.
                    _ => return Ok(None),
                }
            }
            // `member` must preserve the lexicographical order of its
            // arguments, in the direction of `leading`. If that cannot be
            // derived, this member implies nothing:
            let Ok(properties) = member.get_properties(&arg_properties) else {
                continue;
            };
            if properties.preserves_lex_ordering
                && properties.sort_properties == SortProperties::Ordered(leading.options)
            {
                return Ok(Some(rest.cloned().collect()));
            }
        }
        Ok(None)
    }

    /// Updates the ordering equivalence class assuming that the table is
    /// re-sorted according to `ordering`, and returns whether the ordering
    /// class changed. Equivalence classes and constants are unaffected by a
    /// re-sort. Explicit grouping assertions are cleared because a sort may
    /// rearrange rows that compare equally, even when `ordering` was already
    /// satisfied.
    pub fn reorder(
        &mut self,
        ordering: impl IntoIterator<Item = PhysicalSortExpr>,
    ) -> Result<bool> {
        // A sort may reorder rows that compare equally under `ordering`, so
        // explicit grouping assertions do not necessarily survive even when
        // the requested ordering is already satisfied. Groupings implied by
        // the output ordering remain discoverable through `oeq_class`.
        self.clear_groupings();
        let (ordering, ordering_tee) = ordering.into_iter().tee();
        // First, standardize the given ordering:
        let Some(normal_ordering) = self.normalize_sort_exprs(ordering) else {
            // If the ordering vanishes after normalization, it is satisfied:
            return Ok(false);
        };
        if normal_ordering.len() != self.common_sort_prefix_length(&normal_ordering)? {
            // If the ordering is unsatisfied, replace existing orderings:
            self.clear_orderings();
            self.add_ordering(ordering_tee);
            return Ok(true);
        }
        Ok(false)
    }

    /// Normalizes the given sort expressions (i.e. `sort_exprs`) using the
    /// equivalence group within. Returns a `LexOrdering` instance if the
    /// expressions define a proper lexicographical ordering. For more details,
    /// see [`EquivalenceGroup::normalize_sort_exprs`].
    pub fn normalize_sort_exprs(
        &self,
        sort_exprs: impl IntoIterator<Item = PhysicalSortExpr>,
    ) -> Option<LexOrdering> {
        LexOrdering::new(self.eq_group.normalize_sort_exprs(sort_exprs))
    }

    /// Normalizes the given sort requirements (i.e. `sort_reqs`) using the
    /// equivalence group within. Returns a `LexRequirement` instance if the
    /// expressions define a proper lexicographical requirement. For more
    /// details, see [`EquivalenceGroup::normalize_sort_exprs`].
    pub fn normalize_sort_requirements(
        &self,
        sort_reqs: impl IntoIterator<Item = PhysicalSortRequirement>,
    ) -> Option<LexRequirement> {
        LexRequirement::new(self.eq_group.normalize_sort_requirements(sort_reqs))
    }

    /// Returns whether the given complete expression tuple is known to be
    /// grouped within every output partition.
    ///
    /// A tuple is grouped when all rows with the same values for the complete
    /// tuple occur in one contiguous run. The order of expressions within a
    /// grouping tuple does not matter: `[a, b]` and `[b, a]` describe the same
    /// groups. A lexicographical ordering also satisfies grouping for each of
    /// its prefixes, regardless of sort direction.
    pub fn grouping_satisfy(
        &self,
        given: impl IntoIterator<Item = Arc<dyn PhysicalExpr>>,
    ) -> Result<bool> {
        let normal_grouping = self.normalize_grouping(given);
        if normal_grouping.is_empty() || self.geq_cache.contains(&normal_grouping) {
            return Ok(true);
        }

        let (_, indices) = self.find_longest_permutation(&normal_grouping)?;
        Ok(indices.len() == normal_grouping.len())
    }

    /// Iteratively checks whether the given ordering is satisfied by any of
    /// the existing orderings. See [`Self::ordering_satisfy_requirement`] for
    /// more details and examples.
    pub fn ordering_satisfy(
        &self,
        given: impl IntoIterator<Item = PhysicalSortExpr>,
    ) -> Result<bool> {
        // First, standardize the given ordering:
        let Some(normal_ordering) = self.normalize_sort_exprs(given) else {
            // If the ordering vanishes after normalization, it is satisfied:
            return Ok(true);
        };
        Ok(normal_ordering.len() == self.common_sort_prefix_length(&normal_ordering)?)
    }

    /// Iteratively checks whether the given sort requirement is satisfied by
    /// any of the existing orderings.
    ///
    /// ### Example Scenarios
    ///
    /// In these scenarios, assume that all expressions share the same sort
    /// properties.
    ///
    /// #### Case 1: Sort Requirement `[a, c]`
    ///
    /// **Existing orderings:** `[[a, b, c], [a, d]]`, **constants:** `[]`
    /// 1. The function first checks the leading requirement `a`, which is
    ///    satisfied by `[a, b, c].first()`.
    /// 2. `a` is pinned: the next key only has to be sorted among rows that
    ///    tie on `a`.
    /// 3. The orderings now start at `[b, c]` and `[d]`.
    /// 4. The function fails for `c` in the second iteration, as neither
    ///    `[b, c]` nor `[d]` satisfies `c`.
    ///
    /// #### Case 2: Sort Requirement `[a, d]`
    ///
    /// **Existing orderings:** `[[a, b, c], [a, d]]`, **constants:** `[]`
    /// 1. The function first checks the leading requirement `a`, which is
    ///    satisfied by `[a, b, c].first()`.
    /// 2. `a` is pinned: the next key only has to be sorted among rows that
    ///    tie on `a`.
    /// 3. The orderings now start at `[b, c]` and `[d]`.
    /// 4. The function returns `true` as `[d]` satisfies `d`.
    ///
    /// See [Required orderings] for what a requirement is.
    ///
    /// [Required orderings]: EquivalenceProperties#required-orderings
    pub fn ordering_satisfy_requirement(
        &self,
        given: impl IntoIterator<Item = PhysicalSortRequirement>,
    ) -> Result<bool> {
        // First, standardize the given requirement:
        let Some(normal_reqs) = self.normalize_sort_requirements(given) else {
            // If the requirement vanishes after normalization, it is satisfied:
            return Ok(true);
        };
        // Then, check whether given requirement is satisfied by constraints:
        if self.satisfied_by_constraints(&normal_reqs) {
            return Ok(true);
        }
        let keys = normal_reqs.iter().map(|req| (&req.expr, req.options));
        Ok(SortKeyWalk::new(self).sorted_prefix_len(keys)? == normal_reqs.len())
    }

    /// Returns the number of consecutive sort expressions (starting from the
    /// left) that are satisfied by the existing ordering.
    fn common_sort_prefix_length(&self, normal_ordering: &LexOrdering) -> Result<usize> {
        let full_length = normal_ordering.len();
        // Check whether the given ordering is satisfied by constraints:
        if self.satisfied_by_constraints_ordering(normal_ordering) {
            // If constraints satisfy all sort expressions, return the full
            // length:
            return Ok(full_length);
        }
        let keys = normal_ordering
            .iter()
            .map(|sort_expr| (&sort_expr.expr, Some(sort_expr.options)));
        SortKeyWalk::new(self).sorted_prefix_len(keys)
    }

    /// Determines the longest normal prefix of `ordering` satisfied by the
    /// existing ordering. Returns that prefix as a new `LexOrdering`, and a
    /// boolean indicating whether all the sort expressions are satisfied.
    pub fn extract_common_sort_prefix(
        &self,
        ordering: LexOrdering,
    ) -> Result<(Vec<PhysicalSortExpr>, bool)> {
        // First, standardize the given ordering:
        let Some(normal_ordering) = self.normalize_sort_exprs(ordering) else {
            // If the ordering vanishes after normalization, it is satisfied:
            return Ok((vec![], true));
        };
        let prefix_len = self.common_sort_prefix_length(&normal_ordering)?;
        let flag = prefix_len == normal_ordering.len();
        let mut sort_exprs: Vec<_> = normal_ordering.into();
        if !flag {
            sort_exprs.truncate(prefix_len);
        }
        Ok((sort_exprs, flag))
    }

    /// Checks if the sort expressions are satisfied by any of the table
    /// constraints (primary key or unique). Returns true if any constraint
    /// fully satisfies the expressions (i.e. constraint indices form a valid
    /// prefix of an existing ordering that matches the expressions).
    fn satisfied_by_constraints_ordering(
        &self,
        normal_exprs: &[PhysicalSortExpr],
    ) -> bool {
        self.constraints.iter().any(|constraint| match constraint {
            Constraint::PrimaryKey(indices) | Constraint::Unique(indices) => {
                if !constraint.implies_unique_sort_prefix(&self.schema) {
                    return false;
                }
                let normalized_size = normal_exprs.len();
                indices.len() <= normalized_size
                    && self.oeq_class.iter().any(|ordering| {
                        let length = ordering.len();
                        if indices.len() > length || normalized_size < length {
                            return false;
                        }
                        if !ordering_contains_columns(ordering, indices) {
                            return false;
                        }
                        // Check if this ordering matches the prefix:
                        normal_exprs.iter().zip(ordering).all(|(given, existing)| {
                            existing.satisfy_expr(given, &self.schema)
                        })
                    })
            }
        })
    }

    /// Checks if the sort requirements are satisfied by any of the table
    /// constraints (primary key or unique). Returns true if any constraint
    /// fully satisfies the requirements (i.e. constraint indices form a valid
    /// prefix of an existing ordering that matches the requirements).
    fn satisfied_by_constraints(&self, normal_reqs: &[PhysicalSortRequirement]) -> bool {
        self.constraints.iter().any(|constraint| match constraint {
            Constraint::PrimaryKey(indices) | Constraint::Unique(indices) => {
                if !constraint.implies_unique_sort_prefix(&self.schema) {
                    return false;
                }
                let normalized_size = normal_reqs.len();
                indices.len() <= normalized_size
                    && self.oeq_class.iter().any(|ordering| {
                        let length = ordering.len();
                        if indices.len() > length || normalized_size < length {
                            return false;
                        }
                        if !ordering_contains_columns(ordering, indices) {
                            return false;
                        }
                        // Check if this ordering matches the prefix:
                        normal_reqs.iter().zip(ordering).all(|(given, existing)| {
                            existing.satisfy(given, &self.schema)
                        })
                    })
            }
        })
    }

    /// Checks whether the `given` sort requirements are equal or more specific
    /// than the `reference` sort requirements.
    pub fn requirements_compatible(
        &self,
        given: LexRequirement,
        reference: LexRequirement,
    ) -> bool {
        let Some(normal_given) = self.normalize_sort_requirements(given) else {
            return true;
        };
        let Some(normal_reference) = self.normalize_sort_requirements(reference) else {
            return true;
        };

        (normal_reference.len() <= normal_given.len())
            && normal_reference
                .into_iter()
                .zip(normal_given)
                .all(|(reference, given)| given.compatible(&reference))
    }

    /// Modify existing orderings by substituting sort expressions with appropriate
    /// targets from the projection mapping. We substitute a sort expression when
    /// its physical expression has a one-to-one functional relationship with a
    /// target expression in the mapping.
    ///
    /// After substitution, we may generate more than one `LexOrdering` for each
    /// existing equivalent ordering. For example, `[a ASC, b ASC]` will turn
    /// into `[CAST(a) ASC, b ASC]` and `[a ASC, b ASC]` when applying projection
    /// expressions `a, b, CAST(a)`.
    ///
    /// TODO: Handle all scenarios that allow substitution; e.g. when `x` is
    ///       sorted, `atan(x + 1000)` should also be substituted. For now, we
    ///       consider widening `CAST` expressions and single-child expressions
    ///       that declare themselves one-to-one order-preserving via
    ///       [`ExprProperties::strictly_order_preserving`].
    fn substitute_oeq_class(
        schema: &SchemaRef,
        mapping: &ProjectionMapping,
        oeq_class: OrderingEquivalenceClass,
        column_ranges: &ColumnRangeCache,
    ) -> OrderingEquivalenceClass {
        let new_orderings = oeq_class.into_iter().flat_map(|order| {
            // Modify/expand existing orderings by substituting sort
            // expressions with appropriate targets from the mapping:
            order
                .into_iter()
                .map(|sort_expr| {
                    let original_sort_expr = sort_expr.clone();
                    mapping
                        .iter()
                        .map(|(source, _target)| source)
                        .filter(|source| expr_refers(source, &original_sort_expr.expr))
                        .cloned()
                        .filter_map(|r_expr| {
                            Self::substitute_order_preserving_ordering(
                                r_expr,
                                &original_sort_expr,
                                schema,
                                column_ranges,
                            )
                        })
                        .chain(std::iter::once(sort_expr))
                        .collect::<Vec<_>>()
                })
                // Generate all valid orderings given substituted expressions:
                .multi_cartesian_product()
        });
        OrderingEquivalenceClass::new(new_orderings)
    }

    /// Projects argument `expr` according to the projection described by
    /// `mapping`, taking equivalences into account.
    ///
    /// For example, assume that columns `a` and `c` are always equal, and that
    /// the projection described by `mapping` encodes the following:
    ///
    /// ```text
    /// a -> a1
    /// b -> b1
    /// ```
    ///
    /// Then, this function projects `a + b` to `Some(a1 + b1)`, `c + b` to
    /// `Some(a1 + b1)` and `d` to `None`, meaning that it is not projectable.
    pub fn project_expr(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        mapping: &ProjectionMapping,
    ) -> Option<Arc<dyn PhysicalExpr>> {
        self.eq_group.project_expr(mapping, expr)
    }

    /// Projects the given `expressions` according to the projection described
    /// by `mapping`, taking equivalences into account. This function is similar
    /// to [`Self::project_expr`], but projects multiple expressions at once
    /// more efficiently than calling `project_expr` for each expression.
    pub fn project_expressions<'a>(
        &'a self,
        expressions: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>> + 'a,
        mapping: &'a ProjectionMapping,
    ) -> impl Iterator<Item = Option<Arc<dyn PhysicalExpr>>> + 'a {
        self.eq_group.project_expressions(mapping, expressions)
    }

    /// Constructs a dependency map based on existing orderings referred to in
    /// the projection.
    ///
    /// This function analyzes the orderings in the normalized order-equivalence
    /// class and builds a dependency map. The dependency map captures relationships
    /// between expressions within the orderings, helping to identify dependencies
    /// and construct valid projected orderings during projection operations.
    ///
    /// # Parameters
    ///
    /// - `mapping`: A reference to the `ProjectionMapping` that defines the
    ///   relationship between source and target expressions.
    ///
    /// # Returns
    ///
    /// A [`DependencyMap`] representing the dependency map, where each
    /// \[`DependencyNode`\] contains dependencies for the key [`PhysicalSortExpr`].
    ///
    /// # Example
    ///
    /// Assume we have two equivalent orderings: `[a ASC, b ASC]` and `[a ASC, c ASC]`,
    /// and the projection mapping is `[a -> a_new, b -> b_new, b + c -> b + c]`.
    /// Then, the dependency map will be:
    ///
    /// ```text
    /// a ASC: Node {Some(a_new ASC), HashSet{}}
    /// b ASC: Node {Some(b_new ASC), HashSet{a ASC}}
    /// c ASC: Node {None, HashSet{a ASC}}
    /// ```
    fn construct_dependency_map(
        &self,
        oeq_class: OrderingEquivalenceClass,
        mapping: &ProjectionMapping,
    ) -> DependencyMap {
        let mut map = DependencyMap::default();
        for ordering in oeq_class.into_iter() {
            // Previous expression is a dependency. Note that there is no
            // dependency for the leading expression.
            if !self.insert_to_dependency_map(
                mapping,
                ordering[0].clone(),
                None,
                &mut map,
            ) {
                continue;
            }
            for (dependency, sort_expr) in ordering.into_iter().tuple_windows() {
                if !self.insert_to_dependency_map(
                    mapping,
                    sort_expr,
                    Some(dependency),
                    &mut map,
                ) {
                    // If we can't project, stop constructing the dependency map
                    // as remaining dependencies will be invalid post projection.
                    break;
                }
            }
        }
        map
    }

    /// Projects the sort expression according to the projection mapping and
    /// inserts it into the dependency map with the given dependency. Returns
    /// a boolean flag indicating whether the given expression is projectable.
    fn insert_to_dependency_map(
        &self,
        mapping: &ProjectionMapping,
        sort_expr: PhysicalSortExpr,
        dependency: Option<PhysicalSortExpr>,
        map: &mut DependencyMap,
    ) -> bool {
        let target_sort_expr = self
            .project_expr(&sort_expr.expr, mapping)
            .map(|expr| PhysicalSortExpr::new(expr, sort_expr.options));
        let projectable = target_sort_expr.is_some();
        if projectable
            || mapping
                .iter()
                .any(|(source, _)| expr_refers(source, &sort_expr.expr))
        {
            // Add sort expressions that can be projected or referred to
            // by any of the projection expressions to the dependency map:
            map.insert(sort_expr, target_sort_expr, dependency);
        }
        projectable
    }

    /// Returns a new `ProjectionMapping` where source expressions are in normal
    /// form. Normalization ensures that source expressions are transformed into
    /// a consistent representation, which is beneficial for algorithms that rely
    /// on exact equalities, as it allows for more precise and reliable comparisons.
    ///
    /// # Parameters
    ///
    /// - `mapping`: A reference to the original `ProjectionMapping` to normalize.
    ///
    /// # Returns
    ///
    /// A new `ProjectionMapping` with source expressions in normal form.
    fn normalize_mapping(&self, mapping: &ProjectionMapping) -> ProjectionMapping {
        mapping
            .iter()
            // A volatile source is evaluated again by the projection, so it
            // does not carry any ordering from the input.
            .filter(|(source, _)| !is_volatile(source))
            .map(|(source, target)| {
                let normal_source = self.eq_group.normalize_expr(Arc::clone(source));
                (normal_source, target.clone())
            })
            .collect()
    }

    /// Computes projected orderings based on a given projection mapping.
    ///
    /// This function takes a `ProjectionMapping` and computes the possible
    /// orderings for the projected expressions. It considers dependencies
    /// between expressions and generates valid orderings according to the
    /// specified sort properties.
    ///
    /// # Parameters
    ///
    /// - `mapping`: A reference to the `ProjectionMapping` that defines the
    ///   relationship between source and target expressions.
    /// - `oeq_class`: The `OrderingEquivalenceClass` containing the orderings
    ///   to project.
    ///
    /// # Returns
    ///
    /// A vector of all valid (but not in normal form) orderings after projection.
    fn projected_orderings(
        &self,
        mapping: &ProjectionMapping,
        mut oeq_class: OrderingEquivalenceClass,
        output_schema: &SchemaRef,
    ) -> (Vec<LexOrdering>, Option<Arc<ColumnRanges>>) {
        let column_ranges = ColumnRangeCache::new(self.column_ranges.as_deref());
        // Normalize source expressions in the mapping:
        let mapping = self.normalize_mapping(mapping);
        // Substitution examines every source that refers to an ordered column, and building the
        // orderings examines every source, even one that refers to no ordered column (it then
        // gets an empty set of dependencies). Sharing one cache across both steps builds the
        // unbounded range of a wide column referenced by many sources only once.
        oeq_class =
            Self::substitute_oeq_class(&self.schema, &mapping, oeq_class, &column_ranges);
        // Get dependency map for existing orderings:
        let dependency_map = self.construct_dependency_map(oeq_class, &mapping);
        let mut orderings = Vec::new();
        let mut ranges = ColumnRanges::default();
        let propagate_ranges = self.column_ranges.is_some();
        for (source, targets) in mapping.iter() {
            let mut recorded_range = !propagate_ranges;
            for deps in referred_dependencies(&dependency_map, source) {
                let Ok(ep) =
                    get_expr_properties(source, &deps, &self.schema, &column_ranges)
                else {
                    continue;
                };
                if !recorded_range {
                    recorded_range = true;
                    if ep.range.data_type().is_integer() && !ep.range.is_unbounded() {
                        for (target, _) in targets.iter() {
                            if let Some(column) = target.downcast_ref::<Column>()
                                && let Some(field) =
                                    output_schema.fields().get(column.index())
                                && field.data_type() == &ep.range.data_type()
                            {
                                ranges.insert(column.index(), ep.range.clone());
                            }
                        }
                    }
                }
                if let SortProperties::Ordered(options) = ep.sort_properties {
                    // Generate dependent orderings (i.e. prefixes for targets):
                    let dependency_orderings =
                        generate_dependency_orderings(&deps, &dependency_map);
                    for (target, _) in targets.iter() {
                        let sort_expr =
                            PhysicalSortExpr::new(Arc::clone(target), options);
                        if dependency_orderings.is_empty() {
                            orderings.push([sort_expr].into());
                        } else {
                            for mut ordering in dependency_orderings.iter().cloned() {
                                ordering.push(sort_expr.clone());
                                orderings.push(ordering);
                            }
                        }
                    }
                }
            }
        }

        // Add valid projected orderings. For example, if existing ordering is
        // `a + b` and projection is `[a -> a_new, b -> b_new]`, we need to
        // preserve `a_new + b_new` as ordered. Please note that `a_new` and
        // `b_new` themselves need not be ordered. Such dependencies cannot be
        // deduced via the pass above.
        for (sort_expr, node) in dependency_map.iter() {
            let mut prefixes = construct_prefix_orderings(sort_expr, &dependency_map);
            if prefixes.is_empty() {
                // If prefix is empty, there is no dependency. Insert
                // empty ordering:
                if let Some(target) = &node.target {
                    prefixes.push([target.clone()].into());
                }
            } else {
                // Append current ordering on top its dependencies:
                for ordering in prefixes.iter_mut() {
                    if let Some(target) = &node.target {
                        ordering.push(target.clone());
                    }
                }
            }
            orderings.extend(prefixes);
        }

        let column_ranges = (!ranges.is_empty()).then(|| Arc::new(ranges));
        (orderings, column_ranges)
    }

    /// Projects grouping tuples through `mapping`, dropping a tuple unless all
    /// of its expressions can be represented by the projection.
    fn projected_groupings(
        &self,
        mapping: &ProjectionMapping,
    ) -> Vec<Vec<Arc<dyn PhysicalExpr>>> {
        self.geq_cache
            .iter()
            .filter_map(|grouping| {
                self.project_expressions(grouping.iter(), mapping)
                    .collect::<Option<Vec<_>>>()
            })
            .collect()
    }

    /// Projects constraints according to the given projection mapping.
    ///
    /// A primary key or unique constraint is propagated only when the projection
    /// includes every column that forms the key as a plain column reference.
    /// Their indices are remapped to their positions in the output schema.
    ///
    /// # Example
    ///
    /// The original scan has columns `[a, b]`, with `a` as the primary key.
    ///
    /// The required projection is `[b, a]`, so the constraints must be updated.
    /// Column `a` remains the primary key, but the constraint's physical
    /// representation is updated to match the projected schema:
    ///
    /// ```text
    /// Original:  [a, b]  constraints=[PrimaryKey([0])]
    /// Projected: [b, a]  constraints=[PrimaryKey([1])]
    /// ```
    ///
    /// Projecting `[b, a + 1]` instead drops the constraint because `a` is not
    /// projected directly. This function does not infer constraints on computed
    /// expressions.
    ///
    /// # Parameters
    ///
    /// * `mapping` - A reference to the `ProjectionMapping` that defines the
    ///   projection operation.
    ///
    /// # Returns
    ///
    /// Returns `Some` containing the propagated constraints if at least one
    /// constraint survives the projection, or `None` if none do.
    fn projected_constraints(&self, mapping: &ProjectionMapping) -> Option<Constraints> {
        // Source column index of each output column, `usize::MAX` if the
        // output is not a plain column
        let mut source_indices = vec![];
        for (source, targets) in mapping.iter() {
            let Some(source) = source.downcast_ref::<Column>() else {
                continue;
            };
            for (target, _) in targets.iter() {
                if let Some(target) = target.downcast_ref::<Column>() {
                    let index = target.index();
                    if source_indices.len() <= index {
                        source_indices.resize(index + 1, usize::MAX);
                    }
                    source_indices[index] = source.index();
                }
            }
        }
        self.constraints.project(&source_indices)
    }

    /// Projects these equivalence properties onto `output_schema` according to
    /// `mapping`, returning the properties that still hold for the projected
    /// output.
    ///
    /// `mapping` maps each source expression (evaluated against the current
    /// schema) to the output column(s) it produces. This is more than a
    /// column-index remap: the orderings, the equivalence group and the
    /// constraints are all carried through `mapping`, keeping only what the
    /// projected schema can still express.
    ///
    /// - Orderings: an existing ordering is carried to a target only when the
    ///   mapping expression is order-preserving for it, as determined from the
    ///   expression's [`SortProperties`]. For example, an ordering on `c` is
    ///   preserved through `c + 1` but dropped through `abs(c)`. Orderings
    ///   implied by the mapping are also derived, e.g. an ordering on `a + b`
    ///   yields one on the projected `a_new + b_new`.
    /// - Groupings: a complete grouping tuple is carried only when every
    ///   expression in the tuple can be represented in the output.
    /// - Equivalence group: each class is re-expressed on the output columns.
    /// - Constraints: projected onto the surviving column indices.
    ///
    /// Expressions and orderings not representable in `output_schema` are
    /// dropped.
    pub fn project(&self, mapping: &ProjectionMapping, output_schema: SchemaRef) -> Self {
        let eq_group = self.eq_group.project(mapping);
        // Built here, so it satisfies the precondition by construction; going
        // through the checked entry point would reproject it under
        // `debug_assertions` for nothing.
        self.project_with_eq_group_unchecked(mapping, output_schema, eq_group)
    }

    /// Projects `self`, reusing `cached`'s already-projected equivalence group
    /// when `self`'s group is unchanged from `previous`'s.
    ///
    /// [`EquivalenceGroup::project`] is a pure function of the group and the
    /// mapping, so when the group is unchanged the previous result can be handed
    /// back rather than recomputed. Orderings are still derived here: they are
    /// precisely what changes when a sort is introduced below this node.
    ///
    /// Falls back to a full projection when the groups differ, so there is no
    /// precondition to violate. The caller does still have to pass a `cached`
    /// that came from projecting `previous` through this same `mapping`; that
    /// part cannot be checked here, and in practice it holds because the caller
    /// carries its projection over untouched.
    pub fn project_reusing(
        &self,
        mapping: &ProjectionMapping,
        output_schema: SchemaRef,
        previous: &EquivalenceProperties,
        cached: &EquivalenceProperties,
    ) -> Self {
        let eq_group = if self.eq_group.has_same_classes(&previous.eq_group) {
            #[cfg(test)]
            eq_group_reuse_probe::record_hit();
            cached.eq_group.clone()
        } else {
            self.eq_group.project(mapping)
        };
        self.project_with_eq_group_unchecked(mapping, output_schema, eq_group)
    }

    fn project_with_eq_group_unchecked(
        &self,
        mapping: &ProjectionMapping,
        output_schema: SchemaRef,
        eq_group: EquivalenceGroup,
    ) -> Self {
        let (orderings, column_ranges) = self.projected_orderings(
            mapping,
            self.oeq_cache.normal_cls.clone(),
            &output_schema,
        );
        let groupings = self.projected_groupings(mapping);
        let normal_orderings = orderings
            .iter()
            .cloned()
            .map(|o| eq_group.normalize_sort_exprs(o));
        let mut result = Self {
            oeq_cache: OrderingEquivalenceCache::new(normal_orderings),
            oeq_class: OrderingEquivalenceClass::new(orderings),
            geq_class: GroupingEquivalenceClass::default(),
            geq_cache: GroupingEquivalenceClass::default(),
            constraints: self.projected_constraints(mapping).unwrap_or_default(),
            schema: output_schema,
            eq_group,
            column_ranges,
        };
        result.add_groupings(groupings);
        result
    }

    /// Returns the longest (potentially partial) permutation satisfying the
    /// existing ordering. For example, if we have the equivalent orderings
    /// `[a ASC, b ASC]` and `[c DESC]`, with `exprs` containing `[c, b, a, d]`,
    /// then this function returns `([a ASC, b ASC, c DESC], [2, 1, 0])`.
    /// This means that the specification `[a ASC, b ASC, c DESC]` is satisfied
    /// by the existing ordering, and `[a, b, c]` resides at indices: `2, 1, 0`
    /// inside the argument `exprs` (respectively). For the mathematical
    /// definition of "partial permutation", see:
    ///
    /// <https://en.wikipedia.org/wiki/Permutation#k-permutations_of_n>
    pub fn find_longest_permutation(
        &self,
        exprs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<(Vec<PhysicalSortExpr>, Vec<usize>)> {
        let mut walk = SortKeyWalk::new(self);
        let mut result = vec![];
        // The algorithm is as follows:
        // - Iterate over all the expressions and insert ordered expressions
        //   into the result.
        // - Pin inserted expressions (see [`SortKeyWalk`]).
        // - Continue the above procedure until no expression is inserted; i.e.
        //   the algorithm reaches a fixed point.
        // This algorithm should reach a fixed point in at most `exprs.len()`
        // iterations.
        let mut search_indices = (0..exprs.len()).collect::<IndexSet<_>>();
        for _ in 0..exprs.len() {
            // Get ordered expressions with their indices.
            let ordered_exprs = search_indices
                .iter()
                .filter_map(|&idx| {
                    let ExprProperties {
                        sort_properties, ..
                    } = walk.expr_properties(Arc::clone(&exprs[idx]));
                    match sort_properties {
                        SortProperties::Ordered(options) => {
                            let expr = Arc::clone(&exprs[idx]);
                            Some((PhysicalSortExpr::new(expr, options), idx))
                        }
                        SortProperties::Singleton => {
                            // Assign default ordering to constant expressions:
                            let expr = Arc::clone(&exprs[idx]);
                            Some((PhysicalSortExpr::new_default(expr), idx))
                        }
                        SortProperties::Unordered => None,
                    }
                })
                .collect::<Vec<_>>();
            // We reached a fixed point, exit.
            if ordered_exprs.is_empty() {
                break;
            }
            // Remove indices that have an ordering from `search_indices`, and
            // pin the ordered expressions (in normal form, as the walk sees
            // the orderings) for the next iterations, if any. We can do this
            // because the "next" key only matters in a lexicographical
            // ordering when the keys to its left have the same values.
            for (_, idx) in &ordered_exprs {
                search_indices.shift_remove(idx);
            }
            if !search_indices.is_empty() {
                for (PhysicalSortExpr { expr, .. }, _) in &ordered_exprs {
                    walk.pin(self.eq_group.normalize_expr(Arc::clone(expr)))?;
                }
            }
            // Add new ordered section to the state.
            result.extend(ordered_exprs);
        }
        Ok(result.into_iter().unzip())
    }

    /// This function determines whether the provided expression is constant
    /// based on the known constants. For example, if columns `a` and `b` are
    /// constant, then expressions `a`, `b` and `a + b` will all return `true`
    /// whereas expression `c` will return `false`.
    ///
    /// # Parameters
    ///
    /// - `expr`: A reference to a `Arc<dyn PhysicalExpr>` representing the
    ///   expression to be checked.
    ///
    /// # Returns
    ///
    /// Returns a `Some` value if the expression is constant according to
    /// equivalence group, and `None` otherwise. The `Some` variant contains
    /// an `AcrossPartitions` value indicating whether the expression is
    /// constant across output partitions, and its actual value (if available).
    pub fn is_expr_constant(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
    ) -> Option<AcrossPartitions> {
        self.eq_group.is_expr_constant(expr)
    }

    /// Retrieves the properties for a given physical expression.
    ///
    /// This function constructs an [`ExprProperties`] object for the given
    /// expression, which encapsulates information about the expression's
    /// properties, including its [`SortProperties`] and [`Interval`].
    ///
    /// # Parameters
    ///
    /// - `expr`: An `Arc<dyn PhysicalExpr>` representing the physical expression
    ///   for which ordering information is sought.
    ///
    /// # Returns
    ///
    /// Returns an [`ExprProperties`] object containing the ordering and range
    /// information for the given expression. If its ordering is unknown, falls
    /// back to the sort properties of an equivalent expression.
    pub fn get_expr_properties(&self, expr: Arc<dyn PhysicalExpr>) -> ExprProperties {
        SortKeyWalk::new(self).expr_properties(expr)
    }

    /// Returns whether `transformed_expr` reports the same ordering direction
    /// when `source_expr` is ordered and all other inputs are singleton.
    pub(crate) fn is_same_direction_ordered_transform(
        &self,
        transformed_expr: &Arc<dyn PhysicalExpr>,
        source_expr: &Arc<dyn PhysicalExpr>,
    ) -> bool {
        if transformed_expr.eq(source_expr) {
            return false;
        }

        let options = SortOptions::default();
        let dependencies = Dependencies::new(std::iter::once(PhysicalSortExpr::new(
            Arc::clone(source_expr),
            options,
        )));
        matches!(
            get_expr_properties(
                transformed_expr,
                &dependencies,
                &self.schema,
                &ColumnRangeCache::new(self.column_ranges.as_deref()),
            )
                .map(|properties| properties.sort_properties),
            Ok(SortProperties::Ordered(actual)) if actual == options
        )
    }

    /// Transforms this `EquivalenceProperties` by mapping columns in the
    /// original schema to columns in the new schema by index.
    pub fn with_new_schema(mut self, schema: SchemaRef) -> Result<Self> {
        // The new schema and the original schema is aligned when they have the
        // same number of columns, and fields at the same index have the same
        // type in both schemas.
        let schemas_aligned = (self.schema.fields.len() == schema.fields.len())
            && self
                .schema
                .fields
                .iter()
                .zip(schema.fields.iter())
                .all(|(lhs, rhs)| lhs.data_type().eq(rhs.data_type()));
        if !schemas_aligned {
            // Rewriting equivalence properties in terms of new schema is not
            // safe when schemas are not aligned:
            return plan_err!(
                "Schemas have to be aligned to rewrite equivalences:\n Old schema: {}\n New schema: {}",
                self.schema,
                schema
            );
        }

        // Rewrite equivalence classes according to the new schema:
        let mut eq_classes = Vec::with_capacity(self.eq_group.len());
        for mut eq_class in self.eq_group {
            // Rewrite the expressions in the equivalence class:
            eq_class.exprs = eq_class
                .exprs
                .into_iter()
                .map(|expr| with_new_schema(expr, &schema))
                .collect::<Result<_>>()?;
            // Rewrite the constant value (if available and known):
            let data_type = eq_class
                .canonical_expr()
                .map(|e| e.data_type(&schema))
                .transpose()?;
            if let (Some(data_type), Some(AcrossPartitions::Uniform(Some(value)))) =
                (data_type, &mut eq_class.constant)
            {
                match value.cast_to(&data_type) {
                    Ok(cast_value) => *value = cast_value,
                    Err(_) => {
                        // This is optimizer metadata. If a stale constant
                        // value cannot be represented after schema rewrite,
                        // drop the constant instead of failing planning.
                        eq_class.constant = None;
                    }
                }
            }
            if eq_class.is_trivial() {
                continue;
            }
            eq_classes.push(eq_class);
        }
        self.eq_group = eq_classes.into();

        // Rewrite orderings according to new schema:
        self.oeq_class = self.oeq_class.with_new_schema(&schema)?;
        self.oeq_cache.normal_cls = self.oeq_cache.normal_cls.with_new_schema(&schema)?;

        // Rewrite grouping expressions according to new schema and rebuild
        // their normalized form against the rewritten equivalence group.
        self.geq_class = self.geq_class.with_new_schema(&schema)?;
        self.update_geq_cache();

        // Update the schema:
        self.schema = schema;

        Ok(self)
    }
}

impl From<EquivalenceProperties> for OrderingEquivalenceClass {
    fn from(eq_properties: EquivalenceProperties) -> Self {
        eq_properties.oeq_class
    }
}

impl EquivalenceProperties {
    /// The facts this object states about its output, as `(key, value)` pairs.
    ///
    /// Orderings always spell out NULL placement. Literal-only constants and
    /// equivalence classes are skipped, and empty sections are omitted.
    fn facts(&self) -> Vec<(&'static str, String)> {
        let is_literal = |expr: &Arc<dyn PhysicalExpr>| expr.is::<Literal>();
        let mut facts = vec![];

        let orders = self
            .oeq_class
            .iter()
            .map(|ordering| format!("[{}]", ExplicitNullsOrdering(ordering)))
            .collect::<Vec<_>>();
        if !orders.is_empty() {
            facts.push(("order", orders.join(" | ")));
        }
        if !self.geq_class.is_empty() {
            facts.push(("group", self.geq_class.to_string()));
        }

        let equal = self
            .eq_group
            .iter()
            .filter_map(|class| {
                let members = class
                    .iter()
                    .filter(|expr| !is_literal(expr))
                    .map(|expr| expr.to_string())
                    .collect::<Vec<_>>();
                (members.len() >= 2).then(|| format!("{{{}}}", members.join(", ")))
            })
            .collect::<Vec<_>>();
        if !equal.is_empty() {
            facts.push(("equal", equal.join(", ")));
        }

        let constants = self
            .constants()
            .into_iter()
            .filter(|constant| !is_literal(&constant.expr))
            .map(|constant| match constant.across_partitions {
                AcrossPartitions::Uniform(Some(value)) => {
                    format!("{} = {value}", constant.expr)
                }
                AcrossPartitions::Uniform(None) => constant.expr.to_string(),
                AcrossPartitions::Heterogeneous => {
                    format!("{} (one value per partition)", constant.expr)
                }
            })
            .collect::<Vec<_>>();
        if !constants.is_empty() {
            facts.push(("constant", constants.join(", ")));
        }
        facts
    }
}

/// Readable display of the facts, separated by `; `.
///
/// Format:
/// ```text
/// order: [a@0 ASC NULLS FIRST] | [b@1 DESC NULLS LAST]; equal: {a@0, c@2}; constant: d@3 (one value per partition)
/// ```
///
/// Prints `none` when there are no facts.
impl Display for EquivalenceProperties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let facts = self.facts();
        if facts.is_empty() {
            return write!(f, "none");
        }
        let text = facts
            .iter()
            .map(|(key, value)| format!("{key}: {value}"))
            .collect::<Vec<_>>()
            .join("; ");
        f.write_str(&text)
    }
}

/// Returns `true` if all columns `indices` are columns of `ordering`.
fn ordering_contains_columns(ordering: &LexOrdering, indices: &[usize]) -> bool {
    indices.iter().all(|&idx| {
        ordering.iter().any(|sort_expr| {
            sort_expr
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|col| col.index() == idx)
        })
    })
}

/// This function examines whether a referring expression directly refers to a
/// given referred expression or if any of its children in the expression tree
/// refer to the specified expression.
///
/// # Parameters
///
/// - `referring_expr`: A reference to the referring expression (`Arc<dyn PhysicalExpr>`).
/// - `referred_expr`: A reference to the referred expression (`Arc<dyn PhysicalExpr>`)
///
/// # Returns
///
/// A boolean value indicating whether `referring_expr` refers (needs it to evaluate its result)
/// `referred_expr` or not.
fn expr_refers(
    referring_expr: &Arc<dyn PhysicalExpr>,
    referred_expr: &Arc<dyn PhysicalExpr>,
) -> bool {
    referring_expr.eq(referred_expr)
        || referring_expr
            .children()
            .iter()
            .any(|child| expr_refers(child, referred_expr))
}

/// Column ranges for one schema, using trusted bounds or built on first use.
///
/// Building the unbounded range of a nested type materializes a null array of that type, so
/// a wide struct referenced by many projection sources is costly to rebuild per reference.
/// Only `Column`s are cached, by index: the schema is fixed for the cache's lifetime. Other
/// expressions and failures are computed as before and never cached. Cloning a cached range
/// clones its two endpoints, which for nested types share their arrays.
struct ColumnRangeCache<'a> {
    bounds: Option<&'a ColumnRanges>,
    ranges: std::cell::RefCell<HashMap<usize, Interval>>,
}

impl<'a> ColumnRangeCache<'a> {
    fn new(bounds: Option<&'a ColumnRanges>) -> Self {
        Self {
            bounds,
            ranges: std::cell::RefCell::default(),
        }
    }

    fn range(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
    ) -> Result<Interval> {
        let Some(column) = expr.downcast_ref::<Column>() else {
            return Interval::make_unbounded(&expr.data_type(schema)?);
        };
        if let Some(range) = self.ranges.borrow().get(&column.index()) {
            return Ok(range.clone());
        }
        let range = column_range(expr, schema, self.bounds)?;
        self.ranges
            .borrow_mut()
            .insert(column.index(), range.clone());
        Ok(range)
    }
}

/// This function examines the given expression and its properties to determine
/// the ordering properties of the expression, using trusted column ranges.
///
/// # Parameters
///
/// - `expr`: A reference to the source expression (`Arc<dyn PhysicalExpr>`) for
///   which ordering properties need to be determined.
/// - `dependencies`: A reference to `Dependencies`, containing sort expressions
///   referred to by `expr`.
/// - `schema``: A reference to the schema which the `expr` columns refer.
///
/// # Returns
///
/// A `SortProperties` indicating the ordering information of the given expression.
fn get_expr_properties(
    expr: &Arc<dyn PhysicalExpr>,
    dependencies: &Dependencies,
    schema: &SchemaRef,
    column_ranges: &ColumnRangeCache,
) -> Result<ExprProperties> {
    if let Some(column_order) = dependencies.iter().find(|&order| expr.eq(&order.expr)) {
        // If exact match is found, return its ordering. This is a base case
        // of the recursion: the expression is treated as an atomic ordered
        // input from here on, so `strictly_order_preserving` states only that
        // it is a one-to-one mapping *of itself* (the identity), which holds
        // for any expression. It makes no claim about the expression being
        // one-to-one in its own inputs (e.g. `floor(x)` as a sort key), and
        // it does not need to: parent expressions are substituted for this
        // sort key, so their strictness only has to be relative to it.
        let range = if expr.is::<Column>() || column_ranges.bounds.is_none() {
            column_ranges.range(expr, schema)?
        } else {
            // Ordering is already known; infer bounds without matching dependencies.
            let range = get_expr_properties(
                expr,
                &Dependencies::default(),
                schema,
                column_ranges,
            )
            .map(|properties| properties.range)
            .ok();
            let data_type = expr.data_type(schema)?;
            match range {
                Some(range) if range.data_type() == data_type => range,
                _ => Interval::make_unbounded(&data_type)?,
            }
        };
        Ok(ExprProperties {
            sort_properties: SortProperties::Ordered(column_order.options),
            range,
            preserves_lex_ordering: false,
            strictly_order_preserving: true,
        })
    } else if expr.downcast_ref::<Column>().is_some() {
        Ok(ExprProperties {
            sort_properties: SortProperties::Unordered,
            range: column_ranges.range(expr, schema)?,
            preserves_lex_ordering: false,
            // A base case of the recursion: a column is the identity mapping
            // of itself, which is trivially one-to-one.
            strictly_order_preserving: true,
        })
    } else if let Some(literal) = expr.downcast_ref::<Literal>() {
        Ok(ExprProperties {
            sort_properties: SortProperties::Singleton,
            range: literal.value().into(),
            preserves_lex_ordering: true,
            // Vacuously true: a literal has no ordered inputs.
            strictly_order_preserving: true,
        })
    } else {
        // Find orderings of its children
        let child_states = expr
            .children()
            .iter()
            .map(|child| get_expr_properties(child, dependencies, schema, column_ranges))
            .collect::<Result<Vec<_>>>()?;
        // Calculate expression ordering using ordering of its children.
        expr.get_properties(&child_states)
    }
}

fn column_range(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
    column_ranges: Option<&ColumnRanges>,
) -> Result<Interval> {
    let data_type = expr.data_type(schema)?;
    if let Some(column) = expr.downcast_ref::<Column>()
        && let Some(range) = column_ranges.and_then(|ranges| ranges.get(&column.index()))
        && range.data_type() == data_type
    {
        return Ok(range.clone());
    }
    Interval::make_unbounded(&data_type)
}

fn integer_range(
    data_type: &DataType,
    statistics: &ColumnStatistics,
) -> Option<Interval> {
    if data_type.is_integer()
        && let (Precision::Exact(min), Precision::Exact(max)) =
            (&statistics.min_value, &statistics.max_value)
        && !min.is_null()
        && !max.is_null()
        && &min.data_type() == data_type
        && &max.data_type() == data_type
        && min <= max
    {
        return Interval::try_new(min.clone(), max.clone()).ok();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::equivalence::tests::create_test_params;
    use crate::expressions::{BinaryExpr, col, lit};

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::ScalarValue;
    use datafusion_expr::Operator;

    #[test]
    fn test_ordering_satisfy_with_column_statistics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let a = col("a", &schema)?;
        let ordering = [PhysicalSortExpr::new_default(Arc::clone(&a))];
        let properties = EquivalenceProperties::new_with_orderings(schema, [ordering]);
        let required = [PhysicalSortExpr::new_default(Arc::new(BinaryExpr::new(
            a,
            Operator::Plus,
            lit(1_i64),
        )))];

        let exact = |value: i64| Precision::Exact(ScalarValue::from(value));
        let inexact = |value: i64| Precision::Inexact(ScalarValue::from(value));
        let null = Precision::Exact(ScalarValue::Int64(None));
        for (case, min_value, max_value, expected) in [
            ("exact extrema", exact(1), exact(3), true),
            ("inexact min", inexact(1), exact(3), false),
            ("inexact max", exact(1), inexact(3), false),
            ("missing min", Precision::Absent, exact(3), false),
            ("missing max", exact(1), Precision::Absent, false),
            ("null min", null.clone(), exact(3), false),
            ("null max", exact(1), null, false),
            ("reversed extrema", exact(3), exact(1), false),
            (
                "wrong min type",
                Precision::Exact(ScalarValue::from(1_i32)),
                exact(3),
                false,
            ),
            (
                "wrong max type",
                exact(1),
                Precision::Exact(ScalarValue::from(3_i32)),
                false,
            ),
        ] {
            let statistics = ColumnStatistics {
                min_value,
                max_value,
                null_count: Precision::Exact(1),
                ..ColumnStatistics::new_unknown()
            };
            let properties = properties.clone().with_column_statistics(&[statistics]);
            assert_eq!(
                properties.ordering_satisfy(required.clone())?,
                expected,
                "{case}"
            );
        }
        Ok(())
    }

    /// Renames `a`, `b`, `c` and `d` so the projection is non-trivial while
    /// still carrying every ordering and the `a = c` class across.
    fn renaming_mapping(
        schema: &SchemaRef,
        output_schema: &SchemaRef,
    ) -> Result<ProjectionMapping> {
        [
            ("a", "a1", 0),
            ("b", "b1", 1),
            ("c", "c1", 2),
            ("d", "d1", 3),
        ]
        .into_iter()
        .map(|(source, target, index)| {
            Ok((
                col(source, schema)?,
                vec![(col(target, output_schema)?, index)].into(),
            ))
        })
        .collect::<Result<Vec<_>>>()
        .map(|entries| entries.into_iter().collect())
    }

    fn renamed_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("b1", DataType::Int32, true),
            Field::new("c1", DataType::Int32, true),
            Field::new("d1", DataType::Int32, true),
        ]))
    }

    #[test]
    fn test_facts_spell_out_null_placement_and_skip_literals() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
        ]));
        let col_a = col("a", &schema)?;
        let col_b = col("b", &schema)?;
        let col_c = col("c", &schema)?;
        let col_d = col("d", &schema)?;
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&schema));
        assert!(eq_properties.facts().is_empty());
        assert_eq!(eq_properties.to_string(), "none");

        eq_properties.add_ordering([
            PhysicalSortExpr::new(
                Arc::clone(&col_a),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            ),
            PhysicalSortExpr::new(
                Arc::clone(&col_b),
                SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            ),
        ]);
        eq_properties.add_equal_conditions(Arc::clone(&col_a), Arc::clone(&col_c))?;
        eq_properties.add_constants([
            ConstExpr::from(Arc::clone(&col_d)),
            ConstExpr::from(lit(5i32)),
        ])?;
        assert_eq!(
            eq_properties.to_string(),
            "order: [a@0 ASC NULLS FIRST, b@1 DESC NULLS LAST]; equal: {a@0, c@2}; constant: d@3 (one value per partition)"
        );
        Ok(())
    }

    #[test]
    fn test_project_reusing_matches_project() -> Result<()> {
        let (schema, eq_properties) = create_test_params()?;
        let output_schema = renamed_schema();
        let mapping = renaming_mapping(&schema, &output_schema)?;

        let baseline = eq_properties.project(&mapping, Arc::clone(&output_schema));

        // Reusing the projection of an identical group must reproduce it exactly.
        let (reused, hits) = eq_group_reuse_probe::count(|| {
            eq_properties.project_reusing(
                &mapping,
                Arc::clone(&output_schema),
                &eq_properties,
                &baseline,
            )
        });
        assert_eq!(
            hits, 1,
            "the reuse path was not taken, so this compares nothing"
        );

        // Guard against a vacuous comparison.
        assert!(
            !baseline.eq_group().is_empty(),
            "the projection dropped the equivalence class, nothing is being tested"
        );
        assert!(
            !baseline.oeq_class().is_empty(),
            "the projection dropped every ordering, nothing is being tested"
        );

        assert!(
            baseline.eq_group().has_same_classes(reused.eq_group()),
            "equivalence group"
        );
        assert_eq!(baseline.oeq_class(), reused.oeq_class(), "orderings");
        assert_eq!(baseline.constraints(), reused.constraints(), "constraints");
        assert_eq!(baseline.schema(), reused.schema(), "schema");

        Ok(())
    }

    #[test]
    fn test_project_reusing_falls_back_when_the_group_moved() -> Result<()> {
        // A `previous` whose group differs must not have its projection carried
        // over. There is no precondition to violate here: the fallback is what
        // keeps a mismatched pair from producing properties that disagree with
        // the projection.
        let (schema, eq_properties) = create_test_params()?;
        let output_schema = renamed_schema();
        let mapping = renaming_mapping(&schema, &output_schema)?;

        let baseline = eq_properties.project(&mapping, Arc::clone(&output_schema));
        let unrelated = EquivalenceProperties::new(Arc::clone(&schema));
        assert!(
            !eq_properties
                .eq_group()
                .has_same_classes(unrelated.eq_group()),
            "the two groups were meant to differ"
        );

        let (recomputed, hits) = eq_group_reuse_probe::count(|| {
            eq_properties.project_reusing(
                &mapping,
                Arc::clone(&output_schema),
                &unrelated,
                &baseline,
            )
        });
        assert_eq!(hits, 0, "a mismatched group was carried over anyway");

        // Falling back must land on exactly what `project` would have produced.
        assert!(
            baseline.eq_group().has_same_classes(recomputed.eq_group()),
            "equivalence group"
        );
        assert_eq!(baseline.oeq_class(), recomputed.oeq_class(), "orderings");

        Ok(())
    }
}
