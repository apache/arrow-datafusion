// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use super::EquivalenceProperties;
use crate::equivalence::ordering::is_partial_const;
use crate::expressions::{Column, Literal};
use crate::{LexOrdering, PhysicalExpr, PhysicalSortExpr};

use arrow::compute::SortOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{HashSet, Result};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_physical_expr_common::physical_expr::with_new_children_if_necessary;
use datafusion_physical_expr_common::sort_expr::options_compatible;
use datafusion_physical_expr_common::tree_node::ExprContext;

use itertools::Itertools;

/// The state of a walk along a required ordering (a sequence of sort keys).
///
/// [`EquivalenceProperties`] uses a `SortKeyWalk` to decide if a set of
/// orderings satisfies a requirement. See [Checking whether a requirement is
/// satisfied] for more details.
///
/// # Intuition and Definitions
///
/// An ordering `[x, y, z]` can be thought of as a chain of claims about the
/// rows: they are sorted by `x`; among rows with equal `x`, sorted by `y`;
/// among rows with equal `x` and `y`, sorted by `z`.
///
/// ## Pinning and Fixed Expressions
///
/// During a walk, the code scans the ordering requirement left to right. When
/// it finds key `k` satisfied, it *pins* `k`, meaning that `k` is effectively a
/// constant across the remaining ordering requirement.
///
/// An expression is *fixed* if it has one value for all rows that tie on the
/// currently pinned expressions: it is a literal, a constant, pinned, a leaf
/// that reports itself as a singleton (e.g. an uncorrelated scalar subquery),
/// or not volatile and computed only from fixed expressions (e.g. `a + 1`
/// once `a` is pinned).
///
/// ## Heads
///
/// The *head* of an ordering is its first expression that is not fixed: the
/// claim that still holds among the rows that tie on the pinned expressions.
/// Each pin moves every head past the expressions that are now fixed. An
/// ordering whose expressions are all fixed has no head and is used up.
///
/// For example, if we have data ordered by `[a, b]` as well as `[c]`, and we
/// walk the requirement `[a, c]`, pinning `a` after the first step results in:
///
/// | Step | Requirement Key | Pinned | Head `[a, b]` | Head `[c]` | Outcome   |
/// |------|-----------------|--------|---------------|------------|-----------|
/// | 1    | a               | {}     | a             | c          | pin a     |
/// | 2    | c               | {a}    | b             | c          | satisfied |
///
/// It may be confusing that the head of `[c]` does not advance. The intuition
/// is that `[c]` still promises the data is sorted by `c` for all equal values
/// of `a`. This is true because the data was entirely sorted by `[c]` to begin
/// with, and pinning `a` does not change the order of the rows that tie on `a`,
/// as illustrated in this example:
///
/// ```text
/// ┌───┬───┬───┐
/// │ a │ b │ c │
/// ├───┼───┼───┤
/// │ 1 │ 1 │ 2 │
/// │ 1 │ 3 │ 5 │
/// │ 2 │ 1 │ 7 │
/// │ 2 │ 2 │ 9 │
/// └───┴───┴───┘
/// ```
///
/// # Example: Walking a Requirement
///
/// * Orderings: `[a ASC, b ASC, c ASC]` and `[d ASC]`
/// * Requirement: `[a ASC, b ASC]`
///
/// | Step | Requirement Key | Pinned | Head `[a, b, c]` | Head `[d]` | Outcome   |
/// |------|-----------------|--------|------------------|------------|-----------|
/// | 1    | a               | {}     | a                | d          | pin a     |
/// | 2    | b               | {a}    | b                | d          | satisfied |
///
/// This requirement is satisfied (intuitively, because it is a prefix of the
/// first ordering). The second ordering plays no part.
///
/// * Orderings: `[a ASC, b ASC]` and `[b ASC, c ASC]`
/// * Requirement: `[a ASC, b ASC, c ASC]`
///
/// | Step | Requirement Key | Pinned | Head `[a, b]` | Head `[b, c]` | Outcome   |
/// |------|-----------------|--------|---------------|---------------|-----------|
/// | 1    | a               | {}     | a             | b             | pin a     |
/// | 2    | b               | {a}    | b             | b             | pin b     |
/// | 3    | c               | {a, b} | -             | c             | satisfied |
///
/// Note that after step 2, `[a, b]` is used up, as both of its expressions are
/// pinned. Among the rows that tie on `a` and `b`, the second ordering says the
/// rows are sorted by `c`, which satisfies the third key.
///
/// * Orderings: `[a ASC, c ASC]` and `[c ASC, b ASC]`
/// * Requirement: `[a ASC, b ASC, c ASC]`
///
/// | Step | Requirement Key | Pinned | Head `[a, c]` | Head `[c, b]` | Outcome     |
/// |------|-----------------|--------|---------------|---------------|-------------|
/// | 1    | a               | {}     | a             | c             | pin a       |
/// | 2    | b               | {a}    | c             | c             | unsatisfied |
///
/// After pinning `a`, both orderings are headed by `c`. Since nothing says the
/// rows that tie on `a` are sorted by `b`, the walk stops and reports that the
/// requirement is not satisfied.
///
/// * Orderings: `[a ASC, b ASC]` and `[a ASC, c ASC]`
/// * Requirement: `[a ASC, c ASC]`
///
/// | Step | Requirement Key | Pinned | Head `[a, b]` | Head `[a, c]` | Outcome   |
/// |------|-----------------|--------|---------------|---------------|-----------|
/// | 1    | a               | {}     | a             | a             | pin a     |
/// | 2    | c               | {a}    | b             | c             | satisfied |
///
/// [Checking whether a requirement is satisfied]: EquivalenceProperties#checking-whether-a-requirement-is-satisfied
pub(super) struct SortKeyWalk<'a> {
    props: &'a EquivalenceProperties,
    /// Pinned expressions.
    pinned: HashSet<Arc<dyn PhysicalExpr>>,
    /// Orderings that hold among the rows that tie on the pinned expressions,
    /// found by [`EquivalenceProperties::implied_ordering`] as the walk goes.
    implied: Vec<LexOrdering>,
    /// The position of the head of each ordering. Empty until a head moves, so
    /// that a walk that moves no head allocates nothing; until then every head
    /// is at index 0.
    ///
    /// `head_idxs[i]` tracks the position in the `LexOrdering` at index `i`,
    /// as returned by [`Self::ordering`].
    ///
    /// The ordering at index `i` is:
    ///  * `self.props.oeq_cache.normal_cls[i]` if `i` is less than
    ///    `self.props.oeq_cache.normal_cls.len()`,
    ///  * `self.implied[i - self.props.oeq_cache.normal_cls.len()]` otherwise.
    ///
    /// The value is either an index into that ordering's sort expressions, or
    /// its length when the ordering is used up.
    head_idxs: Vec<usize>,
}

impl<'a> SortKeyWalk<'a> {
    pub(super) fn new(props: &'a EquivalenceProperties) -> Self {
        let mut walk = Self {
            props,
            pinned: HashSet::new(),
            implied: vec![],
            head_idxs: vec![],
        };
        // A normal ordering keeps a constant whose value differs between
        // partitions (see `EquivalenceGroup::normalize_sort_exprs`), and such
        // a constant may lead it. Within a partition it has one value, so it
        // is fixed and the head is the first expression after it.
        let normal = &props.oeq_cache.normal_cls;
        if normal
            .iter()
            .any(|ordering| walk.is_fixed(&ordering[0].expr))
        {
            walk.head_idxs = normal
                .iter()
                .map(|ordering| walk.skip_fixed(ordering, 0))
                .collect();
        }
        walk
    }

    /// Returns how many leading keys (in [normal form]) the existing orderings
    /// satisfy, pinning each satisfied key for the keys after it. A key
    /// without sort options only needs to be ordered in some direction.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    pub(super) fn sorted_prefix_len<'k>(
        mut self,
        keys: impl ExactSizeIterator<Item = (&'k Arc<dyn PhysicalExpr>, Option<SortOptions>)>,
    ) -> Result<usize> {
        let schema = self.props.schema();
        let len = keys.len();
        for (idx, (expr, options)) in keys.enumerate() {
            let satisfy = match self.expr_properties(Arc::clone(expr)).sort_properties {
                SortProperties::Ordered(existing) => options.is_none_or(|options| {
                    let nullable = expr.nullable(schema).unwrap_or(true);
                    // `existing` comes from the first head that `expr` (or,
                    // for a computed `expr`, its arguments) matches; another
                    // head may be `expr` itself in the required direction.
                    options_compatible(&existing, &options, nullable)
                        || self.heads().any(|head| {
                            options_compatible(&head.options, &options, nullable)
                                && head.expr.eq(expr)
                        })
                }),
                // Singleton expressions satisfy any ordering.
                SortProperties::Singleton => true,
                SortProperties::Unordered => false,
            };
            if !satisfy {
                return Ok(idx);
            }
            if idx + 1 < len {
                self.pin_key(Arc::clone(expr))?;
            }
        }
        Ok(len)
    }

    /// Pins a satisfied sort key, and the sub-expressions it pins down: if an
    /// expression is strictly order-preserving, equal outputs imply equal
    /// values of its ordered children, so within a tie group of the key those
    /// children have one value as well. For example, if data is sorted by
    /// `[a, b]`, the requirement `[CAST(a AS BIGINT) ASC, b ASC]` is
    /// satisfied: `a` has one value within each group of equal
    /// `CAST(a AS BIGINT)` values, and hence `b` is sorted within each such
    /// group.
    fn pin_key(&mut self, key: Arc<dyn PhysicalExpr>) -> Result<()> {
        let mut stack = vec![key];
        let mut visited = HashSet::new();
        while let Some(expr) = stack.pop() {
            if let Some(class) = self.props.eq_group.get_equivalence_class(&expr) {
                for equivalent in class.iter() {
                    if !equivalent.children().is_empty()
                        && visited.insert(Arc::clone(equivalent))
                    {
                        stack.push(Arc::clone(equivalent));
                    }
                }
            }
            let properties = self.expr_properties(Arc::clone(&expr));
            if properties.strictly_order_preserving {
                for child in expr.children() {
                    let child_properties = self.expr_properties(Arc::clone(child));
                    if matches!(
                        child_properties.sort_properties,
                        SortProperties::Ordered(_)
                    ) {
                        stack.push(Arc::clone(child));
                    }
                }
            }
            self.pin(expr)?;
        }
        Ok(())
    }

    /// Pins `expr`, an expression in [normal form].
    ///
    /// See [`SortKeyWalk`] for an explanation of pinning.
    ///
    /// This method pins `expr` (and thus, by extension, all members of its
    /// equivalence class), but not its children. See [`Self::pin_key`] for
    /// more details. It then moves the head of each ordering past the
    /// expressions that are now fixed, and adds the orderings that the heads
    /// imply, until no new ordering is found.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    pub(super) fn pin(&mut self, expr: Arc<dyn PhysicalExpr>) -> Result<()> {
        match self.props.eq_group.get_equivalence_class(&expr) {
            Some(class) => self.pinned.extend(class.iter().cloned()),
            None => {
                self.pinned.insert(expr);
            }
        }
        let ordering_count = self.props.oeq_cache.normal_cls.len() + self.implied.len();
        self.head_idxs.resize(ordering_count, 0);
        // Pins do not change below, so after the first round only the
        // orderings found in the previous round can imply new ones.
        let mut first = 0;
        loop {
            let count = self.head_idxs.len();
            let mut found = vec![];
            for idx in first..count {
                let ordering = self.ordering(idx);
                let head_idx = self.skip_fixed(ordering, self.head_idxs[idx]);
                if let Some(head) = ordering.get(head_idx) {
                    let rest = ordering[head_idx + 1..]
                        .iter()
                        .filter(|sort_expr| !self.is_fixed(&sort_expr.expr));
                    found.extend(self.props.implied_ordering(head, rest)?);
                }
                self.head_idxs[idx] = head_idx;
            }
            for ordering in found.into_iter().filter_map(LexOrdering::new) {
                let known =
                    (0..self.head_idxs.len()).any(|idx| *self.ordering(idx) == ordering);
                if !known {
                    self.implied.push(ordering);
                    self.head_idxs.push(0);
                }
            }
            // No new ordering:
            if self.head_idxs.len() == count {
                return Ok(());
            }
            first = count;
        }
    }

    /// Returns the properties of `expr` among the rows that tie on the
    /// pinned expressions.
    pub(super) fn expr_properties(&self, expr: Arc<dyn PhysicalExpr>) -> ExprProperties {
        let class = self.props.eq_group.get_equivalence_class(&expr);
        let mut properties = self.expr_properties_from_tree(expr);
        if properties.sort_properties != SortProperties::Unordered {
            return properties;
        }
        if let Some(class) = class {
            for equivalent in class.iter() {
                let equivalent_properties =
                    self.expr_properties_from_tree(Arc::clone(equivalent));
                if equivalent_properties.sort_properties != SortProperties::Unordered {
                    properties.sort_properties = equivalent_properties.sort_properties;
                    return properties;
                }
            }
        }
        properties
    }

    fn expr_properties_from_tree(&self, expr: Arc<dyn PhysicalExpr>) -> ExprProperties {
        unknown_walk_node(expr)
            .transform_up(|node| self.update_properties(node))
            .data()
            .map(|node| node.data.properties)
            .unwrap_or_else(|_| ExprProperties::new_unknown())
    }

    /// Calculates the properties of a given [`WalkNode`], whose children are
    /// already done.
    ///
    /// - An intermediate node takes its order and range from its children,
    ///   through [`PhysicalExpr::get_properties`]. A `Literal` leaf is a
    ///   singleton with a point range. A `Column` leaf is unordered, with an
    ///   unbounded range of its data type.
    /// - Then, whatever its children said: a node that is fixed or partially
    ///   constant is a singleton, and a node that heads an ordering is ordered
    ///   like the first ordering it heads.
    fn update_properties(&self, mut node: WalkNode) -> Result<Transformed<WalkNode>> {
        // First, try to gather the information from the children:
        let properties = &mut node.data.properties;
        if !node.expr.children().is_empty() {
            // We have an intermediate (non-leaf) node, account for its children:
            let children_props = node
                .children
                .iter()
                .map(|c| c.data.properties.clone())
                .collect_vec();
            // Properties that cannot be derived from the children, for example
            // of a function whose input may be outside its domain, are
            // unknown. The ordering of the node itself can still be known, so
            // do not fail here, and keep the type of its range so that parents
            // can derive from it.
            *properties = node.expr.get_properties(&children_props).or_else(|_| {
                Interval::make_unbounded(&node.expr.data_type(self.props.schema())?)
                    .map(|range| ExprProperties::new_unknown().with_range(range))
            })?;
        } else if node.expr.is::<Literal>() {
            // We have a Literal, which is one of the two possible leaf node types:
            *properties = node.expr.get_properties(&[])?;
        } else if node.expr.is::<Column>() {
            // We have a Column, which is the other possible leaf node type:
            properties.range =
                Interval::make_unbounded(&node.expr.data_type(self.props.schema())?)?;
            // A column is the identity mapping of itself, which is trivially
            // strict:
            properties.strictly_order_preserving = true;
        }
        // Now, check what we know about orderings. A window aggregate over a
        // whole window partition, such as `SUM(x) OVER (PARTITION BY k)`, adds
        // `[k, w]` in all four directions of `w` (see `EquivalenceProperties`
        // documentation for more details). Once `k` is pinned, `w` heads
        // orderings in opposite directions, so it has one value among the rows
        // that tie on `k`:
        let (normal_expr, fixed) = self.normalize_node(&node)?;
        let properties = &mut node.data.properties;
        if fixed || is_partial_const(self.heads(), &normal_expr) {
            properties.sort_properties = SortProperties::Singleton;
        } else if let Some(head) = self.heads().find(|head| head.expr.eq(&normal_expr)) {
            properties.sort_properties = SortProperties::Ordered(head.options);
        }
        node.data.normal_expr = normal_expr;
        node.data.fixed = fixed;
        Ok(Transformed::yes(node))
    }

    /// Returns the [normal form] of the expression of `node`, and whether it
    /// is fixed, from those of its children.
    ///
    /// This gives the same answer as [`EquivalenceGroup::normalize_expr`]
    /// followed by [`Self::is_fixed`]. Those go over the whole subtree and
    /// hash every sub-expression in it, so calling them at every node made
    /// the walk over a deep expression cubic in its depth.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    /// [`EquivalenceGroup::normalize_expr`]: crate::equivalence::EquivalenceGroup::normalize_expr
    fn normalize_node(&self, node: &WalkNode) -> Result<(Arc<dyn PhysicalExpr>, bool)> {
        // Like `normalize_expr`, rebuild the node on its normalized children
        // first, then replace it with its canonical form, if any:
        let expr = if node.children.is_empty() {
            Arc::clone(&node.expr)
        } else {
            let children = node
                .children
                .iter()
                .map(|child| Arc::clone(&child.data.normal_expr))
                .collect();
            with_new_children_if_necessary(Arc::clone(&node.expr), children)?
        };
        let canonical = self
            .props
            .eq_group
            .get_equivalence_class(&expr)
            .and_then(|class| class.canonical_expr());
        Ok(match canonical {
            // The children of the canonical expression are not the ones
            // above, so check it on its own:
            Some(canonical) => (Arc::clone(canonical), self.is_fixed(canonical)),
            None => {
                let fixed = self.is_fixed_with(&expr, || {
                    node.children.iter().all(|child| child.data.fixed)
                });
                (expr, fixed)
            }
        })
    }

    /// Returns the index of the head of `ordering` (see [`SortKeyWalk`]),
    /// searching from `start`, or `ordering.len()` if it has no head there.
    fn skip_fixed(&self, ordering: &LexOrdering, start: usize) -> usize {
        let mut idx = start;
        while idx < ordering.len() && self.is_fixed(&ordering[idx].expr) {
            idx += 1;
        }
        idx
    }

    /// Whether `expr` is fixed.
    ///
    /// Note that `expr` must be in [normal form].
    ///
    /// See [`SortKeyWalk`] for more details.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    fn is_fixed(&self, expr: &Arc<dyn PhysicalExpr>) -> bool {
        self.is_fixed_with(expr, || {
            expr.children()
                .into_iter()
                .all(|child| self.is_fixed(child))
        })
    }

    /// Like [`Self::is_fixed`], but asks `children_fixed` whether all the
    /// children of `expr` are fixed, when that is needed.
    fn is_fixed_with(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        children_fixed: impl FnOnce() -> bool,
    ) -> bool {
        if expr.is::<Literal>() || self.pinned.contains(expr) {
            return true;
        }
        let class = self.props.eq_group.get_equivalence_class(expr);
        if class.is_some_and(|class| class.constant.is_some()) {
            return true;
        }
        // A column that is neither pinned nor constant can have a different
        // value in each row, so it is not fixed. The leaf check below gives
        // the same answer; returning here skips it:
        if expr.is::<Column>() {
            return false;
        }
        // A volatile expression can change from row to row, even when all of
        // its inputs are fixed:
        if expr.is_volatile_node() {
            return false;
        }
        if expr.children().is_empty() {
            // A leaf that reads no column, such as an uncorrelated scalar
            // subquery, is fixed if it reports itself as a singleton:
            return expr
                .get_properties(&[])
                .is_ok_and(|props| props.sort_properties == SortProperties::Singleton);
        }
        children_fixed()
    }

    /// The ordering at `idx`: the orderings of `props` in [normal form], then
    /// `implied`.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    fn ordering(&self, idx: usize) -> &LexOrdering {
        let normal = &self.props.oeq_cache.normal_cls;
        normal
            .get(idx)
            .unwrap_or_else(|| &self.implied[idx - normal.len()])
    }

    /// The head of each ordering that has one.
    fn heads(&self) -> impl Iterator<Item = &PhysicalSortExpr> + Clone {
        let orderings = self.props.oeq_cache.normal_cls.iter().chain(&self.implied);
        orderings.enumerate().filter_map(|(idx, ordering)| {
            ordering.get(self.head_idxs.get(idx).copied().unwrap_or(0))
        })
    }
}

/// A node of the expression tree that [`SortKeyWalk::expr_properties`] goes
/// over, bottom up.
type WalkNode = ExprContext<NodeState>;

/// What the walk knows about a node of a [`WalkNode`] tree once it is done.
struct NodeState {
    /// The properties of the node among the rows that tie on the pinned
    /// expressions.
    properties: ExprProperties,
    /// The node in [normal form]. Parents are normalized from it, so that the
    /// tree is normalized once instead of once per node.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    normal_expr: Arc<dyn PhysicalExpr>,
    /// Whether `normal_expr` is fixed (see [`SortKeyWalk`]).
    fixed: bool,
}

/// A [`WalkNode`] tree for `expr`, with nothing known yet.
fn unknown_walk_node(expr: Arc<dyn PhysicalExpr>) -> WalkNode {
    let children = expr
        .children()
        .into_iter()
        .cloned()
        .map(unknown_walk_node)
        .collect();
    let state = NodeState {
        properties: ExprProperties::new_unknown(),
        normal_expr: Arc::clone(&expr),
        fixed: false,
    };
    WalkNode::new(expr, state, children)
}

#[cfg(test)]
mod tests {
    use std::fmt::{self, Display};
    use std::hash::{Hash, Hasher};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::expressions::{BinaryExpr, CastExpr, Column, col, lit};
    use crate::scalar_subquery::ScalarSubqueryExpr;
    use crate::{AcrossPartitions, ConstExpr, EquivalenceProperties};
    use crate::{PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr};

    use arrow::compute::SortOptions;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{Result, ScalarValue};
    use datafusion_expr::interval_arithmetic::Interval;
    use datafusion_expr::physical_planning_context::{
        ScalarSubqueryResults, SubqueryIndex,
    };
    use datafusion_expr::sort_properties::ExprProperties;
    use datafusion_expr::{ColumnarValue, Operator, Volatility, create_udf};

    /// With `CAST(c AS DATE) = a`, the ordering `[a, c]` implies `[c]` when
    /// `a` and `c` have the same sort options, whether the ordering or the
    /// equality comes first. Otherwise it implies nothing: with
    /// `[a DESC, c ASC]`, `c` descends across dates and ascends within one.
    #[test]
    fn implied_ordering_does_not_depend_on_call_order() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [a, c] = ["a", "c"].map(|name| col(name, &schema).unwrap());
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let all_options = [(false, false), (false, true), (true, false), (true, true)]
            .map(|(descending, nulls_first)| SortOptions::new(descending, nulls_first));

        for a_options in all_options {
            for c_options in all_options {
                let ordering = [
                    PhysicalSortExpr::new(Arc::clone(&a), a_options),
                    PhysicalSortExpr::new(Arc::clone(&c), c_options),
                ];

                let mut equality_first = EquivalenceProperties::new(Arc::clone(&schema));
                equality_first
                    .add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;
                equality_first.add_ordering(ordering.clone());

                let mut ordering_first = EquivalenceProperties::new(Arc::clone(&schema));
                ordering_first.add_ordering(ordering);
                ordering_first
                    .add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;

                let required = [PhysicalSortExpr::new(Arc::clone(&c), c_options)];
                for properties in [equality_first, ordering_first] {
                    assert_eq!(
                        properties.ordering_satisfy(required.clone())?,
                        a_options == c_options,
                        "ordering [a {a_options:?}, c {c_options:?}]"
                    );
                }
            }
        }
        Ok(())
    }

    /// A normal ordering can keep a leading per-partition constant, and the
    /// equality behind it still counts: with `k` such a constant and
    /// `CAST(c AS DATE) = a`, the ordering `[k, a, c]` implies `[c]`, whichever
    /// order the constant, the equality and the ordering are added in.
    #[test]
    fn implied_ordering_behind_a_leading_constant() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [k, a, c] = ["k", "a", "c"].map(|name| col(name, &schema).unwrap());
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let ordering =
            [&k, &a, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
        let constant = || ConstExpr::new(Arc::clone(&k), AcrossPartitions::Heterogeneous);

        let mut constant_equality_ordering =
            EquivalenceProperties::new(Arc::clone(&schema));
        constant_equality_ordering.add_constants([constant()])?;
        constant_equality_ordering
            .add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;
        constant_equality_ordering.add_ordering(ordering.clone());

        let mut constant_ordering_equality =
            EquivalenceProperties::new(Arc::clone(&schema));
        constant_ordering_equality.add_constants([constant()])?;
        constant_ordering_equality.add_ordering(ordering.clone());
        constant_ordering_equality
            .add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;

        let mut equality_ordering_constant =
            EquivalenceProperties::new(Arc::clone(&schema));
        equality_ordering_constant.add_equal_conditions(cast_c, Arc::clone(&a))?;
        equality_ordering_constant.add_ordering(ordering);
        equality_ordering_constant.add_constants([constant()])?;

        for properties in [
            constant_equality_ordering,
            constant_ordering_equality,
            equality_ordering_constant,
        ] {
            assert!(
                properties
                    .ordering_satisfy([PhysicalSortExpr::new_default(Arc::clone(&c))])?
            );
        }
        Ok(())
    }

    /// An implied ordering can imply another: with `CAST(c AS DATE) = a` and
    /// `CAST(a AS DATE64) = d`, the ordering `[d, a, c]` implies `[a, c]`,
    /// which implies `[c]`.
    #[test]
    fn implied_orderings_chain() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Date64, true),
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [d, a, c] = ["d", "a", "c"].map(|name| col(name, &schema).unwrap());
        let cast = |expr: &Arc<dyn PhysicalExpr>, data_type| {
            Arc::new(CastExpr::new_with_target_field(
                Arc::clone(expr),
                Arc::new(Field::new("cast", data_type, true)),
                None,
            )) as Arc<dyn PhysicalExpr>
        };

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_equal_conditions(Arc::clone(&a), cast(&c, DataType::Date32))?;
        properties.add_equal_conditions(cast(&a, DataType::Date64), Arc::clone(&d))?;
        properties.add_ordering(
            [&d, &a, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr))),
        );

        assert!(
            properties
                .ordering_satisfy([PhysicalSortExpr::new_default(Arc::clone(&c))])?
        );
        Ok(())
    }

    /// A key that is a function of the keys after it implies the ordering
    /// without it, after any prefix: with `CAST(c AS DATE) = a`, the ordering
    /// `[k, a, c]` implies `[k, c]`, whichever is added first. The implied
    /// ordering is stored, so it holds after `a` is gone.
    #[test]
    fn implied_ordering_after_a_prefix() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [k, a, c] = ["k", "a", "c"].map(|name| col(name, &schema).unwrap());
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let ordering =
            [&k, &a, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
        let implied =
            [&k, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));

        let mut equality_first = EquivalenceProperties::new(Arc::clone(&schema));
        equality_first.add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;
        equality_first.add_ordering(ordering.clone());

        let mut ordering_first = EquivalenceProperties::new(Arc::clone(&schema));
        ordering_first.add_ordering(ordering);
        ordering_first.add_equal_conditions(cast_c, Arc::clone(&a))?;

        for properties in [equality_first, ordering_first] {
            assert!(
                properties
                    .oeq_class()
                    .iter()
                    .any(|ordering| ordering.iter().eq(implied.iter()))
            );
        }
        Ok(())
    }

    /// A constant between a key and its arguments doesn't hide the equality:
    /// with `k` a per-partition constant and `CAST(c AS DATE) = a`, the
    /// ordering `[a, k, c]` implies `[c]`, because within a partition `k` has
    /// one value. The constant is added first, so the normal ordering keeps it.
    #[test]
    fn implied_ordering_past_a_constant_between_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [k, a, c] = ["k", "a", "c"].map(|name| col(name, &schema).unwrap());
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let ordering =
            [&a, &k, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
        let constant = || ConstExpr::new(Arc::clone(&k), AcrossPartitions::Heterogeneous);

        let mut equality_then_ordering = EquivalenceProperties::new(Arc::clone(&schema));
        equality_then_ordering.add_constants([constant()])?;
        equality_then_ordering
            .add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;
        equality_then_ordering.add_ordering(ordering.clone());

        let mut ordering_then_equality = EquivalenceProperties::new(Arc::clone(&schema));
        ordering_then_equality.add_constants([constant()])?;
        ordering_then_equality.add_ordering(ordering);
        ordering_then_equality.add_equal_conditions(cast_c, Arc::clone(&a))?;

        for properties in [equality_then_ordering, ordering_then_equality] {
            assert!(
                properties
                    .ordering_satisfy([PhysicalSortExpr::new_default(Arc::clone(&c))])?
            );
        }
        Ok(())
    }

    /// An implied ordering that cannot be derived is left out, and the given
    /// ordering is kept, whether the ordering or the equality comes first:
    /// here `c` is not in the schema, so its type is unknown.
    #[test]
    fn underivable_implied_ordering_is_skipped_in_either_order() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Date32, true)]));
        let a = col("a", &schema)?;
        let c = Arc::new(Column::new("c", 1)) as Arc<dyn PhysicalExpr>;
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;

        let ordering =
            [&a, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));

        let mut equality_first = EquivalenceProperties::new(Arc::clone(&schema));
        equality_first.add_equal_conditions(Arc::clone(&cast_c), Arc::clone(&a))?;
        equality_first.add_ordering(ordering.clone());

        let mut ordering_first = EquivalenceProperties::new(Arc::clone(&schema));
        ordering_first.add_ordering(ordering);
        ordering_first.add_equal_conditions(cast_c, Arc::clone(&a))?;

        for properties in [equality_first, ordering_first] {
            assert_eq!(properties.oeq_class().len(), 1);
        }
        Ok(())
    }

    /// A normal ordering keeps a constant whose value differs between
    /// partitions (`AcrossPartitions::Heterogeneous`), and such a constant
    /// can lead it. Within a partition the constant has one value, so it is
    /// fixed and the head is the expression after it. With `k` such a
    /// constant and ordering `[k, b]`, the requirements `[b]` and `[b, k]`
    /// hold before anything is pinned.
    /// See <https://github.com/apache/datafusion/issues/26762>.
    #[test]
    fn leading_per_partition_constant_is_not_a_head() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let [k, b] = ["k", "b"].map(|name| col(name, &schema).unwrap());

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_constants([ConstExpr::new(
            Arc::clone(&k),
            AcrossPartitions::Heterogeneous,
        )])?;
        // Added after the constant, so that `k` stays in the normal ordering:
        properties.add_ordering(
            [&k, &b].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr))),
        );

        for required in [vec![&b], vec![&b, &k], vec![&k, &b]] {
            let required = required
                .into_iter()
                .map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
            assert!(properties.ordering_satisfy(required)?);
        }
        Ok(())
    }

    /// Pinning a key can move the head of an ordering to an expression that
    /// is equal to a function of the expressions after it, which implies a
    /// new ordering. With ordering `[k, a, c]` and `CAST(c AS DATE) = a`,
    /// pinning `k` leaves `[a, c]`, which implies `[c]`, so `[k, c]` holds.
    #[test]
    fn ordering_found_after_pinning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("a", DataType::Date32, true),
            Field::new("c", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let [k, a, c] = ["k", "a", "c"].map(|name| col(name, &schema).unwrap());
        let cast_c = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&c),
            Arc::new(Field::new("c", DataType::Date32, true)),
            None,
        )) as _;

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_ordering(
            [&k, &a, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr))),
        );
        properties.add_equal_conditions(cast_c, Arc::clone(&a))?;

        let required =
            [&k, &c].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
        assert!(properties.ordering_satisfy(required)?);
        // Without `k` first, nothing is known about `c`:
        assert!(!properties.ordering_satisfy([PhysicalSortExpr::new_default(c)])?);
        Ok(())
    }

    /// An ordering found after a pin can imply another one. With ordering
    /// `[k, x, y, z]`, `x = CAST(y AS BIGINT)` and `y = CAST(z AS INT)`,
    /// pinning `k` leaves `[x, y, z]`, which implies `[y, z]`, which implies
    /// `[z]`, so `[k, z]` holds.
    #[test]
    fn chained_orderings_found_after_pinning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int32, true),
            Field::new("z", DataType::Int16, true),
        ]));
        let [k, x, y, z] = ["k", "x", "y", "z"].map(|name| col(name, &schema).unwrap());
        let cast = |expr: &Arc<dyn PhysicalExpr>, data_type| {
            Arc::new(CastExpr::new_with_target_field(
                Arc::clone(expr),
                Arc::new(Field::new("cast", data_type, true)),
                None,
            )) as Arc<dyn PhysicalExpr>
        };

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_equal_conditions(Arc::clone(&y), cast(&z, DataType::Int32))?;
        properties.add_equal_conditions(Arc::clone(&x), cast(&y, DataType::Int64))?;
        properties.add_ordering(
            [&k, &x, &y, &z].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr))),
        );

        let required =
            [&k, &z].map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr)));
        assert!(properties.ordering_satisfy(required)?);
        Ok(())
    }

    /// After pinning `k`, `a` heads three orderings, in two directions that
    /// are not opposite. The requirement `[k, a ASC NULLS FIRST]` holds by the
    /// last ordering, even though the first one heads `a` in another
    /// direction.
    #[test]
    fn any_head_in_required_direction() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("k", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
        ]));
        let [a, k, c] = ["a", "k", "c"].map(|name| col(name, &schema).unwrap());
        let sort = |expr: &Arc<dyn PhysicalExpr>, descending| {
            PhysicalSortExpr::new(
                Arc::clone(expr),
                SortOptions {
                    descending,
                    nulls_first: true,
                },
            )
        };

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_orderings([
            vec![sort(&a, true), sort(&k, false), sort(&c, false)],
            vec![sort(&k, false), sort(&a, true), sort(&c, false)],
            vec![sort(&k, false), sort(&a, false)],
        ]);

        assert!(properties.ordering_satisfy([sort(&k, false), sort(&a, false)])?);
        Ok(())
    }

    /// A window over a whole window partition, such as `SUM(..) OVER
    /// (PARTITION BY k)`, adds `[k, x]` in all four directions of `x`.
    ///
    /// Pinning `k` leaves `x`
    /// heading orderings in opposite directions, so `x` has one value, and so
    /// does `CAST(x AS BIGINT)`: `[k, CAST(x AS BIGINT)]` holds in every
    /// direction. Without the partial constant check, `x` would only be
    /// ordered in the direction of the first ordering it heads.
    #[test]
    fn partial_constant_after_pinning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("x", DataType::Int32, true),
        ]));
        let [k, x] = ["k", "x"].map(|name| col(name, &schema).unwrap());
        let cast_x = Arc::new(CastExpr::new_with_target_field(
            Arc::clone(&x),
            Arc::new(Field::new("x", DataType::Int64, true)),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let directions = [(false, false), (false, true), (true, false), (true, true)]
            .map(|(descending, nulls_first)| SortOptions {
                descending,
                nulls_first,
            });

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_orderings(directions.map(|options| {
            vec![
                PhysicalSortExpr::new_default(Arc::clone(&k)),
                PhysicalSortExpr::new(Arc::clone(&x), options),
            ]
        }));

        for options in directions {
            let required = [
                PhysicalSortExpr::new_default(Arc::clone(&k)),
                PhysicalSortExpr::new(Arc::clone(&cast_x), options),
            ];
            assert!(properties.ordering_satisfy(required)?, "{options:?}");
        }
        Ok(())
    }

    /// `find_longest_permutation` pins what it finds in [normal form].
    ///
    /// For example, with `b = c` and ordering `[a + b, d]`, finding either
    ///
    /// * `a + b`
    /// * `a + c`
    ///
    /// pins the head of the ordering (whichever of `b` or `c` the equivalence
    /// class normalizes to), so `d` is found next.
    ///
    /// [normal form]: EquivalenceProperties#normal-form
    #[test]
    fn find_longest_permutation_pins_normal_form() -> Result<()> {
        let schema = Arc::new(Schema::new(
            ["a", "b", "c", "d"]
                .map(|name| Field::new(name, DataType::Int32, true))
                .to_vec(),
        ));
        let [a, b, c, d] = ["a", "b", "c", "d"].map(|name| col(name, &schema).unwrap());
        let plus = |right: &Arc<dyn PhysicalExpr>| {
            Arc::new(BinaryExpr::new(
                Arc::clone(&a),
                Operator::Plus,
                Arc::clone(right),
            )) as Arc<dyn PhysicalExpr>
        };

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_equal_conditions(Arc::clone(&b), Arc::clone(&c))?;
        properties.add_ordering([
            PhysicalSortExpr::new_default(plus(&b)),
            PhysicalSortExpr::new_default(Arc::clone(&d)),
        ]);

        for right in [&b, &c] {
            let (_, indices) =
                properties.find_longest_permutation(&[plus(right), Arc::clone(&d)])?;
            assert_eq!(indices, vec![0, 1], "a + {right}");
        }
        Ok(())
    }

    /// A literal key is found as a singleton and does not change the
    /// properties. With `x` the constant `5` and ordering `[k, b % 5]`,
    /// `[5, k, b % 5]` is found in full. (Adding `5` as a constant, as the
    /// properties were changed before, put it in the class of `x`, so `b % 5`
    /// no longer matched the ordering.)
    #[test]
    fn find_longest_permutation_with_literal() -> Result<()> {
        let schema = Arc::new(Schema::new(
            ["x", "k", "b"]
                .map(|name| Field::new(name, DataType::Int32, true))
                .to_vec(),
        ));
        let [x, k, b] = ["x", "k", "b"].map(|name| col(name, &schema).unwrap());
        let b_mod_5 = Arc::new(BinaryExpr::new(b, Operator::Modulo, lit(5i32))) as _;

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_constants([ConstExpr::new(
            x,
            AcrossPartitions::Uniform(Some(ScalarValue::Int32(Some(5)))),
        )])?;
        properties.add_ordering([
            PhysicalSortExpr::new_default(Arc::clone(&k)),
            PhysicalSortExpr::new_default(Arc::clone(&b_mod_5)),
        ]);

        let (_, indices) =
            properties.find_longest_permutation(&[lit(5i32), k, b_mod_5])?;
        assert_eq!(indices, vec![0, 1, 2]);
        Ok(())
    }

    /// A volatile function can return a new value for every row, so it is not
    /// fixed even when its argument is pinned. An uncorrelated scalar subquery
    /// has one value everywhere, so it is fixed, and so is `a + subquery` once
    /// `a` is pinned. (A requirement drops a key that is just the subquery
    /// before the walk sees it.)
    #[test]
    fn volatile_function_and_scalar_subquery_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let a = col("a", &schema)?;
        let subquery = Arc::new(ScalarSubqueryExpr::new(
            DataType::Int32,
            true,
            SubqueryIndex::new(0),
            ScalarSubqueryResults::new(1),
        )) as Arc<dyn PhysicalExpr>;
        let call = |volatility| -> Result<Arc<dyn PhysicalExpr>> {
            let udf = Arc::new(create_udf(
                "f",
                vec![DataType::Int32],
                DataType::Int32,
                volatility,
                Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
            ));
            Ok(Arc::new(ScalarFunctionExpr::try_new(
                udf,
                vec![Arc::clone(&a)],
                &schema,
                Arc::new(ConfigOptions::new()),
            )?))
        };

        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_ordering([PhysicalSortExpr::new_default(Arc::clone(&a))]);
        let satisfied = |exprs: [&Arc<dyn PhysicalExpr>; 2]| {
            properties.ordering_satisfy(
                exprs.map(|expr| PhysicalSortExpr::new_default(Arc::clone(expr))),
            )
        };

        assert!(!satisfied([&a, &call(Volatility::Volatile)?])?);
        assert!(satisfied([&a, &call(Volatility::Stable)?])?);
        let a_plus_subquery = Arc::new(BinaryExpr::new(
            Arc::clone(&a),
            Operator::Plus,
            Arc::clone(&subquery),
        )) as Arc<dyn PhysicalExpr>;
        assert!(satisfied([&a, &a_plus_subquery])?);
        let (_, found) = properties.find_longest_permutation(&[subquery])?;
        assert_eq!(found, [0]);
        Ok(())
    }

    /// Passes its child through, and counts how often it is hashed. In
    /// `counted(a) + 1 + ... + 1`, every sub-expression on the left spine
    /// contains it, so the count is how many of those sub-expressions were
    /// hashed, e.g. to look up their equivalence class. It reports a small
    /// range, so that adding to it cannot overflow and keeps its order.
    #[derive(Debug)]
    struct Counted {
        child: Arc<dyn PhysicalExpr>,
        hashes: Arc<AtomicUsize>,
    }

    impl PartialEq for Counted {
        fn eq(&self, other: &Self) -> bool {
            self.child.eq(&other.child)
        }
    }
    impl Eq for Counted {}
    impl Hash for Counted {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.hashes.fetch_add(1, Ordering::Relaxed);
            self.child.hash(state);
        }
    }
    impl Display for Counted {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "counted({})", self.child)
        }
    }

    impl PhysicalExpr for Counted {
        fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
            self.child.data_type(input_schema)
        }
        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.child.nullable(input_schema)
        }
        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.child.evaluate(batch)
        }
        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.child]
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Counted {
                child: Arc::clone(&children[0]),
                hashes: Arc::clone(&self.hashes),
            }))
        }
        fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> {
            let range = Interval::try_new(
                ScalarValue::Int64(Some(0)),
                ScalarValue::Int64(Some(1000)),
            )?;
            Ok(children[0].clone().with_range(range))
        }
        fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{self}")
        }
    }

    /// With `s = counted(a) + 1 + ... + 1`, the walk used to normalize every
    /// node of the expression from scratch, hashing the whole spine below it
    /// once per level. That made finding the ordering of a deep expression
    /// cubic in its depth (#27763). Each sub-expression should now be hashed
    /// a bounded number of times, whether `s` turns out sorted or not.
    #[test]
    fn deep_expression_is_normalized_once() -> Result<()> {
        const DEPTH: usize = 200;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let [a, s] = ["a", "s"].map(|name| col(name, &schema).unwrap());
        let hashes = Arc::new(AtomicUsize::new(0));
        let mut deep = Arc::new(Counted {
            child: Arc::clone(&a),
            hashes: Arc::clone(&hashes),
        }) as Arc<dyn PhysicalExpr>;
        for _ in 1..DEPTH {
            deep = Arc::new(BinaryExpr::new(deep, Operator::Plus, lit(1i64)));
        }
        let mut properties = EquivalenceProperties::new(Arc::clone(&schema));
        properties.add_equal_conditions(Arc::clone(&s), deep)?;
        let sort_s = [PhysicalSortExpr::new_default(Arc::clone(&s))];

        let count_hashes =
            |properties: &EquivalenceProperties, sorted: bool| -> Result<usize> {
                hashes.store(0, Ordering::Relaxed);
                assert_eq!(properties.ordering_satisfy(sort_s.clone())?, sorted);
                Ok(hashes.load(Ordering::Relaxed))
            };
        let unsorted = count_hashes(&properties, false)?;
        // Once `a` is sorted, so is `s`:
        properties.add_ordering([PhysicalSortExpr::new_default(a)]);
        let sorted = count_hashes(&properties, true)?;

        for count in [unsorted, sorted] {
            assert!(count <= 4 * DEPTH, "hashed {count} times at depth {DEPTH}");
        }
        Ok(())
    }
}
