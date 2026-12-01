// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray};
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue};
use datafusion_physical_expr::expressions as phys_expr;
use datafusion_physical_plan::PhysicalExpr;

/// Decides which expressions of a predicate have statistics, and names the
/// statistics of each one with a target.
///
/// [`PruningPredicateBuilder`](crate::PruningPredicateBuilder) calls
/// [`Self::resolve`] while it builds a
/// [`PruningPredicate`](crate::PruningPredicate). The predicate stores each
/// target, and passes it back to the [`PruningStatisticsSource`] when it
/// prunes. So the source does not inspect expressions.
///
/// | Resolver           | Target     | Expressions with statistics |
/// |--------------------|------------|-----------------------------|
/// | [`ColumnResolver`] | [`Column`] | Columns                     |
/// | Your own           | Your own   | What `resolve` accepts      |
///
/// The builder asks about an expression before it asks about the children of
/// that expression. So the outermost resolved expression wins, and the
/// predicate does not look inside it.
///
/// A resolver decides for columns too. The predicate cannot use a comparison
/// that reads a column without a target.
pub trait StatisticsResolver {
    /// Names the statistics of one expression.
    type Target: Clone + Debug;

    /// Returns the target of `expr` if the statistics source has statistics
    /// for the values of `expr`.
    ///
    /// The statistics must describe exactly the values of `expr`. The
    /// predicate treats `expr` like a column.
    ///
    /// The builder calls this for many nodes of the predicate, so it must be
    /// cheap to reject an expression. The source may still return `None` for
    /// a target, and then nothing is pruned for it.
    fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Self::Target>;
}

impl<R: StatisticsResolver + ?Sized> StatisticsResolver for &R {
    type Target = R::Target;

    fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Self::Target> {
        (**self).resolve(expr)
    }
}

/// The default [`StatisticsResolver`]: every column has statistics, and no
/// other expression has.
///
/// The target is the [`Column`] that [`PruningStatistics`] takes. It holds
/// the name of the column, and no relation.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColumnResolver;

impl StatisticsResolver for ColumnResolver {
    type Target = Column;

    fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Column> {
        expr.downcast_ref::<phys_expr::Column>()
            .map(|column| Column::from_name(column.name()))
    }
}

/// Statistics for a set of containers (such as files, row groups or pages),
/// read by target.
///
/// A target names the statistics of one expression of a predicate. A
/// [`StatisticsResolver`] creates the targets.
///
/// This is the target based form of [`PruningStatistics`]. Every type that
/// implements [`PruningStatistics`] also implements this trait for the
/// [`Column`] target, which is the default. Implement this trait for another
/// target to provide statistics for expressions other than columns. One type
/// can implement both.
///
/// The project plans to make this trait the only one, and to deprecate
/// [`PruningStatistics`] after a long notice period. The methods for the
/// [`Column`] target have the signatures of the [`PruningStatistics`]
/// methods, so a new statistics source can implement this trait directly.
pub trait PruningStatisticsSource<T = Column> {
    /// Returns the minimum values of `target`, if known.
    ///
    /// The requirements on the values are those of
    /// [`PruningStatistics::min_values`].
    fn min_values(&self, target: &T) -> Option<ArrayRef>;

    /// Returns the maximum values of `target`, if known.
    ///
    /// The requirements on the values are those of
    /// [`PruningStatistics::max_values`].
    fn max_values(&self, target: &T) -> Option<ArrayRef>;

    /// Returns the number of containers that these statistics describe.
    ///
    /// Every returned array must have this length.
    fn num_containers(&self) -> usize;

    /// Returns the number of rows for which `target` is null, as a
    /// [`UInt64Array`](arrow::array::UInt64Array), if known.
    fn null_counts(&self, target: &T) -> Option<ArrayRef>;

    /// Returns the number of rows in each container, as a
    /// [`UInt64Array`](arrow::array::UInt64Array), if known.
    fn row_counts(&self) -> Option<ArrayRef>;

    /// Returns what is known about whether the values of `target` are in
    /// `values`.
    ///
    /// The meaning of the result is that of [`PruningStatistics::contained`].
    #[allow(clippy::allow_attributes, clippy::mutable_key_type)] // ScalarValue has interior mutability but is intentionally used as hash key
    fn contained(
        &self,
        target: &T,
        values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray>;
}

impl<S: PruningStatistics + ?Sized> PruningStatisticsSource<Column> for S {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        PruningStatistics::min_values(self, column)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        PruningStatistics::max_values(self, column)
    }

    fn num_containers(&self) -> usize {
        PruningStatistics::num_containers(self)
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        PruningStatistics::null_counts(self, column)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        PruningStatistics::row_counts(self)
    }

    fn contained(
        &self,
        column: &Column,
        values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        PruningStatistics::contained(self, column, values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PruningPredicate, PruningPredicateBuilder};
    use arrow::array::{Int32Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_expr_common::operator::Operator;

    /// Column `a` has the bounds `[1, 5]` and `[10, 20]`, and `contained`
    /// rules out the second container for every column.
    struct ColumnStats;

    impl PruningStatistics for ColumnStats {
        fn min_values(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(Int32Array::from(vec![1, 10])) as _)
        }
        fn max_values(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(Int32Array::from(vec![5, 20])) as _)
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(UInt64Array::from(vec![3, 4])) as _)
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![100, 200])))
        }
        fn contained(
            &self,
            column: &Column,
            _values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            (column.name == "a").then(|| BooleanArray::from(vec![None, Some(false)]))
        }
    }

    fn col(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(phys_expr::Column::new(name, index))
    }

    fn lit(value: i32) -> Arc<dyn PhysicalExpr> {
        phys_expr::lit(value)
    }

    fn binary(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(phys_expr::BinaryExpr::new(left, op, right))
    }

    /// The target of a sum, such as `a + b`.
    #[derive(Debug, Clone, PartialEq)]
    struct Sum;

    /// Sums have statistics. Columns have none.
    struct SumResolver;

    impl StatisticsResolver for SumResolver {
        type Target = Sum;

        fn resolve(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Sum> {
            expr.downcast_ref::<phys_expr::BinaryExpr>()
                .is_some_and(|binary| *binary.op() == Operator::Plus)
                .then_some(Sum)
        }
    }

    /// Two containers with these statistics for a sum, and with the
    /// statistics of [`ColumnStats`] for a column:
    ///
    /// | Container | min | max | Nulls | Rows | Bloom filter |
    /// |-----------|-----|-----|-------|------|--------------|
    /// | 0         | 1   | 3   | 0     | 5    | no value     |
    /// | 1         | 10  | 20  | 5     | 5    | unknown      |
    struct SumStats;

    impl PruningStatisticsSource<Sum> for SumStats {
        fn min_values(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(Int32Array::from(vec![1, 10])))
        }
        fn max_values(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(Int32Array::from(vec![3, 20])))
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![0, 5])))
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![5, 5])))
        }
        fn contained(
            &self,
            _sum: &Sum,
            _values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            Some(BooleanArray::from(vec![Some(false), None]))
        }
    }

    /// The same type is also a source for the column target.
    impl PruningStatistics for SumStats {
        fn min_values(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::min_values(&ColumnStats, column)
        }
        fn max_values(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::max_values(&ColumnStats, column)
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::null_counts(&ColumnStats, column)
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            PruningStatistics::row_counts(&ColumnStats)
        }
        fn contained(
            &self,
            column: &Column,
            values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            PruningStatistics::contained(&ColumnStats, column, values)
        }
    }

    fn sum_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
        ]))
    }

    /// `a + b`
    fn sum() -> Arc<dyn PhysicalExpr> {
        binary(col("a", 0), Operator::Plus, col("b", 1))
    }

    /// A predicate that reads the statistics of columns.
    fn column_predicate(expr: Arc<dyn PhysicalExpr>) -> PruningPredicate {
        PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .try_build(expr)
            .unwrap()
    }

    /// A predicate that reads the statistics of sums.
    fn sum_predicate(expr: Arc<dyn PhysicalExpr>) -> PruningPredicate<Sum> {
        PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .with_resolver(SumResolver)
            .try_build(expr)
            .unwrap()
    }

    #[test]
    #[expect(deprecated)]
    fn resolved_expression_reads_its_own_statistics() {
        let expr = binary(sum(), Operator::Gt, lit(5));
        let predicate = sum_predicate(Arc::clone(&expr));
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_max@0 > 5"
        );
        // Container 0 has max 3. Container 1 holds only nulls.
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, false]);
        let required = predicate.required_columns();
        assert!(required.exprs().all(|expr| expr == &sum()));
        assert_eq!(required.targets().collect::<Vec<_>>(), [&Sum; 3]);
        assert!(required.single_column().is_none());

        // By default only columns have statistics, and `a + b` is not one.
        let predicate = column_predicate(expr);
        assert!(predicate.always_true());
    }

    #[test]
    fn full_match_inverse_checks_resolved_expression_for_nulls() {
        let inverse = PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .with_resolver(SumResolver)
            .try_build_inverse(binary(sum(), Operator::Gt, lit(5)))
            .unwrap()
            .unwrap();
        // The null check reads the null count of `a + b`, not of a column.
        assert_eq!(
            inverse.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_min@0 <= 5 OR a@0 + b@1_null_count@1 > 0"
        );
        assert_eq!(
            inverse.required_columns().targets().collect::<Vec<_>>(),
            [&Sum; 3]
        );
    }

    #[test]
    fn resolved_expression_null_checks() {
        let is_null: Arc<dyn PhysicalExpr> = Arc::new(phys_expr::IsNullExpr::new(sum()));
        let predicate = sum_predicate(is_null);
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@0 > 0"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, true]);

        let is_not_null: Arc<dyn PhysicalExpr> =
            Arc::new(phys_expr::IsNotNullExpr::new(sum()));
        let predicate = sum_predicate(is_not_null);
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@0"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [true, false]);
    }

    #[test]
    fn outermost_resolved_expression_wins() {
        // `(a + b) + c` and `a + b` are both sums.
        let outer = binary(sum(), Operator::Plus, col("c", 2));
        let predicate = sum_predicate(binary(Arc::clone(&outer), Operator::Gt, lit(5)));
        assert!(
            predicate
                .required_columns()
                .exprs()
                .all(|expr| expr == &outer)
        );
    }

    #[test]
    fn rewrite_looks_inside_an_expression_that_is_not_resolved() {
        // `-(a + b) > -2` is `a + b < 2`
        let negative: Arc<dyn PhysicalExpr> =
            Arc::new(phys_expr::NegativeExpr::new(sum()));
        let predicate = sum_predicate(binary(negative, Operator::Gt, lit(-2)));
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_min@0 < 2"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [true, false]);
    }

    #[test]
    fn resolved_expression_literal_guarantee() {
        let expr = binary(
            binary(sum(), Operator::Eq, lit(2)),
            Operator::Or,
            binary(sum(), Operator::Eq, lit(15)),
        );
        let predicate = sum_predicate(expr);
        let [guarantee] = predicate.target_literal_guarantees() else {
            panic!("expected one guarantee");
        };
        assert_eq!(guarantee.target, Sum);
        assert_eq!(guarantee.expr.to_string(), "a@0 + b@1");
        assert_eq!(guarantee.literals.len(), 2);
        // The column forms have no place for an expression.
        assert!(predicate.literal_guarantees().is_empty());
        assert!(predicate.literal_columns().is_empty());
        // The bounds keep container 0 for the value 2. `contained` rules it
        // out. Container 1 holds only nulls.
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, false]);
    }

    #[test]
    fn two_statistics_expressions_in_one_comparison_are_not_prunable() {
        let other_sum = binary(col("b", 1), Operator::Plus, col("c", 2));
        assert!(sum_predicate(binary(sum(), Operator::Gt, other_sum)).always_true());
    }

    #[test]
    fn column_without_a_target_is_not_prunable() {
        // `SumResolver` gives no target to `c`. So `c` has no statistics, and
        // it is not a constant either.
        for expr in [
            binary(col("c", 2), Operator::Gt, lit(5)),
            binary(sum(), Operator::Gt, col("c", 2)),
            binary(col("c", 2), Operator::Eq, lit(5)),
            Arc::new(phys_expr::IsNullExpr::new(col("c", 2))),
        ] {
            assert!(sum_predicate(expr).always_true());
        }
    }

    #[test]
    #[allow(clippy::allow_attributes, clippy::mutable_key_type)] // ScalarValue as a set key, as in the trait
    fn blanket_impl_forwards_columns() {
        let stats: &dyn PruningStatistics = &ColumnStats;
        // The target holds the name of the column only
        let a = ColumnResolver.resolve(&col("a", 7)).unwrap();
        assert_eq!(a, Column::from_name("a"));
        let values = HashSet::from([ScalarValue::from(1)]);

        let min = PruningStatisticsSource::min_values(stats, &a).unwrap();
        assert_eq!(min.as_ref(), &Int32Array::from(vec![1, 10]));
        let max = PruningStatisticsSource::max_values(stats, &a).unwrap();
        assert_eq!(max.as_ref(), &Int32Array::from(vec![5, 20]));
        let nulls = PruningStatisticsSource::null_counts(stats, &a).unwrap();
        assert_eq!(nulls.as_ref(), &UInt64Array::from(vec![3, 4]));
        let rows = PruningStatisticsSource::row_counts(stats).unwrap();
        assert_eq!(rows.as_ref(), &UInt64Array::from(vec![100, 200]));
        assert_eq!(
            PruningStatisticsSource::contained(stats, &a, &values),
            Some(BooleanArray::from(vec![None, Some(false)]))
        );
        assert_eq!(PruningStatisticsSource::num_containers(stats), 2);
    }

    #[test]
    fn column_resolver_resolves_only_columns() {
        assert!(ColumnResolver.resolve(&sum()).is_none());
        assert!(ColumnResolver.resolve(&lit(1)).is_none());
    }

    #[test]
    fn one_source_serves_two_targets() {
        // `a > 7` reads the column statistics of `SumStats`.
        let columns = column_predicate(binary(col("a", 0), Operator::Gt, lit(7)));
        assert_eq!(columns.prune(&SumStats).unwrap(), [false, true]);
        assert_eq!(
            columns
                .prune(&ColumnStats as &dyn PruningStatistics)
                .unwrap(),
            [false, true]
        );
        // `a + b > 7` reads the sum statistics of `SumStats`.
        let sums = sum_predicate(binary(sum(), Operator::Gt, lit(7)));
        assert_eq!(sums.prune(&SumStats).unwrap(), [false, false]);
    }

    #[test]
    fn literal_guarantee_passes_the_column_target() {
        // The bounds keep the first container for `a = 3`. `contained` rules
        // out the second container.
        let predicate = column_predicate(binary(col("a", 1), Operator::Eq, lit(3)));
        let [guarantee] = predicate.target_literal_guarantees() else {
            panic!("expected one guarantee");
        };
        assert_eq!(guarantee.target, Column::from_name("a"));
        assert_eq!(predicate.prune(&ColumnStats).unwrap(), [true, false]);
    }
}
