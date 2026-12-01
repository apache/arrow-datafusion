// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::consumer::SubstraitConsumerContext;

use super::aggregate_function::validate_aggregation_phase;
use super::literal::name_struct_literals_like_first_struct_expr;
use crate::logical_plan::consumer::{
    SubstraitConsumer, from_substrait_func_args, from_substrait_rex_vec,
    from_substrait_sorts, substrait_fun_name,
};
use datafusion::common::{
    DFSchema, ScalarValue, not_impl_err, plan_datafusion_err, plan_err, substrait_err,
};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::WindowFunctionParams;
use datafusion::logical_expr::{
    Expr, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition, expr,
};
use substrait::proto::Expression;
use substrait::proto::aggregate_function::AggregationInvocation;
use substrait::proto::expression::WindowFunction;
use substrait::proto::expression::literal::LiteralType;
use substrait::proto::expression::window_function::{Bound, BoundsType};
use substrait::proto::expression::{
    Literal, RexType, window_function::bound as SubstraitBound,
    window_function::bound::Kind as BoundKind,
};

pub async fn from_window_function(
    consumer: &impl SubstraitConsumer,
    window: &WindowFunction,
    input_schema: &DFSchema,
    context: &SubstraitConsumerContext,
) -> datafusion::common::Result<Expr> {
    validate_aggregation_phase(window.phase)?;
    let Some(fn_signature) = consumer
        .get_extensions()
        .functions
        .get(&window.function_reference)
    else {
        return plan_err!(
            "Window function not found: function reference = {:?}",
            window.function_reference
        );
    };
    let fn_name = substrait_fun_name(fn_signature);

    // check udwf first, then udaf, then built-in window and aggregate functions
    let fun = if let Ok(udwf) = consumer.get_function_registry().udwf(fn_name) {
        Ok(WindowFunctionDefinition::WindowUDF(udwf))
    } else if let Ok(udaf) = consumer.get_function_registry().udaf(fn_name) {
        Ok(WindowFunctionDefinition::AggregateUDF(udaf))
    } else {
        not_impl_err!(
            "Window function {} is not supported: function anchor = {:?}",
            fn_name,
            window.function_reference
        )
    }?;

    let mut order_by =
        from_substrait_sorts(consumer, &window.sorts, input_schema, context).await?;

    let bound_units = match BoundsType::try_from(window.bounds_type).map_err(|e| {
        plan_datafusion_err!("Invalid bound type {}: {e}", window.bounds_type)
    })? {
        BoundsType::Rows => WindowFrameUnits::Rows,
        BoundsType::Range => WindowFrameUnits::Range,
        BoundsType::Unspecified => {
            // If the plan does not specify the bounds type, then we use a simple logic to determine the units
            // If there is no `ORDER BY`, then by default, the frame counts each row from the lower up to upper boundary
            // If there is `ORDER BY`, then by default, each frame is a range starting from unbounded preceding to current row
            if order_by.is_empty() {
                WindowFrameUnits::Rows
            } else {
                WindowFrameUnits::Range
            }
        }
    };
    let window_frame = datafusion::logical_expr::WindowFrame::new_bounds(
        bound_units,
        from_substrait_bound(window.lower_bound.as_deref(), true)?,
        from_substrait_bound(window.upper_bound.as_deref(), false)?,
    );

    window_frame.regularize_order_bys(&mut order_by)?;

    // Datafusion does not support aggregate functions with no arguments, so
    // we inject a dummy argument that does not affect the query, but allows
    // us to bypass this limitation.
    let mut args = if fun.name() == "count" && window.arguments.is_empty() {
        vec![Expr::Literal(ScalarValue::Int64(Some(1)), None)]
    } else {
        from_substrait_func_args(consumer, &window.arguments, input_schema, context)
            .await?
    };
    let distinct =
        match AggregationInvocation::try_from(window.invocation).map_err(|e| {
            plan_datafusion_err!(
                "Invalid window aggregation invocation {}: {e}",
                window.invocation
            )
        })? {
            AggregationInvocation::Unspecified | AggregationInvocation::All => false,
            AggregationInvocation::Distinct => true,
        };

    // a struct literal argument has generated field names; it takes those of a
    // same-shaped argument, whose type it must share (e.g. a default value)
    name_struct_literals_like_first_struct_expr(&mut args, input_schema);

    Ok(Expr::from(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args,
            partition_by: from_substrait_rex_vec(
                consumer,
                &window.partitions,
                input_schema,
                context,
            )
            .await?,
            order_by,
            window_frame,
            filter: None,
            null_treatment: None,
            distinct,
        },
    }))
}

fn from_substrait_bound(
    bound: Option<&Bound>,
    is_lower: bool,
) -> datafusion::common::Result<WindowFrameBound> {
    match bound {
        Some(b) => match &b.kind {
            Some(k) => match k {
                BoundKind::CurrentRow(SubstraitBound::CurrentRow {}) => {
                    Ok(WindowFrameBound::CurrentRow)
                }
                BoundKind::Preceding(bound) => {
                    #[expect(deprecated)]
                    let offset =
                        bound_offset(bound.offset, bound.offset_expr.as_deref())?;
                    let Some(offset) = offset else {
                        return Ok(WindowFrameBound::CurrentRow);
                    };
                    if offset <= 0 {
                        return plan_err!("Preceding bound must be positive");
                    }
                    Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(Some(
                        offset as u64,
                    ))))
                }
                BoundKind::Following(bound) => {
                    #[expect(deprecated)]
                    let offset =
                        bound_offset(bound.offset, bound.offset_expr.as_deref())?;
                    let Some(offset) = offset else {
                        return Ok(WindowFrameBound::CurrentRow);
                    };
                    if offset <= 0 {
                        return plan_err!("Following bound must be positive");
                    }
                    Ok(WindowFrameBound::Following(ScalarValue::UInt64(Some(
                        offset as u64,
                    ))))
                }
                BoundKind::Unbounded(SubstraitBound::Unbounded {}) => {
                    if is_lower {
                        Ok(WindowFrameBound::Preceding(ScalarValue::Null))
                    } else {
                        Ok(WindowFrameBound::Following(ScalarValue::Null))
                    }
                }
            },
            None => substrait_err!("WindowFunction missing Substrait Bound kind"),
        },
        None => {
            if is_lower {
                Ok(WindowFrameBound::Preceding(ScalarValue::Null))
            } else {
                Ok(WindowFrameBound::Following(ScalarValue::Null))
            }
        }
    }
}

/// Reads the distance of a window frame bound.
///
/// The specification requires a consumer to use `offset_expr` when it is set and
/// to ignore `offset`, and defines a zero `offset_expr` as equivalent to
/// CurrentRow, which `None` reports here. DataFusion frame bounds hold a
/// literal, so an expression that is not an int64 literal cannot be
/// represented.
fn bound_offset(
    offset: i64,
    offset_expr: Option<&Expression>,
) -> datafusion::common::Result<Option<i64>> {
    match offset_expr {
        Some(Expression {
            rex_type:
                Some(RexType::Literal(Literal {
                    literal_type: Some(LiteralType::I64(value)),
                    ..
                })),
        }) => Ok((*value != 0).then_some(*value)),
        Some(_) => not_impl_err!(
            "Window frame bound offsets other than int64 literals are not supported"
        ),
        None => Ok(Some(offset)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i64_literal(value: i64) -> Expression {
        Expression {
            rex_type: Some(RexType::Literal(Literal {
                literal_type: Some(LiteralType::I64(value)),
                ..Default::default()
            })),
        }
    }

    /// A zero `offset_expr` is defined as equivalent to CurrentRow, so it is
    /// read as such rather than rejected as a non-positive distance.
    #[test]
    fn zero_offset_expression_reads_as_current_row() {
        #[expect(deprecated)]
        let bound = Bound {
            kind: Some(BoundKind::Preceding(Box::new(SubstraitBound::Preceding {
                offset: 0,
                offset_expr: Some(Box::new(i64_literal(0))),
            }))),
        };
        assert_eq!(
            from_substrait_bound(Some(&bound), true).unwrap(),
            WindowFrameBound::CurrentRow
        );
    }

    /// When `offset_expr` is set the consumer must use it and ignore `offset`.
    #[test]
    fn offset_expression_wins_over_the_deprecated_offset() {
        #[expect(deprecated)]
        let bound = Bound {
            kind: Some(BoundKind::Preceding(Box::new(SubstraitBound::Preceding {
                offset: 7,
                offset_expr: Some(Box::new(i64_literal(3))),
            }))),
        };
        assert_eq!(
            from_substrait_bound(Some(&bound), true).unwrap(),
            WindowFrameBound::Preceding(ScalarValue::UInt64(Some(3)))
        );
    }

    #[test]
    fn following_offset_expression_overrides_the_legacy_distance() {
        for (distance, expected) in [
            (0, WindowFrameBound::CurrentRow),
            (3, WindowFrameBound::Following(ScalarValue::UInt64(Some(3)))),
        ] {
            #[expect(deprecated)]
            let bound = Bound {
                kind: Some(BoundKind::Following(Box::new(SubstraitBound::Following {
                    offset: 7,
                    offset_expr: Some(Box::new(i64_literal(distance))),
                }))),
            };
            assert_eq!(from_substrait_bound(Some(&bound), false).unwrap(), expected);
        }
    }

    #[test]
    fn non_int64_offset_expression_is_rejected() {
        #[expect(deprecated)]
        let bound = Bound {
            kind: Some(BoundKind::Preceding(Box::new(SubstraitBound::Preceding {
                offset: 7,
                offset_expr: Some(Box::new(Expression {
                    rex_type: Some(RexType::Literal(Literal {
                        literal_type: Some(LiteralType::I32(3)),
                        ..Default::default()
                    })),
                })),
            }))),
        };
        let error = from_substrait_bound(Some(&bound), true).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("offsets other than int64 literals")
        );
    }
}
