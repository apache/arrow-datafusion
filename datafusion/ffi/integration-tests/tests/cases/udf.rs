// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod tests {
    use arrow::array::{Array, AsArray, record_batch};
    use arrow::datatypes::DataType;
    use arrow_schema::SortOptions;
    use datafusion::common::assert_contains;
    use datafusion::common::config::ConfigOptions;
    use datafusion::error::Result;
    use datafusion::logical_expr::{ExpressionPlacement, ScalarUDF, ScalarUDFImpl};
    use datafusion::prelude::{SessionContext, col};
    use datafusion_execution::config::SessionConfig;
    use datafusion_expr::interval_arithmetic::Interval;
    use datafusion_expr::lit;
    use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
    use datafusion_ffi::tests::create_record_batch;
    use datafusion_ffi::tests::utils::get_module;
    use std::sync::Arc;

    /// This test validates that we can load an external module and use a scalar
    /// udf defined in it via the foreign function interface. In this case we are
    /// using the abs() function as our scalar UDF.
    #[tokio::test]
    async fn test_scalar_udf() -> Result<()> {
        let module = get_module()?;

        let ffi_abs_func = (module.create_scalar_udf)();
        let foreign_abs_func: Arc<dyn ScalarUDFImpl> = (&ffi_abs_func).into();

        let udf = ScalarUDF::new_from_shared_impl(foreign_abs_func);

        let ctx = SessionContext::default();
        let df = ctx.read_batch(create_record_batch(-5, 5))?;

        let df = df
            .with_column("abs_a", udf.call(vec![col("a")]))?
            .with_column("abs_b", udf.call(vec![col("b")]))?;

        let result = df.collect().await?;

        let expected = record_batch!(
            ("a", Int32, vec![-5, -4, -3, -2, -1]),
            ("b", Float64, vec![-5., -4., -3., -2., -1.]),
            ("abs_a", Int32, vec![5, 4, 3, 2, 1]),
            ("abs_b", Float64, vec![5., 4., 3., 2., 1.])
        )?;

        assert_eq!(result.len(), 1);
        assert_eq!(result[0], expected);

        Ok(())
    }

    /// This test validates nullary input UDFs
    #[tokio::test]
    async fn test_nullary_scalar_udf() -> Result<()> {
        let module = get_module()?;

        let ffi_abs_func = (module.create_nullary_udf)();
        let foreign_abs_func: Arc<dyn ScalarUDFImpl> = (&ffi_abs_func).into();

        let udf = ScalarUDF::new_from_shared_impl(foreign_abs_func);

        let ctx = SessionContext::default();
        let df = ctx.read_batch(create_record_batch(-5, 5))?;

        let df = df.with_column("time_now", udf.call(vec![]))?;

        let result = df.collect().await?;

        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].column_by_name("time_now").unwrap().data_type(),
            &DataType::Float64
        );

        Ok(())
    }

    /// Checks planning-property overrides across the FFI boundary.
    #[tokio::test]
    async fn test_scalar_udf_placement() -> Result<()> {
        let module = get_module()?;

        let ffi_placement_func = (module.create_placement_udf)();
        let foreign_func: Arc<dyn ScalarUDFImpl> = (&ffi_placement_func).into();

        // The override pushes to the leaves only for (Column, Literal), so these
        // also check the arguments cross the boundary in order.
        assert_eq!(
            foreign_func
                .placement(&[ExpressionPlacement::Column, ExpressionPlacement::Literal]),
            ExpressionPlacement::MoveTowardsLeafNodes
        );
        assert_eq!(
            foreign_func
                .placement(&[ExpressionPlacement::Literal, ExpressionPlacement::Column]),
            ExpressionPlacement::KeepInPlace
        );

        let preserves = ExprProperties::new_unknown().with_preserves_lex_ordering(true);
        let does_not_preserve = ExprProperties::new_unknown();

        assert!(foreign_func.preserves_lex_ordering(std::slice::from_ref(&preserves))?);
        assert!(!foreign_func.preserves_lex_ordering(&[preserves, does_not_preserve])?);

        let ascending = ExprProperties::new_unknown()
            .with_order(SortProperties::Ordered(SortOptions {
                descending: false,
                nulls_first: true,
            }))
            .with_preserves_lex_ordering(true);
        assert_eq!(
            foreign_func.output_ordering(&[ascending])?,
            SortProperties::Ordered(SortOptions {
                descending: true,
                nulls_first: true,
            })
        );
        let err = foreign_func.output_ordering(&[]).unwrap_err();
        assert_contains!(
            err.to_string(),
            "output_ordering requires exactly one input"
        );

        let parent = Interval::make(Some(2_i64), Some(8_i64))?;
        let input_a = Interval::make(Some(0_i64), Some(5_i64))?;
        let input_b = Interval::make(Some(4_i64), Some(10_i64))?;
        let expected_a = Interval::make(Some(2_i64), Some(5_i64))?;
        let expected_b = Interval::make(Some(4_i64), Some(8_i64))?;

        assert_eq!(
            foreign_func.propagate_constraints(&parent, &[&input_a, &input_b])?,
            Some(vec![expected_a, expected_b])
        );

        let upper_only = Interval::make(None, Some(8_i64))?;
        let lower_only = Interval::make(Some(2_i64), None)?;
        assert_eq!(
            foreign_func.propagate_constraints(&upper_only, &[&lower_only])?,
            Some(vec![parent.clone()])
        );

        let disjoint_parent = Interval::make(Some(10_i64), Some(20_i64))?;
        assert_eq!(
            foreign_func.propagate_constraints(&disjoint_parent, &[&input_a])?,
            None
        );
        assert!(foreign_func.propagate_constraints(&parent, &[]).is_err());

        let ffi_abs_func = (module.create_scalar_udf)();
        let foreign_abs_func: Arc<dyn ScalarUDFImpl> = (&ffi_abs_func).into();
        assert_eq!(
            foreign_abs_func.propagate_constraints(&parent, &[&input_a])?,
            Some(vec![])
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_config_on_scalar_udf() -> Result<()> {
        let module = get_module()?;

        let ffi_udf = (module.create_timezone_udf)();
        let foreign_udf: Arc<dyn ScalarUDFImpl> = (&ffi_udf).into();

        let udf = ScalarUDF::new_from_shared_impl(foreign_udf);

        let ctx = SessionContext::default();

        let df = ctx
            .read_empty()?
            .select(vec![udf.call(vec![lit("a")]).alias("a")])?;

        let result = df.collect().await?;
        assert!(result[0].column(0).as_string::<i32>().is_null(0));

        let mut config = SessionConfig::new();
        config.options_mut().execution.time_zone =
            Some("Australia/Sydney".parse().unwrap());

        let ctx = SessionContext::new_with_config(config);

        let df = ctx
            .read_empty()?
            .select(vec![udf.call(vec![lit("a")]).alias("a")])?;

        let result = df.collect().await?;

        assert_eq!(result.len(), 1);
        assert!(!result[0].column(0).as_string::<i32>().is_null(0));
        let result = result[0].column(0).as_string::<i32>().value(0);
        assert_eq!(result, "Australia/Sydney");

        Ok(())
    }

    /// Validates that a provider's `with_updated_config` override survives the
    /// FFI boundary (the trait default returns `None`).
    #[test]
    fn test_with_updated_config_on_scalar_udf() -> Result<()> {
        let module = get_module()?;

        let ffi_udf = (module.create_timezone_udf)();
        let foreign_udf: Arc<dyn ScalarUDFImpl> = (&ffi_udf).into();

        assert!(
            foreign_udf
                .with_updated_config(&ConfigOptions::default())
                .is_none()
        );

        let mut options = ConfigOptions::default();
        options.execution.time_zone = Some("Australia/Sydney".parse().unwrap());

        let updated = foreign_udf
            .with_updated_config(&options)
            .expect("provider should return an updated UDF");
        assert_eq!(updated.name(), "TimeZoneUDF");

        Ok(())
    }
}
