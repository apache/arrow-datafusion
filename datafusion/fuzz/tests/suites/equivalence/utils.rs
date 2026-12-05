// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    UInt32Array,
};
use arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take_record_batch};
use arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Schema, SchemaRef};
use datafusion_common::utils::{compare_rows, get_row_at_idx};
use datafusion_common::{Result, exec_err, internal_datafusion_err, plan_err};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_physical_expr::equivalence::{
    EquivalenceClass, ProjectionMapping, convert_to_orderings,
};
use datafusion_physical_expr::{ConstExpr, EquivalenceProperties};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_physical_plan::expressions::{CastExpr, Column, col};

use itertools::izip;
use rand::prelude::*;

/// Projects the input schema based on the given projection mapping.
pub fn output_schema(
    mapping: &ProjectionMapping,
    input_schema: &Arc<Schema>,
) -> Result<SchemaRef> {
    // Calculate output schema:
    let mut fields = vec![];
    for (source, targets) in mapping.iter() {
        let data_type = source.data_type(input_schema)?;
        let nullable = source.nullable(input_schema)?;
        for (target, _) in targets.iter() {
            let Some(column) = target.downcast_ref::<Column>() else {
                return plan_err!("Expects to have column");
            };
            fields.push(Field::new(column.name(), data_type.clone(), nullable));
        }
    }

    let output_schema = Arc::new(Schema::new_with_metadata(
        fields,
        input_schema.metadata().clone(),
    ));

    Ok(output_schema)
}

// Generate a schema which consists of 6 columns (a, b, c, d, e, f)
pub fn create_test_schema_2() -> Result<SchemaRef> {
    let a = Field::new("a", DataType::Float64, true);
    let b = Field::new("b", DataType::Float64, true);
    let c = Field::new("c", DataType::Float64, true);
    let d = Field::new("d", DataType::Float64, true);
    let e = Field::new("e", DataType::Float64, true);
    let f = Field::new("f", DataType::Float64, true);
    let schema = Arc::new(Schema::new(vec![a, b, c, d, e, f]));

    Ok(schema)
}

/// Construct a schema with random ordering
/// among column a, b, c, d
/// where
/// Column [a=f] (e.g they are aliases).
/// Column e is constant.
///
/// Columns are declared nullable only when `null_pct > 0.0`, so the schema
/// tells `ordering_satisfy` whether `nulls_first` can matter for the data.
pub fn create_random_schema(
    seed: u64,
    null_pct: f64,
) -> Result<(SchemaRef, EquivalenceProperties)> {
    let nullable = null_pct > 0.0;
    let test_schema = Arc::new(Schema::new(
        create_test_schema_2()?
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(nullable))
            .collect::<Vec<_>>(),
    ));
    let col_a = &col("a", &test_schema)?;
    let col_b = &col("b", &test_schema)?;
    let col_c = &col("c", &test_schema)?;
    let col_d = &col("d", &test_schema)?;
    let col_e = &col("e", &test_schema)?;
    let col_f = &col("f", &test_schema)?;
    let col_exprs = [col_a, col_b, col_c, col_d, col_e, col_f];

    let mut eq_properties = EquivalenceProperties::new(Arc::clone(&test_schema));
    // Define a and f are aliases
    eq_properties.add_equal_conditions(Arc::clone(col_a), Arc::clone(col_f))?;
    // Column e has constant value.
    eq_properties.add_constants([ConstExpr::from(Arc::clone(col_e))])?;

    // Randomly order columns for sorting
    let mut rng = StdRng::seed_from_u64(seed);
    let mut remaining_exprs = col_exprs[0..4].to_vec(); // only a, b, c, d are sorted

    while !remaining_exprs.is_empty() {
        let n_sort_expr = rng.random_range(1..remaining_exprs.len() + 1);
        remaining_exprs.shuffle(&mut rng);

        let ordering =
            remaining_exprs
                .drain(0..n_sort_expr)
                .map(|expr| PhysicalSortExpr {
                    expr: Arc::clone(expr),
                    options: random_sort_options(&mut rng),
                });

        eq_properties.add_ordering(ordering);
    }

    Ok((test_schema, eq_properties))
}

/// Picks the direction and NULL placement of one sort key.
pub fn random_sort_options(rng: &mut StdRng) -> SortOptions {
    SortOptions {
        descending: rng.random(),
        nulls_first: rng.random(),
    }
}

// Apply projection to the input_data, return projected equivalence properties and record batch
pub fn apply_projection(
    proj_exprs: impl IntoIterator<Item = (Arc<dyn PhysicalExpr>, String)>,
    input_data: &RecordBatch,
    input_eq_properties: &EquivalenceProperties,
) -> Result<(RecordBatch, EquivalenceProperties)> {
    let input_schema = input_data.schema();
    let projection_mapping = ProjectionMapping::try_new(proj_exprs, &input_schema)?;

    let output_schema = output_schema(&projection_mapping, &input_schema)?;
    let num_rows = input_data.num_rows();
    // Apply projection to the input record batch.
    let projected_values = projection_mapping
        .iter()
        .map(|(source, _target)| source.evaluate(input_data)?.into_array(num_rows))
        .collect::<Result<Vec<_>>>()?;
    let projected_batch = if projected_values.is_empty() {
        RecordBatch::new_empty(Arc::clone(&output_schema))
    } else {
        RecordBatch::try_new(Arc::clone(&output_schema), projected_values)?
    };

    let projected_eq = input_eq_properties.project(&projection_mapping, output_schema);
    Ok((projected_batch, projected_eq))
}

#[test]
fn add_equal_conditions_test() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Int64, true),
    ]));

    let mut eq_properties = EquivalenceProperties::new(schema);
    let col_a = Arc::new(Column::new("a", 0)) as _;
    let col_b = Arc::new(Column::new("b", 1)) as _;
    let col_c = Arc::new(Column::new("c", 2)) as _;
    let col_x = Arc::new(Column::new("x", 3)) as _;
    let col_y = Arc::new(Column::new("y", 4)) as _;

    // a and b are aliases
    eq_properties.add_equal_conditions(Arc::clone(&col_a), Arc::clone(&col_b))?;
    assert_eq!(eq_properties.eq_group().len(), 1);

    // This new entry is redundant, size shouldn't increase
    eq_properties.add_equal_conditions(Arc::clone(&col_b), Arc::clone(&col_a))?;
    assert_eq!(eq_properties.eq_group().len(), 1);
    let eq_groups = eq_properties.eq_group().iter().next().unwrap();
    assert_eq!(eq_groups.len(), 2);
    assert!(eq_groups.contains(&col_a));
    assert!(eq_groups.contains(&col_b));

    // b and c are aliases. Existing equivalence class should expand,
    // however there shouldn't be any new equivalence class
    eq_properties.add_equal_conditions(Arc::clone(&col_b), Arc::clone(&col_c))?;
    assert_eq!(eq_properties.eq_group().len(), 1);
    let eq_groups = eq_properties.eq_group().iter().next().unwrap();
    assert_eq!(eq_groups.len(), 3);
    assert!(eq_groups.contains(&col_a));
    assert!(eq_groups.contains(&col_b));
    assert!(eq_groups.contains(&col_c));

    // This is a new set of equality. Hence equivalent class count should be 2.
    eq_properties.add_equal_conditions(Arc::clone(&col_x), Arc::clone(&col_y))?;
    assert_eq!(eq_properties.eq_group().len(), 2);

    // This equality bridges distinct equality sets.
    // Hence equivalent class count should decrease from 2 to 1.
    eq_properties.add_equal_conditions(Arc::clone(&col_x), Arc::clone(&col_a))?;
    assert_eq!(eq_properties.eq_group().len(), 1);
    let eq_groups = eq_properties.eq_group().iter().next().unwrap();
    assert_eq!(eq_groups.len(), 5);
    assert!(eq_groups.contains(&col_a));
    assert!(eq_groups.contains(&col_b));
    assert!(eq_groups.contains(&col_c));
    assert!(eq_groups.contains(&col_x));
    assert!(eq_groups.contains(&col_y));

    Ok(())
}

/// Checks if the table (RecordBatch) remains unchanged when sorted according to the provided `required_ordering`.
///
/// The function works by adding a unique column of ascending integers to the original table. This column ensures
/// that rows that are otherwise indistinguishable (e.g., if they have the same values in all other columns) can
/// still be differentiated. When sorting the extended table, the unique column acts as a tie-breaker to produce
/// deterministic sorting results.
///
/// If the table remains the same after sorting with the added unique column, it indicates that the table was
/// already sorted according to `required_ordering` to begin with.
pub fn is_table_same_after_sort(
    mut required_ordering: LexOrdering,
    batch: &RecordBatch,
) -> Result<bool> {
    // Clone the original schema and columns
    let original_schema = batch.schema();
    let mut columns = batch.columns().to_vec();

    // Create a new unique column
    let n_row = batch.num_rows();
    let vals: Vec<usize> = (0..n_row).collect::<Vec<_>>();
    let vals: Vec<f64> = vals.into_iter().map(|val| val as f64).collect();
    let unique_col = Arc::new(Float64Array::from_iter_values(vals)) as ArrayRef;
    columns.push(Arc::clone(&unique_col));

    // Create a new schema with the added unique column
    let unique_col_name = "unique";
    let unique_field = Arc::new(Field::new(unique_col_name, DataType::Float64, false));
    let fields: Vec<_> = original_schema
        .fields()
        .iter()
        .cloned()
        .chain(std::iter::once(unique_field))
        .collect();
    let schema = Arc::new(Schema::new(fields));

    // Create a new batch with the added column
    let new_batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;

    // Add the unique column to the required ordering to ensure deterministic results
    required_ordering.push(PhysicalSortExpr {
        expr: Arc::new(Column::new(unique_col_name, original_schema.fields().len())),
        options: Default::default(),
    });

    // Convert the required ordering to a list of SortColumn
    let sort_columns = required_ordering
        .iter()
        .map(|order_expr| {
            let expr_result = order_expr.expr.evaluate(&new_batch)?;
            let values = expr_result.into_array(new_batch.num_rows())?;
            Ok(SortColumn {
                values,
                options: Some(order_expr.options),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    // Check if the indices after sorting match the initial ordering
    let sorted_indices = lexsort_to_indices(&sort_columns, None)?;
    let original_indices = UInt32Array::from_iter_values(0..n_row as u32);

    Ok(sorted_indices == original_indices)
}

/// Sorts `exprs` with random [`SortOptions`] and asserts that `eq_properties`
/// never claims an ordering that `batch` does not have.
///
/// Only this direction is checked: a single batch cannot tell an underivable
/// ordering from one that is sorted by coincidence, e.g. when NULLs of
/// independently sorted columns end up in the same rows.
pub fn assert_random_ordering_satisfy_is_sound(
    eq_properties: &EquivalenceProperties,
    exprs: &[&Arc<dyn PhysicalExpr>],
    batch: &RecordBatch,
    rng: &mut StdRng,
    context: &str,
) -> Result<()> {
    let sort_exprs = exprs
        .iter()
        .map(|expr| PhysicalSortExpr::new(Arc::clone(expr), random_sort_options(rng)));
    let Some(ordering) = LexOrdering::new(sort_exprs) else {
        unreachable!("Test should always produce non-degenerate orderings");
    };
    if eq_properties.ordering_satisfy(ordering.clone())? {
        assert!(
            is_table_same_after_sort(ordering.clone(), batch)?,
            "{context}, random requirement: {ordering:?}, eq_properties: {eq_properties}"
        );
    }
    Ok(())
}

// If we already generated a random result for one of the
// expressions in the equivalence classes. For other expressions in the same
// equivalence class use same result. This util gets already calculated result, when available.
fn get_representative_arr(
    eq_group: &EquivalenceClass,
    existing_vec: &[Option<ArrayRef>],
    schema: SchemaRef,
) -> Option<ArrayRef> {
    for expr in eq_group.iter() {
        let col = expr.downcast_ref::<Column>().unwrap();
        let (idx, _field) = schema.column_with_name(col.name()).unwrap();
        if let Some(res) = &existing_vec[idx] {
            return Some(Arc::clone(res));
        }
    }
    None
}

// Generate a schema which consists of 8 columns (a, b, c, d, e, f, g, h)
pub fn create_test_schema() -> Result<SchemaRef> {
    let a = Field::new("a", DataType::Int32, true);
    let b = Field::new("b", DataType::Int32, true);
    let c = Field::new("c", DataType::Int32, true);
    let d = Field::new("d", DataType::Int32, true);
    let e = Field::new("e", DataType::Int32, true);
    let f = Field::new("f", DataType::Int32, true);
    let g = Field::new("g", DataType::Int32, true);
    let h = Field::new("h", DataType::Int32, true);
    let schema = Arc::new(Schema::new(vec![a, b, c, d, e, f, g, h]));

    Ok(schema)
}

/// Construct a schema with following properties
/// Schema satisfies following orderings:
/// [a ASC], [d ASC, b ASC], [e DESC, f ASC, g ASC]
/// and
/// Column [a=c] (e.g they are aliases).
pub fn create_test_params() -> Result<(SchemaRef, EquivalenceProperties)> {
    let test_schema = create_test_schema()?;
    let col_a = &col("a", &test_schema)?;
    let col_b = &col("b", &test_schema)?;
    let col_c = &col("c", &test_schema)?;
    let col_d = &col("d", &test_schema)?;
    let col_e = &col("e", &test_schema)?;
    let col_f = &col("f", &test_schema)?;
    let col_g = &col("g", &test_schema)?;
    let mut eq_properties = EquivalenceProperties::new(Arc::clone(&test_schema));
    eq_properties.add_equal_conditions(Arc::clone(col_a), Arc::clone(col_c))?;

    let option_asc = SortOptions {
        descending: false,
        nulls_first: false,
    };
    let option_desc = SortOptions {
        descending: true,
        nulls_first: true,
    };
    let orderings = vec![
        // [a ASC]
        vec![(col_a, option_asc)],
        // [d ASC, b ASC]
        vec![(col_d, option_asc), (col_b, option_asc)],
        // [e DESC, f ASC, g ASC]
        vec![
            (col_e, option_desc),
            (col_f, option_asc),
            (col_g, option_asc),
        ],
    ];
    let orderings = convert_to_orderings(&orderings);
    eq_properties.add_orderings(orderings);
    Ok((test_schema, eq_properties))
}

// Generate a table that satisfies the given equivalence properties; i.e.
// equivalences, ordering equivalences, and constants.
pub fn generate_table_for_eq_properties(
    eq_properties: &EquivalenceProperties,
    n_elem: usize,
    n_distinct: usize,
    null_pct: f64,
) -> Result<RecordBatch> {
    let mut rng = StdRng::seed_from_u64(23);

    let schema = eq_properties.schema();
    let mut schema_vec = vec![None; schema.fields.len()];

    // Utility closure to generate random array
    let mut generate_random_array = |num_elems: usize, max_val: usize| -> ArrayRef {
        generate_random_f64_array(num_elems, max_val, null_pct, &mut rng)
    };

    // Fill constant columns
    for constant in eq_properties.constants() {
        let col = constant.expr.downcast_ref::<Column>().unwrap();
        let (idx, _field) = schema.column_with_name(col.name()).unwrap();
        let arr =
            Arc::new(Float64Array::from_iter_values(vec![0 as f64; n_elem])) as ArrayRef;
        schema_vec[idx] = Some(arr);
    }

    // Fill columns based on ordering equivalences
    for ordering in eq_properties.oeq_class().iter() {
        let (sort_columns, indices): (Vec<_>, Vec<_>) = ordering
            .iter()
            .map(|PhysicalSortExpr { expr, options }| {
                let col = expr.downcast_ref::<Column>().unwrap();
                let (idx, _field) = schema.column_with_name(col.name()).unwrap();
                let arr = generate_random_array(n_elem, n_distinct);
                (
                    SortColumn {
                        values: arr,
                        options: Some(*options),
                    },
                    idx,
                )
            })
            .unzip();

        let sort_arrs = arrow::compute::lexsort(&sort_columns, None)?;
        for (idx, arr) in izip!(indices, sort_arrs) {
            schema_vec[idx] = Some(arr);
        }
    }

    // Fill columns based on equivalence groups
    for eq_group in eq_properties.eq_group().iter() {
        let representative_array =
            get_representative_arr(eq_group, &schema_vec, Arc::clone(schema))
                .unwrap_or_else(|| generate_random_array(n_elem, n_distinct));

        for expr in eq_group.iter() {
            let col = expr.downcast_ref::<Column>().unwrap();
            let (idx, _field) = schema.column_with_name(col.name()).unwrap();
            schema_vec[idx] = Some(Arc::clone(&representative_array));
        }
    }

    let res: Vec<_> = schema_vec
        .into_iter()
        .zip(schema.fields.iter())
        .map(|(elem, field)| {
            (
                field.name(),
                // Generate random values for columns that do not occur in any of the groups (equivalence, ordering equivalence, constants)
                elem.unwrap_or_else(|| generate_random_array(n_elem, n_distinct)),
            )
        })
        .collect();

    Ok(RecordBatch::try_from_iter(res)?)
}

// Generate a table that satisfies the given orderings;
pub fn generate_table_for_orderings(
    mut orderings: Vec<LexOrdering>,
    schema: SchemaRef,
    n_elem: usize,
    n_distinct: usize,
    null_pct: f64,
) -> Result<RecordBatch> {
    let mut rng = StdRng::seed_from_u64(23);

    assert!(!orderings.is_empty());
    // Sort the inner vectors by their lengths (longest first)
    orderings.sort_by_key(|v| std::cmp::Reverse(v.len()));

    let arrays = schema
        .fields
        .iter()
        .map(|field| {
            (
                field.name(),
                generate_random_f64_array(n_elem, n_distinct, null_pct, &mut rng),
            )
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(arrays)?;

    // Sort batch according to first ordering expression
    let sort_columns = get_sort_columns(&batch, &orderings[0])?;
    let sort_indices = lexsort_to_indices(&sort_columns, None)?;
    let mut batch = take_record_batch(&batch, &sort_indices)?;

    // prune out rows that is invalid according to remaining orderings.
    for ordering in orderings.iter().skip(1) {
        let sort_columns = get_sort_columns(&batch, ordering)?;

        // Collect sort options and values into separate vectors.
        let (sort_options, sort_col_values): (Vec<_>, Vec<_>) = sort_columns
            .into_iter()
            .map(|sort_col| (sort_col.options.unwrap(), sort_col.values))
            .unzip();

        let mut cur_idx = 0;
        let mut keep_indices = vec![cur_idx as u32];
        for next_idx in 1..batch.num_rows() {
            let cur_row = get_row_at_idx(&sort_col_values, cur_idx)?;
            let next_row = get_row_at_idx(&sort_col_values, next_idx)?;

            if compare_rows(&cur_row, &next_row, &sort_options)? != Ordering::Greater {
                // next row satisfies ordering relation given, compared to the current row.
                keep_indices.push(next_idx as u32);
                cur_idx = next_idx;
            }
        }
        // Only keep valid rows, that satisfies given ordering relation.
        batch = take_record_batch(&batch, &UInt32Array::from_iter_values(keep_indices))?;
    }

    Ok(batch)
}

/// A table, equivalence properties that hold on it, and sort keys to check
/// against both. See [`create_random_table_with_casts_and_windows`].
pub struct TableWithProperties {
    pub eq_properties: EquivalenceProperties,
    pub batch: RecordBatch,
    /// Candidate sort keys, each with the direction it is sorted in, if any.
    pub keys: Vec<(Arc<dyn PhysicalExpr>, Option<SortOptions>)>,
    /// Orderings that follow from the declared properties, which
    /// `ordering_satisfy` should therefore prove.
    pub provable_orderings: Vec<LexOrdering>,
    /// Sets of expressions that `find_longest_permutation` should find in
    /// full.
    pub provable_permutations: Vec<Vec<Arc<dyn PhysicalExpr>>>,
}

/// Builds a random table, then declares on it only properties that hold,
/// including two kinds that [`create_random_schema`] does not generate:
/// equalities with casts, and the orderings that a window over a whole
/// partition adds.
///
/// - `k`, `a` and `b` are sorted by `[k, a, b]` in random directions.
/// - `t` and `x` are `a` and `b` cast to `BIGINT`, and are declared equal to
///   these casts. `a` is a `DOUBLE`, so `t` keeps the order of `a` but not
///   its ties. The declared ordering is `[k, a, b]` or, at random,
///   `[k, t, a, b]`, from which `[k, a, b]` follows. The candidate keys also
///   cast `a` to `INT`, which loses its ties too.
/// - `w` has one value per `k`, like `SUM(..) OVER (PARTITION BY k)`, which
///   is declared as `[k, w]` in all four directions of `w`.
/// - `c` and `d` are sorted by `[c, d]`, independently of the rest.
/// - `e` is constant.
///
/// The orderings are declared in random order.
pub fn create_random_table_with_casts_and_windows(
    seed: u64,
    null_pct: f64,
    n_elem: usize,
    n_distinct: usize,
) -> Result<TableWithProperties> {
    let mut rng = StdRng::seed_from_u64(seed);
    let [opts_k, opts_a, opts_b, opts_c, opts_d] =
        std::array::from_fn(|_| random_sort_options(&mut rng));

    let k = generate_random_i32_array(n_elem, n_distinct, null_pct, &mut rng);
    let a = generate_random_f64_array(n_elem, n_distinct, null_pct, &mut rng);
    let b = generate_random_i32_array(n_elem, n_distinct, null_pct, &mut rng);
    let [k, a, b] = lexsort_columns([(k, opts_k), (a, opts_a), (b, opts_b)])?;
    let t = arrow::compute::cast(&a, &DataType::Int64)?;
    let x = arrow::compute::cast(&b, &DataType::Int64)?;
    // `k` is sorted, so rows with the same `k` are adjacent:
    let mut w = Vec::with_capacity(n_elem);
    let mut previous_k = None;
    for value in k.as_primitive::<Int32Type>().iter() {
        if previous_k != Some(value) {
            previous_k = Some(value);
            w.push(random_value(n_distinct, null_pct, &mut rng).map(i64::from));
        } else {
            w.push(*w.last().unwrap());
        }
    }
    let w = Arc::new(Int64Array::from(w)) as ArrayRef;
    let c = generate_random_i32_array(n_elem, n_distinct, null_pct, &mut rng);
    let d = generate_random_i32_array(n_elem, n_distinct, null_pct, &mut rng);
    let [c, d] = lexsort_columns([(c, opts_c), (d, opts_d)])?;
    let e = Arc::new(Int32Array::from(vec![1; n_elem])) as ArrayRef;

    let columns = [
        ("k", k),
        ("a", a),
        ("b", b),
        ("t", t),
        ("x", x),
        ("w", w),
        ("c", c),
        ("d", d),
        ("e", e),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, array)| {
                Field::new(*name, array.data_type().clone(), null_pct > 0.0)
            })
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        columns.into_iter().map(|(_, array)| array).collect(),
    )?;

    let [k, a, b, t, x, w, c, d, e] = ["k", "a", "b", "t", "x", "w", "c", "d", "e"]
        .map(|name| col(name, &schema).unwrap());
    let cast = |expr: &Arc<dyn PhysicalExpr>, data_type| {
        Arc::new(CastExpr::new(Arc::clone(expr), data_type, None))
            as Arc<dyn PhysicalExpr>
    };
    let cast_k = cast(&k, DataType::Int64);
    let cast_a = cast(&a, DataType::Int64);
    // In no equivalence class, unlike `CAST(a AS BIGINT)`:
    let cast_a_int = cast(&a, DataType::Int32);
    let cast_b = cast(&b, DataType::Int64);
    let cast_w = cast(&w, DataType::Float64);
    let sort = |expr: &Arc<dyn PhysicalExpr>, options| {
        PhysicalSortExpr::new(Arc::clone(expr), options)
    };

    let mut eq_properties = EquivalenceProperties::new(Arc::clone(&schema));
    eq_properties.add_equal_conditions(Arc::clone(&t), Arc::clone(&cast_a))?;
    eq_properties.add_equal_conditions(Arc::clone(&x), Arc::clone(&cast_b))?;
    eq_properties.add_constants([ConstExpr::from(Arc::clone(&e))])?;
    let mut main_ordering = vec![sort(&k, opts_k), sort(&a, opts_a), sort(&b, opts_b)];
    if rng.random_bool(0.5) {
        main_ordering.insert(1, sort(&t, opts_a));
    }
    let mut orderings = vec![main_ordering, vec![sort(&c, opts_c), sort(&d, opts_d)]];
    orderings.extend(
        ALL_SORT_OPTIONS.map(|options| vec![sort(&k, opts_k), sort(&w, options)]),
    );
    orderings.shuffle(&mut rng);
    eq_properties.add_orderings(orderings);

    let keys = vec![
        (Arc::clone(&k), Some(opts_k)),
        (Arc::clone(&a), Some(opts_a)),
        (Arc::clone(&b), Some(opts_b)),
        (Arc::clone(&t), Some(opts_a)),
        (Arc::clone(&x), Some(opts_b)),
        (Arc::clone(&w), None),
        (Arc::clone(&c), Some(opts_c)),
        (Arc::clone(&d), Some(opts_d)),
        (Arc::clone(&e), None),
        (Arc::clone(&cast_k), Some(opts_k)),
        (Arc::clone(&cast_a), Some(opts_a)),
        (Arc::clone(&cast_a_int), Some(opts_a)),
        (Arc::clone(&cast_b), Some(opts_b)),
        (Arc::clone(&cast_w), None),
    ];
    // `x` and `CAST(b AS BIGINT)` both normalize to the member that
    // represents their class, which no ordering leads, so neither is proven
    // to be ordered after `[k, a]`. The same holds for `t` and
    // `CAST(a AS BIGINT)` when the declared ordering is `[k, a, b]`. They are
    // still checked as candidate keys.
    let provable_orderings = [
        vec![sort(&k, opts_k), sort(&a, opts_a), sort(&b, opts_b)],
        vec![sort(&cast_k, opts_k), sort(&a, opts_a)],
        vec![sort(&e, opts_c), sort(&c, opts_c), sort(&d, opts_d)],
    ]
    .into_iter()
    .chain(ALL_SORT_OPTIONS.into_iter().flat_map(|options| {
        [
            vec![
                sort(&k, opts_k),
                sort(&w, options),
                sort(&a, opts_a),
                sort(&b, opts_b),
            ],
            vec![sort(&k, opts_k), sort(&cast_w, options), sort(&a, opts_a)],
        ]
    }))
    .map(|ordering| LexOrdering::new(ordering).unwrap())
    .collect::<Vec<_>>();
    let provable_permutations = vec![
        vec![
            Arc::clone(&w),
            Arc::clone(&b),
            Arc::clone(&a),
            Arc::clone(&k),
        ],
        vec![cast_w, b, a, k],
    ];

    Ok(TableWithProperties {
        eq_properties,
        batch,
        keys,
        provable_orderings,
        provable_permutations,
    })
}

/// Sorts `columns` together, the first one first, each in its direction.
fn lexsort_columns<const N: usize>(
    columns: [(ArrayRef, SortOptions); N],
) -> Result<[ArrayRef; N]> {
    let sort_columns = columns.map(|(values, options)| SortColumn {
        values,
        options: Some(options),
    });
    let sorted = arrow::compute::lexsort(&sort_columns, None)?;
    Ok(sorted.try_into().unwrap())
}

/// The four directions of a sort key.
pub const ALL_SORT_OPTIONS: [SortOptions; 4] = [
    SortOptions {
        descending: false,
        nulls_first: false,
    },
    SortOptions {
        descending: false,
        nulls_first: true,
    },
    SortOptions {
        descending: true,
        nulls_first: false,
    },
    SortOptions {
        descending: true,
        nulls_first: true,
    },
];

pub const NULL_PCTS: &[f64] = &[0.0, 0.1, 0.5];

/// A value in `0..n_distinct`, or `None` with probability `null_pct`.
fn random_value(n_distinct: usize, null_pct: f64, rng: &mut StdRng) -> Option<i32> {
    if rng.random::<f64>() < null_pct {
        None
    } else {
        Some(rng.random_range(0..n_distinct as i32))
    }
}

fn generate_random_i32_array(
    n_elems: usize,
    n_distinct: usize,
    null_pct: f64,
    rng: &mut StdRng,
) -> ArrayRef {
    let values = (0..n_elems)
        .map(|_| random_value(n_distinct, null_pct, rng))
        .collect::<Int32Array>();
    Arc::new(values)
}

// Utility function to generate random f64 array
fn generate_random_f64_array(
    n_elems: usize,
    n_distinct: usize,
    null_pct: f64,
    rng: &mut StdRng,
) -> ArrayRef {
    let values = (0..n_elems)
        .map(|_| {
            if rng.random::<f64>() < null_pct {
                None
            } else {
                Some(rng.random_range(0..n_distinct) as f64 / 2.0)
            }
        })
        .collect::<Float64Array>();
    Arc::new(values)
}

// Helper function to get sort columns from a batch
fn get_sort_columns(
    batch: &RecordBatch,
    ordering: &LexOrdering,
) -> Result<Vec<SortColumn>> {
    ordering
        .iter()
        .map(|expr| expr.evaluate_to_sort_column(batch))
        .collect::<Result<Vec<_>>>()
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TestScalarUDF {
    pub(crate) signature: Signature,
}

impl TestScalarUDF {
    pub fn new() -> Self {
        use DataType::*;
        Self {
            signature: Signature::uniform(
                1,
                vec![Float64, Float32],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for TestScalarUDF {
    fn name(&self) -> &str {
        "test-scalar-udf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let arg_type = &arg_types[0];

        match arg_type {
            DataType::Float32 => Ok(DataType::Float32),
            _ => Ok(DataType::Float64),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_field = &args.arg_fields[0];
        let return_type = self.return_type(&[arg_field.data_type().clone()])?;
        // floor maps NULL to NULL and never produces NULL otherwise.
        Ok(Arc::new(Field::new(
            self.name(),
            return_type,
            arg_field.is_nullable(),
        )))
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        Ok(input[0].sort_properties)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = ColumnarValue::values_to_arrays(&args.args)?;

        let arr: ArrayRef = match args[0].data_type() {
            DataType::Float64 => Arc::new({
                let arg = &args[0].as_any().downcast_ref::<Float64Array>().ok_or_else(
                    || {
                        internal_datafusion_err!(
                            "could not cast {} to {}",
                            self.name(),
                            std::any::type_name::<Float64Array>()
                        )
                    },
                )?;

                arg.iter()
                    .map(|a| a.map(f64::floor))
                    .collect::<Float64Array>()
            }),
            DataType::Float32 => Arc::new({
                let arg = &args[0].as_any().downcast_ref::<Float32Array>().ok_or_else(
                    || {
                        internal_datafusion_err!(
                            "could not cast {} to {}",
                            self.name(),
                            std::any::type_name::<Float32Array>()
                        )
                    },
                )?;

                arg.iter()
                    .map(|a| a.map(f32::floor))
                    .collect::<Float32Array>()
            }),
            other => {
                return exec_err!(
                    "Unsupported data type {other:?} for function {}",
                    self.name()
                );
            }
        };
        Ok(ColumnarValue::Array(arr))
    }
}
