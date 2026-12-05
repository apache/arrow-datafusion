// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayData, ArrayRef, ArrowPrimitiveType, MapArray, OffsetSizeTrait,
    StructArray, cast::AsArray,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Int8Type, Int16Type, Int32Type,
    Int64Type, ToByteSlice, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};

use datafusion_common::utils::{fixed_size_list_to_arrays, list_to_arrays};
use datafusion_common::{
    HashSet, Result, ScalarValue, exec_err, utils::take_function_args,
};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;

use crate::make_array::make_array;

/// Returns a map created from a key list and a value list
pub fn map(keys: Vec<Expr>, values: Vec<Expr>) -> Expr {
    let keys = make_array(keys);
    let values = make_array(values);
    Expr::ScalarFunction(ScalarFunction::new_udf(map_udf(), vec![keys, values]))
}

create_func!(MapFunc, map_udf);

/// Check if we can evaluate the expr to constant directly.
///
/// # Example
/// ```sql
/// SELECT make_map('type', 'test') from test
/// ```
/// We can evaluate the result of `make_map` directly.
fn can_evaluate_to_const(args: &[ColumnarValue]) -> bool {
    args.iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
}

fn into_array_and_type(
    arg: ColumnarValue,
    rows: usize,
    expand_scalar: bool,
) -> Result<(ArrayRef, DataType)> {
    let data_type = arg.data_type();
    let array = if expand_scalar {
        arg.into_array(rows)?
    } else {
        get_first_array_ref(&arg)?
    };

    Ok((array, data_type))
}

fn make_map_batch_with_entries(
    args: Vec<ColumnarValue>,
    number_rows: usize,
    entries: &FieldRef,
) -> Result<ColumnarValue> {
    let can_evaluate_to_const = can_evaluate_to_const(&args);
    let [keys_arg, values_arg] = take_function_args("make_map", args)?;
    let expand_scalar = !can_evaluate_to_const;

    let (keys, keys_data_type) =
        into_array_and_type(keys_arg, number_rows, expand_scalar)?;
    let (values, _) = into_array_and_type(values_arg, number_rows, expand_scalar)?;

    validate_map_keys_for_data_type(&keys, &keys_data_type, can_evaluate_to_const)?;

    make_map_batch_internal(
        &keys,
        &values,
        can_evaluate_to_const,
        &keys_data_type,
        entries,
    )
}

fn validate_unique_primitive_keys<T: ArrowPrimitiveType>(array: &dyn Array) -> Result<()>
where
    T::Native: Copy + Eq + Hash + std::fmt::Display,
{
    let primitive_array = array.as_primitive::<T>();
    if primitive_array.null_count() > 0 {
        return exec_err!("map key cannot be null");
    }

    if let Some(value) = find_duplicate_value(
        primitive_array.len(),
        primitive_array.values().iter().copied(),
    ) {
        return exec_err!("map key must be unique, duplicate key found: {}", value);
    }

    Ok(())
}

fn validate_unique_str_keys<'a>(
    null_count: usize,
    len: usize,
    values: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    if null_count > 0 {
        return exec_err!("map key cannot be null");
    }

    if let Some(value) = find_duplicate_value(len, values) {
        return exec_err!("map key must be unique, duplicate key found: {}", value);
    }

    Ok(())
}

fn validate_unique_binary_keys<'a>(
    null_count: usize,
    len: usize,
    values: impl IntoIterator<Item = &'a [u8]>,
) -> Result<()> {
    if null_count > 0 {
        return exec_err!("map key cannot be null");
    }

    if let Some(value) = find_duplicate_value(len, values) {
        return exec_err!("map key must be unique, duplicate key found: {:?}", value);
    }

    Ok(())
}

fn find_duplicate_value<T, I>(len: usize, values: I) -> Option<T>
where
    T: Copy + Eq + Hash,
    I: IntoIterator<Item = T>,
{
    let mut seen_keys = HashSet::with_capacity(len);
    values.into_iter().find(|value| !seen_keys.insert(*value))
}

fn validate_unique_keys_generic(array: &dyn Array) -> Result<()> {
    let mut seen_keys = HashSet::with_capacity(array.len());

    for i in 0..array.len() {
        let key = ScalarValue::try_from_array(array, i)?;

        // Validation 1: Map keys cannot be null
        if key.is_null() {
            return exec_err!("map key cannot be null");
        }

        // Validation 2: Map keys must be unique
        if seen_keys.contains(&key) {
            return exec_err!("map key must be unique, duplicate key found: {}", key);
        }
        seen_keys.insert(key);
    }
    Ok(())
}

/// Validates that map keys are non-null and unique.
fn validate_map_keys(array: &dyn Array) -> Result<()> {
    match array.data_type() {
        DataType::Int8 => validate_unique_primitive_keys::<Int8Type>(array),
        DataType::Int16 => validate_unique_primitive_keys::<Int16Type>(array),
        DataType::Int32 => validate_unique_primitive_keys::<Int32Type>(array),
        DataType::Int64 => validate_unique_primitive_keys::<Int64Type>(array),
        DataType::UInt8 => validate_unique_primitive_keys::<UInt8Type>(array),
        DataType::UInt16 => validate_unique_primitive_keys::<UInt16Type>(array),
        DataType::UInt32 => validate_unique_primitive_keys::<UInt32Type>(array),
        DataType::UInt64 => validate_unique_primitive_keys::<UInt64Type>(array),
        DataType::Date32 => validate_unique_primitive_keys::<Date32Type>(array),
        DataType::Date64 => validate_unique_primitive_keys::<Date64Type>(array),
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            validate_unique_str_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            validate_unique_str_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            validate_unique_str_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        DataType::Binary => {
            let arr = array.as_binary::<i32>();
            validate_unique_binary_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        DataType::LargeBinary => {
            let arr = array.as_binary::<i64>();
            validate_unique_binary_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        DataType::BinaryView => {
            let arr = array.as_binary_view();
            validate_unique_binary_keys(arr.null_count(), arr.len(), arr.iter().flatten())
        }
        _ => validate_unique_keys_generic(array),
    }
}

fn validate_map_keys_for_data_type(
    keys: &ArrayRef,
    keys_data_type: &DataType,
    can_evaluate_to_const: bool,
) -> Result<()> {
    if can_evaluate_to_const {
        return validate_map_keys(keys.as_ref());
    }

    match keys_data_type {
        DataType::List(_) => keys
            .as_list::<i32>()
            .iter()
            .flatten()
            .try_for_each(|row| validate_map_keys(row.as_ref())),
        DataType::LargeList(_) => keys
            .as_list::<i64>()
            .iter()
            .flatten()
            .try_for_each(|row| validate_map_keys(row.as_ref())),
        DataType::FixedSizeList(_, _) => keys
            .as_fixed_size_list()
            .iter()
            .flatten()
            .try_for_each(|row| validate_map_keys(row.as_ref())),
        data_type => exec_err!(
            "Expected list, large_list or fixed_size_list, got {:?}",
            data_type
        ),
    }
}

fn get_first_array_ref(columnar_value: &ColumnarValue) -> Result<ArrayRef> {
    match columnar_value {
        ColumnarValue::Scalar(value) => match value {
            ScalarValue::List(array) => Ok(array.value(0)),
            ScalarValue::LargeList(array) => Ok(array.value(0)),
            ScalarValue::FixedSizeList(array) => Ok(array.value(0)),
            _ => exec_err!("Expected array, got {}", value),
        },
        ColumnarValue::Array(array) => Ok(array.to_owned()),
    }
}

fn make_map_batch_internal(
    keys: &ArrayRef,
    values: &ArrayRef,
    can_evaluate_to_const: bool,
    data_type: &DataType,
    entries: &FieldRef,
) -> Result<ColumnarValue> {
    if keys.len() != values.len() {
        return exec_err!("map requires key and value lists to have the same length");
    }

    // Use the array path (make_map_array_internal) in these cases:
    // 1. Not const evaluation (!can_evaluate_to_const) - allows scalar elimination optimization
    // 2. NULL maps present (keys.null_count() > 0) - fast path doesn't handle NULL list elements
    if !can_evaluate_to_const || keys.null_count() > 0 {
        return match data_type {
            DataType::LargeList(..) => {
                make_map_array_internal::<i64>(keys, values, entries)
            }
            DataType::List(..) => make_map_array_internal::<i32>(keys, values, entries),
            DataType::FixedSizeList(..) => {
                // FixedSizeList doesn't use OffsetSizeTrait, so handle it separately
                make_map_array_from_fixed_size_list(keys, values, entries)
            }
            _ => exec_err!(
                "Expected List, LargeList, or FixedSizeList, got {:?}",
                data_type
            ),
        };
    }

    let DataType::Struct(fields) = entries.data_type() else {
        return datafusion_common::internal_err!("map entries must be a Struct");
    };
    let key_field = Arc::clone(&fields[0]);
    let value_field = Arc::clone(&fields[1]);
    let mut entry_struct_buffer: VecDeque<(Arc<Field>, ArrayRef)> = VecDeque::new();
    let mut entry_offsets_buffer = VecDeque::new();
    entry_offsets_buffer.push_back(0);

    entry_struct_buffer.push_back((Arc::clone(&key_field), Arc::clone(keys)));
    entry_struct_buffer.push_back((Arc::clone(&value_field), Arc::clone(values)));
    entry_offsets_buffer.push_back(keys.len() as u32);

    let entry_struct: Vec<(Arc<Field>, ArrayRef)> = entry_struct_buffer.into();
    let entry_struct = StructArray::from(entry_struct);

    let map_data_type = DataType::Map(Arc::clone(entries), false);

    let entry_offsets: Vec<u32> = entry_offsets_buffer.into();
    let entry_offsets_buffer = Buffer::from(entry_offsets.to_byte_slice());

    let map_data = ArrayData::builder(map_data_type)
        .len(entry_offsets.len() - 1)
        .add_buffer(entry_offsets_buffer)
        .add_child_data(entry_struct.to_data())
        .build()?;
    let map_array = Arc::new(MapArray::from(map_data));

    Ok(if can_evaluate_to_const {
        ColumnarValue::Scalar(ScalarValue::try_from_array(map_array.as_ref(), 0)?)
    } else {
        ColumnarValue::Array(map_array)
    })
}

#[user_doc(
    doc_section(label = "Map Functions"),
    description = "Returns an Arrow map with the specified key-value pairs.\n\n\
    The `make_map` function creates a map from two lists: one for keys and one for values. Each key must be unique and non-null.",
    syntax_example = "map(key, value)\nmap {key: value}\nmake_map(['key1', 'key2'], ['value1', 'value2'])",
    sql_example = r#"
```sql
-- Using map function
SELECT MAP('type', 'test');
----
{type: test}

SELECT MAP(['POST', 'HEAD', 'PATCH'], [41, 33, null]);
----
{POST: 41, HEAD: 33, PATCH: NULL}

SELECT MAP([[1,2], [3,4]], ['a', 'b']);
----
{[1, 2]: a, [3, 4]: b}

SELECT MAP { 'a': 1, 'b': 2 };
----
{a: 1, b: 2}

-- Using make_map function
SELECT MAKE_MAP(['POST', 'HEAD'], [41, 33]);
----
{POST: 41, HEAD: 33}

SELECT MAKE_MAP(['key1', 'key2'], ['value1', null]);
----
{key1: value1, key2: }
```"#,
    argument(
        name = "key",
        description = "For `map`: Expression to be used for key. Can be a constant, column, function, or any combination of arithmetic or string operators.\n\
                        For `make_map`: The list of keys to be used in the map. Each key must be unique and non-null."
    ),
    argument(
        name = "value",
        description = "For `map`: Expression to be used for value. Can be a constant, column, function, or any combination of arithmetic or string operators.\n\
                        For `make_map`: The list of values to be mapped to the corresponding keys."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapFunc {
    signature: Signature,
}

impl Default for MapFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl MapFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapFunc {
    fn name(&self) -> &str {
        "map"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [keys_arg, values_arg] = take_function_args(self.name(), arg_types)?;
        Ok(DataType::Map(
            map_entries_field(keys_arg, values_arg)?,
            false,
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Map(entries, _) = args.return_field.data_type() else {
            return datafusion_common::internal_err!("map return field must be a Map");
        };
        make_map_batch_with_entries(args.args, args.number_rows, entries)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

fn get_element_field(data_type: &DataType) -> Result<&FieldRef> {
    match data_type {
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _) => Ok(element),
        _ => exec_err!(
            "Expected list, large_list or fixed_size_list, got {:?}",
            data_type
        ),
    }
}

fn map_entries_field(keys: &DataType, values: &DataType) -> Result<FieldRef> {
    let key = get_element_field(keys)?
        .as_ref()
        .clone()
        .with_name("key")
        .with_nullable(false);
    let value = get_element_field(values)?
        .as_ref()
        .clone()
        .with_name("value")
        .with_nullable(true);
    Ok(Arc::new(Field::new(
        "entries",
        DataType::Struct(vec![Arc::new(key), Arc::new(value)].into()),
        false,
    )))
}

/// Helper function to create MapArray from array of values to support arrays for Map scalar function
///
/// ``` text
/// Format of input KEYS and VALUES column
///         keys                        values
/// +---------------------+       +---------------------+
/// | +-----------------+ |       | +-----------------+ |
/// | | [k11, k12, k13] | |       | | [v11, v12, v13] | |
/// | +-----------------+ |       | +-----------------+ |
/// |                     |       |                     |
/// | +-----------------+ |       | +-----------------+ |
/// | | [k21, k22, k23] | |       | | [v21, v22, v23] | |
/// | +-----------------+ |       | +-----------------+ |
/// |                     |       |                     |
/// | +-----------------+ |       | +-----------------+ |
/// | |[k31, k32, k33]  | |       | |[v31, v32, v33]  | |
/// | +-----------------+ |       | +-----------------+ |
/// +---------------------+       +---------------------+
/// ```
/// Flattened keys and values array to user create `StructArray`,
/// which serves as inner child for `MapArray`
///
/// ``` text
/// Flattened           Flattened
/// Keys                Values
/// +-----------+      +-----------+
/// | +-------+ |      | +-------+ |
/// | |  k11  | |      | |  v11  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k12  | |      | |  v12  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k13  | |      | |  v13  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k21  | |      | |  v21  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k22  | |      | |  v22  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k23  | |      | |  v23  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k31  | |      | |  v31  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k32  | |      | |  v32  | |
/// | +-------+ |      | +-------+ |
/// | +-------+ |      | +-------+ |
/// | |  k33  | |      | |  v33  | |
/// | +-------+ |      | +-------+ |
/// +-----------+      +-----------+
/// ```text
fn make_map_array_internal<O: OffsetSizeTrait>(
    keys: &ArrayRef,
    values: &ArrayRef,
    entries: &FieldRef,
) -> Result<ColumnarValue> {
    // Save original data types and array length before list_to_arrays transforms them
    let keys_data_type = keys.data_type().clone();
    let values_data_type = values.data_type().clone();
    let original_len = keys.len(); // This is the number of rows in the input

    // Save the nulls bitmap from the original keys array (before list_to_arrays)
    // This tells us which MAP values are NULL (not which keys within maps are null)
    let nulls_bitmap = keys.nulls().cloned();

    let keys = list_to_arrays::<O>(keys);
    let values = list_to_arrays_skipping_null_rows::<O>(values, nulls_bitmap.as_ref());

    build_map_array(
        &keys,
        &values,
        &keys_data_type,
        &values_data_type,
        original_len,
        nulls_bitmap,
        entries,
    )
}

/// Helper function specifically for FixedSizeList inputs
/// Similar to make_map_array_internal but uses fixed_size_list_to_arrays instead of list_to_arrays
fn make_map_array_from_fixed_size_list(
    keys: &ArrayRef,
    values: &ArrayRef,
    entries: &FieldRef,
) -> Result<ColumnarValue> {
    // Save original data types and array length
    let keys_data_type = keys.data_type().clone();
    let values_data_type = values.data_type().clone();
    let original_len = keys.len();

    // Save the nulls bitmap from the original keys array
    let nulls_bitmap = keys.nulls().cloned();

    let keys = fixed_size_list_to_arrays(keys);
    let values =
        fixed_size_list_to_arrays_skipping_null_rows(values, nulls_bitmap.as_ref());

    build_map_array(
        &keys,
        &values,
        &keys_data_type,
        &values_data_type,
        original_len,
        nulls_bitmap,
        entries,
    )
}
fn list_to_arrays_skipping_null_rows<O: OffsetSizeTrait>(
    array: &ArrayRef,
    null_rows: Option<&arrow::buffer::NullBuffer>,
) -> Vec<ArrayRef> {
    array
        .as_list::<O>()
        .iter()
        .enumerate()
        .filter_map(|(i, row)| {
            if null_rows.is_some_and(|nulls| nulls.is_null(i)) {
                None
            } else {
                row
            }
        })
        .collect()
}

fn fixed_size_list_to_arrays_skipping_null_rows(
    array: &ArrayRef,
    null_rows: Option<&arrow::buffer::NullBuffer>,
) -> Vec<ArrayRef> {
    array
        .as_fixed_size_list()
        .iter()
        .enumerate()
        .filter_map(|(i, row)| {
            if null_rows.is_some_and(|nulls| nulls.is_null(i)) {
                None
            } else {
                row
            }
        })
        .collect()
}

/// Common logic to build a MapArray from decomposed list arrays
fn build_map_array(
    keys: &[ArrayRef],
    values: &[ArrayRef],
    keys_data_type: &DataType,
    values_data_type: &DataType,
    original_len: usize,
    nulls_bitmap: Option<arrow::buffer::NullBuffer>,
    entries: &FieldRef,
) -> Result<ColumnarValue> {
    if keys.len() != values.len() {
        return exec_err!("map requires key and value lists to have the same length");
    }

    let mut key_array_vec = Vec::with_capacity(keys.len());
    let mut value_array_vec = Vec::with_capacity(values.len());
    for (k, v) in keys.iter().zip(values.iter()) {
        key_array_vec.push(k.as_ref());
        value_array_vec.push(v.as_ref());
    }

    // Build offset buffer that accounts for NULL maps
    // For each row, if it's NULL, the offset stays the same (empty range)
    // If it's not NULL, the offset advances by the number of entries in that map
    // NOTE: MapArray always requires i32 offsets, regardless of input list type
    let mut running_offset = 0i32;
    let mut offset_buffer = Vec::with_capacity(original_len + 1);
    offset_buffer.push(running_offset);
    let mut non_null_idx = 0;
    for i in 0..original_len {
        let is_null = nulls_bitmap.as_ref().is_some_and(|nulls| nulls.is_null(i));
        if !is_null {
            let entry_count = keys[non_null_idx].len();
            // Validate that we won't overflow i32 when converting from potentially i64 offsets
            let entry_count_i32 = i32::try_from(entry_count).map_err(|_| {
                datafusion_common::DataFusionError::Execution(format!(
                    "Map offset overflow: entry count {entry_count} at index {i} exceeds i32::MAX",
                ))
            })?;
            running_offset =
                running_offset.checked_add(entry_count_i32).ok_or_else(|| {
                    datafusion_common::DataFusionError::Execution(format!(
                    "Map offset overflow: cumulative offset exceeds i32::MAX at index {i}",
                ))
                })?;
            non_null_idx += 1;
        }
        offset_buffer.push(running_offset);
    }

    // concatenate all the arrays
    // If key_array_vec is empty, it means all maps were NULL (list elements were NULL).
    // In this case, we need to create empty arrays with the correct data type.
    let (flattened_keys, flattened_values) = if key_array_vec.is_empty() {
        // All maps are NULL - create empty arrays
        // We need to infer the data type from the original keys/values arrays
        let key_type = get_element_field(keys_data_type)?.data_type();
        let value_type = get_element_field(values_data_type)?.data_type();

        (
            arrow::array::new_empty_array(key_type),
            arrow::array::new_empty_array(value_type),
        )
    } else {
        let flattened_keys = arrow::compute::concat(key_array_vec.as_ref())?;
        if flattened_keys.null_count() > 0 {
            return exec_err!("keys cannot be null");
        }
        let flattened_values = arrow::compute::concat(value_array_vec.as_ref())?;
        (flattened_keys, flattened_values)
    };

    let struct_data = ArrayData::builder(entries.data_type().clone())
        .len(flattened_keys.len())
        .add_child_data(flattened_keys.to_data())
        .add_child_data(flattened_values.to_data())
        .build()?;

    let mut map_data_builder =
        ArrayData::builder(DataType::Map(Arc::clone(entries), false))
            .len(original_len) // Use the original number of rows, not the filtered count
            .add_child_data(struct_data)
            .add_buffer(Buffer::from_slice_ref(offset_buffer.as_slice()));

    // Add the nulls bitmap if present (to preserve NULL map values)
    if let Some(nulls) = nulls_bitmap {
        map_data_builder = map_data_builder.nulls(Some(nulls));
    }

    let map_data = map_data_builder.build()?;
    Ok(ColumnarValue::Array(Arc::new(MapArray::from(map_data))))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn make_map_batch(
        args: Vec<ColumnarValue>,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let [keys, values] = take_function_args("make_map", args.as_slice())?;
        let entries = map_entries_field(&keys.data_type(), &values.data_type())?;
        make_map_batch_with_entries(args, number_rows, &entries)
    }

    fn metadata_list_inputs() -> Vec<(ArrayRef, ArrayRef)> {
        use arrow::array::{FixedSizeListArray, LargeListArray, ListArray, StringArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use std::collections::HashMap;

        let field = Arc::new(Field::new("input", DataType::Utf8, true).with_metadata(
            HashMap::from([
                ("ARROW:extension:name".into(), "arrow.json".into()),
                ("ARROW:extension:metadata".into(), String::new()),
                ("source".into(), "map input".into()),
            ]),
        ));
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["1", "2"]));
        let values: ArrayRef = Arc::new(StringArray::from(vec![Some("3"), None]));
        let nulls = Some(NullBuffer::from(vec![true, false, true]));
        let mut inputs = Vec::new();
        for large in [false, true] {
            let lists = [&keys, &values].map(|values| -> ArrayRef {
                if large {
                    Arc::new(LargeListArray::new(
                        Arc::clone(&field),
                        OffsetBuffer::new(vec![0i64, 2, 2, 2].into()),
                        Arc::clone(values),
                        nulls.clone(),
                    ))
                } else {
                    Arc::new(ListArray::new(
                        Arc::clone(&field),
                        OffsetBuffer::new(vec![0i32, 2, 2, 2].into()),
                        Arc::clone(values),
                        nulls.clone(),
                    ))
                }
            });
            let [keys, values] = lists;
            inputs.push((keys, values));
        }
        let fixed = [&keys, &values].map(|values| -> ArrayRef {
            let values = arrow::compute::concat(&[values.as_ref(); 3]).unwrap();
            Arc::new(FixedSizeListArray::new(
                Arc::clone(&field),
                2,
                values,
                nulls.clone(),
            ))
        });
        let [keys, values] = fixed;
        inputs.push((keys, values));
        inputs
    }

    #[test]
    fn map_preserves_element_metadata() -> Result<()> {
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::ReturnFieldArgs;

        for (keys, values) in metadata_list_inputs() {
            let arg_fields = vec![
                Arc::new(Field::new("keys", keys.data_type().clone(), true)),
                Arc::new(Field::new("values", values.data_type().clone(), true)),
            ];
            let udf = map_udf();
            let return_field = udf.return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, None],
            })?;
            let DataType::Map(entries, sorted) = return_field.data_type() else {
                panic!("expected Map");
            };
            assert!(!sorted);
            assert_eq!(entries.name(), "entries");
            assert!(!entries.is_nullable());
            let DataType::Struct(fields) = entries.data_type() else {
                panic!("expected Struct");
            };
            for (index, name) in ["key", "value"].iter().enumerate() {
                assert_eq!(fields[index].name(), name);
                assert_eq!(fields[index].is_nullable(), index == 1);
                let (DataType::List(input)
                | DataType::LargeList(input)
                | DataType::FixedSizeList(input, _)) = keys.data_type()
                else {
                    panic!("expected list input");
                };
                assert_eq!(fields[index].metadata(), input.metadata());
            }
            assert!(return_field.metadata().is_empty());

            for scalar in [false, true] {
                let args = if scalar {
                    vec![
                        ColumnarValue::Scalar(ScalarValue::try_from_array(&keys, 0)?),
                        ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?),
                    ]
                } else {
                    vec![
                        ColumnarValue::Array(Arc::clone(&keys)),
                        ColumnarValue::Array(Arc::clone(&values)),
                    ]
                };
                let result = udf.invoke_with_args(ScalarFunctionArgs {
                    args,
                    arg_fields: arg_fields.clone(),
                    number_rows: if scalar { 1 } else { 3 },
                    return_field: Arc::clone(&return_field),
                    config_options: Arc::new(ConfigOptions::default()),
                })?;
                assert_eq!(result.data_type(), *return_field.data_type());
                assert_eq!(matches!(result, ColumnarValue::Scalar(_)), scalar);
                let result = result.into_array(if scalar { 1 } else { 3 })?;
                let map = result.as_map();
                assert_eq!(map.value(0).len(), 2);
                assert_eq!(map.keys().as_string::<i32>().value(0), "1");
                assert_eq!(map.values().as_string::<i32>().value(0), "3");
                assert!(map.values().is_null(1));
                if !scalar {
                    assert!(map.is_null(1));
                    assert!(!map.is_null(2));
                    if !matches!(keys.data_type(), DataType::FixedSizeList(..)) {
                        assert!(map.value(2).is_empty());
                    }
                }
            }
            for (offset, len) in [(1, 1), (0, 0)] {
                let result = udf
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(keys.slice(offset, len)),
                            ColumnarValue::Array(values.slice(offset, len)),
                        ],
                        arg_fields: arg_fields.clone(),
                        number_rows: len,
                        return_field: Arc::clone(&return_field),
                        config_options: Arc::new(ConfigOptions::default()),
                    })?
                    .into_array(len)?;
                assert_eq!(result.data_type(), return_field.data_type());
                assert_eq!(result.len(), len);
                assert_eq!(result.null_count(), len);
            }
        }
        Ok(())
    }

    #[test]
    fn test_make_map_with_null_maps() {
        // Test that NULL map values (entire map is NULL) are correctly handled
        // This test directly calls make_map_batch with a List containing NULL elements
        //
        // Background: On main branch, the code would fail with "map key cannot be null"
        // because it couldn't distinguish between:
        // - NULL map (entire map is NULL) - should be allowed
        // - null key within a map - should be rejected

        // Build keys array: [['a'], NULL, ['b']]
        // The middle NULL represents an entire NULL map, not a null key
        let mut key_builder =
            arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());

        // First map: ['a']
        key_builder.values().append_value("a");
        key_builder.append(true);

        // Second map: NULL (entire map is NULL)
        key_builder.append(false);

        // Third map: ['b']
        key_builder.values().append_value("b");
        key_builder.append(true);

        let keys_array = Arc::new(key_builder.finish());

        // Build values array: [[1], [2], [3]]
        let mut value_builder =
            arrow::array::ListBuilder::new(arrow::array::Int32Builder::new());

        value_builder.values().append_value(1);
        value_builder.append(true);

        value_builder.values().append_value(2);
        value_builder.append(true);

        value_builder.values().append_value(3);
        value_builder.append(true);

        let values_array = Arc::new(value_builder.finish());

        // Call make_map_batch - should succeed
        let result = make_map_batch(
            vec![
                ColumnarValue::Array(keys_array),
                ColumnarValue::Array(values_array),
            ],
            3,
        );

        assert!(result.is_ok(), "Should handle NULL maps correctly");

        // Verify the result
        let ColumnarValue::Array(map_array) = result.unwrap() else {
            panic!("Expected Array result")
        };

        assert_eq!(map_array.len(), 3, "Should have 3 maps");
        assert!(!map_array.is_null(0), "First map should not be NULL");
        assert!(map_array.is_null(1), "Second map should be NULL");
        assert!(!map_array.is_null(2), "Third map should not be NULL");
    }

    #[test]
    fn test_make_map_with_null_key_within_map_should_fail() {
        // Test that null keys WITHIN a map are properly rejected
        // This ensures the fix doesn't accidentally allow invalid null keys

        // Build keys array: [['a', NULL, 'b']]
        // The NULL here is a null key within the map, which is invalid
        let mut key_builder =
            arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());

        key_builder.values().append_value("a");
        key_builder.values().append_null(); // Invalid: null key
        key_builder.values().append_value("b");
        key_builder.append(true);

        let keys_array = Arc::new(key_builder.finish());

        // Build values array: [[1, 2, 3]]
        let mut value_builder =
            arrow::array::ListBuilder::new(arrow::array::Int32Builder::new());

        value_builder.values().append_value(1);
        value_builder.values().append_value(2);
        value_builder.values().append_value(3);
        value_builder.append(true);

        let values_array = Arc::new(value_builder.finish());

        // Call make_map_batch - should fail
        let result = make_map_batch(
            vec![
                ColumnarValue::Array(keys_array),
                ColumnarValue::Array(values_array),
            ],
            1,
        );

        assert!(result.is_err(), "Should reject null keys within maps");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("cannot be null"),
            "Error should mention null keys, got: {err_msg}"
        );
    }

    #[test]
    fn test_make_map_with_large_list() {
        // Test that LargeList inputs work correctly with i32 offset conversion
        // This verifies the fix for the offset buffer type mismatch issue

        // Build keys array as LargeList: [['a', 'b'], ['c']]
        let mut key_builder =
            arrow::array::LargeListBuilder::new(arrow::array::StringBuilder::new());

        // First map: ['a', 'b']
        key_builder.values().append_value("a");
        key_builder.values().append_value("b");
        key_builder.append(true);

        // Second map: ['c']
        key_builder.values().append_value("c");
        key_builder.append(true);

        let keys_array = Arc::new(key_builder.finish());

        // Build values array as LargeList: [[1, 2], [3]]
        let mut value_builder =
            arrow::array::LargeListBuilder::new(arrow::array::Int32Builder::new());

        value_builder.values().append_value(1);
        value_builder.values().append_value(2);
        value_builder.append(true);

        value_builder.values().append_value(3);
        value_builder.append(true);

        let values_array = Arc::new(value_builder.finish());

        // Call make_map_batch - should succeed
        let result = make_map_batch(
            vec![
                ColumnarValue::Array(keys_array),
                ColumnarValue::Array(values_array),
            ],
            2,
        );

        assert!(
            result.is_ok(),
            "Should handle LargeList inputs correctly: {:?}",
            result.err()
        );

        // Verify the result
        let ColumnarValue::Array(map_array) = result.unwrap() else {
            panic!("Expected Array result")
        };

        assert_eq!(map_array.len(), 2, "Should have 2 maps");
        assert!(!map_array.is_null(0), "First map should not be NULL");
        assert!(!map_array.is_null(1), "Second map should not be NULL");
    }

    #[test]
    fn test_make_map_with_fixed_size_list() {
        // Test that FixedSizeList inputs work correctly
        // This verifies the fix for FixedSizeList support in the data type check

        use arrow::array::FixedSizeListBuilder;

        // Build keys array as FixedSizeList(2): [['a', 'b'], NULL, ['c', 'd']]
        let key_values_builder = arrow::array::StringBuilder::new();
        let mut key_builder = FixedSizeListBuilder::new(key_values_builder, 2);

        // First map: ['a', 'b']
        key_builder.values().append_value("a");
        key_builder.values().append_value("b");
        key_builder.append(true);

        // Second map: NULL (entire map is NULL)
        key_builder.values().append_null();
        key_builder.values().append_null();
        key_builder.append(false);

        // Second map: ['c', 'd']
        key_builder.values().append_value("c");
        key_builder.values().append_value("d");
        key_builder.append(true);

        let keys_array = Arc::new(key_builder.finish());

        // Build values array as FixedSizeList(2): [[1, 2], [99, 100], [3, 4]]
        // The middle row should be ignored because the corresponding key row is NULL.
        let value_values_builder = arrow::array::Int32Builder::new();
        let mut value_builder = FixedSizeListBuilder::new(value_values_builder, 2);

        value_builder.values().append_value(1);
        value_builder.values().append_value(2);
        value_builder.append(true);

        value_builder.values().append_value(99);
        value_builder.values().append_value(100);
        value_builder.append(true);

        value_builder.values().append_value(3);
        value_builder.values().append_value(4);
        value_builder.append(true);

        let values_array = Arc::new(value_builder.finish());

        // Call make_map_batch - should succeed
        let result = make_map_batch(
            vec![
                ColumnarValue::Array(keys_array),
                ColumnarValue::Array(values_array),
            ],
            3,
        );

        assert!(
            result.is_ok(),
            "Should handle FixedSizeList inputs correctly: {:?}",
            result.err()
        );

        // Verify the result
        let ColumnarValue::Array(map_array) = result.unwrap() else {
            panic!("Expected Array result")
        };

        assert_eq!(map_array.len(), 3, "Should have 3 maps");
        assert!(!map_array.is_null(0), "First map should not be NULL");
        assert!(map_array.is_null(1), "Second map should be NULL");
        assert!(!map_array.is_null(2), "Third map should not be NULL");
    }
}
