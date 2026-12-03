<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Parquet files from parquet-rs before 53.1.0

parquet-rs before 53.1.0 left out a row group's `null_count` when it was zero
([arrow-rs#6490](https://github.com/apache/arrow-rs/pull/6490)). These files
were written by parquet-rs 53.0.0 and are used by
`sqllogictest/test_files/parquet_legacy_null_counts.slt` and
`core/tests/parquet/dynamic_row_group_pruning.rs`.

Both files hold one nullable `Int64` column `v` in three row groups:
`[0, 1, 2]`, `[NULL, 100, 101]` and `[200, 201, 202]`.

| File                        | `created_by`                |
| --------------------------- | --------------------------- |
| `parquet_rs_53_0_0.parquet` | `parquet-rs version 53.0.0` |
| `custom_created_by.parquet` | `custom writer`             |

`custom_created_by.parquet` has the same data with `created_by` overridden with
`WriterProperties::set_created_by`, so DataFusion must not treat its missing
counts as zero.

## How the files were written

In a new crate with `parquet`, `arrow-array` and `arrow-schema` pinned to
`=53.0.0`:

```rust
use std::{fs::File, sync::Arc};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

fn write(path: &str, created_by: Option<&str>) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let mut props = WriterProperties::builder().set_statistics_enabled(EnabledStatistics::Chunk);
    if let Some(created_by) = created_by {
        props = props.set_created_by(created_by.to_string());
    }
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.build())).unwrap();
    for values in [
        vec![Some(0), Some(1), Some(2)],
        vec![None, Some(100), Some(101)],
        vec![Some(200), Some(201), Some(202)],
    ] {
        let values: Int64Array = values.into_iter().collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap(); // one row group per batch
    }
    writer.close().unwrap();
}

fn main() {
    write("parquet_rs_53_0_0.parquet", None);
    write("custom_created_by.parquet", Some("custom writer"));
}
```

```shell
cargo add parquet@=53.0.0 arrow-array@=53.0.0 arrow-schema@=53.0.0
cargo run --release
```
