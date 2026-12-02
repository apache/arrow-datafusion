// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Reexports the [`datafusion_datasource_json::source`] module, containing CSV based [`FileSource`].
//!
//! [`FileSource`]: datafusion_datasource::file::FileSource

pub use datafusion_datasource_csv::source::*;

#[cfg(test)]
mod tests {

    use std::fs::{self, File};
    use std::io::Write;
    use std::sync::Arc;

    use datafusion_datasource::TableSchema;
    use datafusion_datasource_csv::CsvFormat;
    use object_store::{ObjectStore, ObjectStoreExt};

    use crate::datasource::file_format::FileFormat;
    use crate::prelude::CsvReadOptions;
    use crate::prelude::SessionContext;
    use crate::test::partitioned_file_groups;
    use crate::test_util::aggr_test_schema;
    use datafusion_common::config::CsvOptions;
    use datafusion_common::test_util::arrow_test_data;
    use datafusion_common::test_util::batches_to_string;
    use datafusion_common::{Result, assert_batches_eq, assert_batches_sorted_eq};
    use datafusion_execution::config::SessionConfig;
    use datafusion_physical_plan::ExecutionPlan;
    use datafusion_physical_plan::metrics::MetricsSet;

    #[cfg(feature = "compression")]
    use datafusion_datasource::file_compression_type::FileCompressionType;
    use datafusion_datasource_csv::partitioned_csv_config;
    use datafusion_datasource_csv::source::CsvSource;
    use futures::{StreamExt, TryStreamExt};

    use arrow::datatypes::*;
    use bytes::Bytes;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::source::DataSourceExec;
    use insta::assert_snapshot;
    use object_store::chunked::ChunkedStore;
    use object_store::local::LocalFileSystem;
    use rstest::*;
    use tempfile::TempDir;
    use url::Url;

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_exec_with_projection(
        file_compression_type: FileCompressionType,
    ) -> Result<()> {
        use datafusion_datasource::TableSchema;

        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();
        let file_schema = aggr_test_schema();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )?;

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchema::from(&file_schema);
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type)
                .with_projection_indices(Some(vec![0, 2, 4]))?
                .build();

        assert_eq!(13, config.file_schema().fields().len());
        let csv = DataSourceExec::from_data_source(config);

        assert_eq!(3, csv.schema().fields().len());

        let mut stream = csv.execute(0, task_ctx)?;
        let batch = stream.next().await.unwrap()?;
        assert_eq!(3, batch.num_columns());
        assert_eq!(100, batch.num_rows());

        insta::allow_duplicates! {assert_snapshot!(batches_to_string(&[batch.slice(0, 5)]), @r"
        +----+-----+------------+
        | c1 | c3  | c5         |
        +----+-----+------------+
        | c  | 1   | 2033001162 |
        | d  | -40 | 706441268  |
        | b  | 29  | 994303988  |
        | a  | -85 | 1171968280 |
        | b  | -82 | 1824882165 |
        +----+-----+------------+
        ");}
        Ok(())
    }

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_exec_with_mixed_order_projection(
        file_compression_type: FileCompressionType,
    ) -> Result<()> {
        use datafusion_datasource::TableSchema;

        let cfg = SessionConfig::new().set_str("datafusion.catalog.has_header", "true");
        let session_ctx = SessionContext::new_with_config(cfg);
        let task_ctx = session_ctx.task_ctx();
        let file_schema = aggr_test_schema();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )?;

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchema::from(&file_schema);
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type.to_owned())
                .with_projection_indices(Some(vec![4, 0, 2]))?
                .build();
        assert_eq!(13, config.file_schema().fields().len());
        let csv = DataSourceExec::from_data_source(config);
        assert_eq!(3, csv.schema().fields().len());

        let mut stream = csv.execute(0, task_ctx)?;
        let batch = stream.next().await.unwrap()?;
        assert_eq!(3, batch.num_columns());
        assert_eq!(100, batch.num_rows());

        insta::allow_duplicates! {assert_snapshot!(batches_to_string(&[batch.slice(0, 5)]), @r"
        +------------+----+-----+
        | c5         | c1 | c3  |
        +------------+----+-----+
        | 2033001162 | c  | 1   |
        | 706441268  | d  | -40 |
        | 994303988  | b  | 29  |
        | 1171968280 | a  | -85 |
        | 1824882165 | b  | -82 |
        +------------+----+-----+
        ");}
        Ok(())
    }

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_exec_with_limit(
        file_compression_type: FileCompressionType,
    ) -> Result<()> {
        use datafusion_datasource::TableSchema;
        use futures::StreamExt;

        let cfg = SessionConfig::new().set_str("datafusion.catalog.has_header", "true");
        let session_ctx = SessionContext::new_with_config(cfg);
        let task_ctx = session_ctx.task_ctx();
        let file_schema = aggr_test_schema();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )?;

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchema::from(&file_schema);
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type.to_owned())
                .with_limit(Some(5))
                .build();
        assert_eq!(13, config.file_schema().fields().len());
        let csv = DataSourceExec::from_data_source(config);
        assert_eq!(13, csv.schema().fields().len());

        let mut it = csv.execute(0, task_ctx)?;
        let batch = it.next().await.unwrap()?;
        assert_eq!(13, batch.num_columns());
        assert_eq!(5, batch.num_rows());

        insta::allow_duplicates! {assert_snapshot!(batches_to_string(&[batch]), @r"
        +----+----+-----+--------+------------+----------------------+-----+-------+------------+----------------------+-------------+---------------------+--------------------------------+
        | c1 | c2 | c3  | c4     | c5         | c6                   | c7  | c8    | c9         | c10                  | c11         | c12                 | c13                            |
        +----+----+-----+--------+------------+----------------------+-----+-------+------------+----------------------+-------------+---------------------+--------------------------------+
        | c  | 2  | 1   | 18109  | 2033001162 | -6513304855495910254 | 25  | 43062 | 1491205016 | 5863949479783605708  | 0.110830784 | 0.9294097332465232  | 6WfVFBVGJSQb7FhA7E0lBwdvjfZnSW |
        | d  | 5  | -40 | 22614  | 706441268  | -7542719935673075327 | 155 | 14337 | 3373581039 | 11720144131976083864 | 0.69632107  | 0.3114712539863804  | C2GT5KVyOPZpgKVl110TyZO0NcJ434 |
        | b  | 1  | 29  | -18218 | 994303988  | 5983957848665088916  | 204 | 9489  | 3275293996 | 14857091259186476033 | 0.53840446  | 0.17909035118828576 | AyYVExXK6AR2qUTxNZ7qRHQOVGMLcz |
        | a  | 1  | -85 | -15154 | 1171968280 | 1919439543497968449  | 77  | 52286 | 774637006  | 12101411955859039553 | 0.12285209  | 0.6864391962767343  | 0keZ5G8BffGwgF2RwQD59TFzMStxCB |
        | b  | 5  | -82 | 22080  | 1824882165 | 7373730676428214987  | 208 | 34331 | 3342719438 | 3330177516592499461  | 0.82634634  | 0.40975383525297016 | Ig1QcuKsjHXkproePdERo2w0mYzIqd |
        +----+----+-----+--------+------------+----------------------+-----+-------+------------+----------------------+-------------+---------------------+--------------------------------+
        ");}

        Ok(())
    }

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_exec_with_missing_column(
        file_compression_type: FileCompressionType,
    ) -> Result<()> {
        use datafusion_datasource::TableSchema;

        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();
        let file_schema = aggr_test_schema_with_missing_col();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )?;

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchema::from(&file_schema);
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type.to_owned())
                .with_limit(Some(5))
                .build();
        assert_eq!(14, config.file_schema().fields().len());
        let csv = DataSourceExec::from_data_source(config);
        assert_eq!(14, csv.schema().fields().len());

        // errors due to https://github.com/apache/datafusion/issues/4918
        let mut it = csv.execute(0, task_ctx)?;
        let err = it.next().await.unwrap().unwrap_err().strip_backtrace();
        assert_eq!(
            err,
            "Arrow error: Csv error: incorrect number of fields for line 1, expected 14 got 13"
        );
        Ok(())
    }

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_exec_with_partition(
        file_compression_type: FileCompressionType,
    ) -> Result<()> {
        use datafusion_common::ScalarValue;
        use datafusion_datasource::TableSchemaBuilder;

        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();
        let file_schema = aggr_test_schema();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let mut file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )?;
        // Add partition columns / values
        file_groups[0][0].partition_values = vec![ScalarValue::from("2021-10-26")];

        let num_file_schema_fields = file_schema.fields().len();

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchemaBuilder::from(&file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new(
                "date",
                DataType::Utf8,
                false,
            ))])
            .build();
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type.to_owned())
                // We should be able to project on the partition column
                // Which is supposed to be after the file fields
                .with_projection_indices(Some(vec![0, num_file_schema_fields]))?
                .build();

        // we don't have `/date=xx/` in the path but that is ok because
        // partitions are resolved during scan anyway

        assert_eq!(13, config.file_schema().fields().len());
        let csv = DataSourceExec::from_data_source(config);
        assert_eq!(2, csv.schema().fields().len());

        let mut it = csv.execute(0, task_ctx)?;
        let batch = it.next().await.unwrap()?;
        assert_eq!(2, batch.num_columns());
        assert_eq!(100, batch.num_rows());

        insta::allow_duplicates! {assert_snapshot!(batches_to_string(&[batch.slice(0, 5)]), @r"
        +----+------------+
        | c1 | date       |
        +----+------------+
        | c  | 2021-10-26 |
        | d  | 2021-10-26 |
        | b  | 2021-10-26 |
        | a  | 2021-10-26 |
        | b  | 2021-10-26 |
        +----+------------+
        ");}

        let metrics = csv.metrics().expect("doesn't found metrics");
        let time_elapsed_processing = get_value(&metrics, "time_elapsed_processing");
        assert!(
            time_elapsed_processing > 0,
            "Expected time_elapsed_processing greater than 0",
        );
        Ok(())
    }

    /// Generate CSV partitions within the supplied directory
    fn populate_csv_partitions(
        tmp_dir: &TempDir,
        partition_count: usize,
        file_extension: &str,
    ) -> Result<SchemaRef> {
        // define schema for data source (csv file)
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::UInt32, false),
            Field::new("c2", DataType::UInt64, false),
            Field::new("c3", DataType::Boolean, false),
        ]));

        // generate a partitioned file
        for partition in 0..partition_count {
            let filename = format!("partition-{partition}.{file_extension}");
            let file_path = tmp_dir.path().join(filename);
            let mut file = File::create(file_path)?;

            // generate some data
            for i in 0..=10 {
                let data = format!("{},{},{}\n", partition, i, i % 2 == 0);
                file.write_all(data.as_bytes())?;
            }
        }

        Ok(schema)
    }

    async fn test_additional_stores(
        file_compression_type: FileCompressionType,
        store: Arc<dyn ObjectStore>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let url = Url::parse("file://").unwrap();
        ctx.register_object_store(&url, store.clone());

        let task_ctx = ctx.task_ctx();

        let file_schema = aggr_test_schema();
        let path = format!("{}/csv", arrow_test_data());
        let filename = "aggregate_test_100.csv";
        let tmp_dir = TempDir::new()?;
        let csv_format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default());

        let file_groups = partitioned_file_groups(
            path.as_str(),
            filename,
            1,
            &csv_format,
            file_compression_type.to_owned(),
            tmp_dir.path(),
        )
        .unwrap();

        let options = CsvOptions {
            has_header: Some(true),
            delimiter: b',',
            quote: b'"',
            ..Default::default()
        };
        let table_schema = TableSchema::from(&file_schema);
        let source =
            Arc::new(CsvSource::new(table_schema.clone()).with_csv_options(options));
        let config =
            FileScanConfigBuilder::from(partitioned_csv_config(file_groups, source)?)
                .with_file_compression_type(file_compression_type.to_owned())
                .build();
        let csv = DataSourceExec::from_data_source(config);

        let it = csv.execute(0, task_ctx).unwrap();
        let batches: Vec<_> = it.try_collect().await.unwrap();

        let total_rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();

        assert_eq!(total_rows, 100);
        Ok(())
    }

    #[rstest(
        file_compression_type,
        case(FileCompressionType::UNCOMPRESSED),
        case(FileCompressionType::GZIP),
        case(FileCompressionType::BZIP2),
        case(FileCompressionType::XZ),
        case(FileCompressionType::ZSTD)
    )]
    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn test_chunked_csv(
        file_compression_type: FileCompressionType,
        #[values(10, 20, 30, 40)] chunk_size: usize,
    ) -> Result<()> {
        test_additional_stores(
            file_compression_type,
            Arc::new(ChunkedStore::new(
                Arc::new(LocalFileSystem::new()),
                chunk_size,
            )),
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_no_trailing_delimiter() {
        let session_ctx = SessionContext::new();
        let store = object_store::memory::InMemory::new();

        let data = Bytes::from("a,b\n1,2\n3,4");
        let path = object_store::path::Path::from("a.csv");
        store.put(&path, data.into()).await.unwrap();

        let url = Url::parse("memory://").unwrap();
        session_ctx.register_object_store(&url, Arc::new(store));

        let df = session_ctx
            .read_csv("memory:///", CsvReadOptions::new())
            .await
            .unwrap();

        let result = df.collect().await.unwrap();

        assert_snapshot!(batches_to_string(&result), @r"
        +---+---+
        | a | b |
        +---+---+
        | 1 | 2 |
        | 3 | 4 |
        +---+---+
        ");
    }

    #[tokio::test]
    async fn test_terminator() {
        let session_ctx = SessionContext::new();
        let store = object_store::memory::InMemory::new();

        let data = Bytes::from("a,b\r1,2\r3,4");
        let path = object_store::path::Path::from("a.csv");
        store.put(&path, data.into()).await.unwrap();

        let url = Url::parse("memory://").unwrap();
        session_ctx.register_object_store(&url, Arc::new(store));

        let df = session_ctx
            .read_csv("memory:///", CsvReadOptions::new().terminator(Some(b'\r')))
            .await
            .unwrap();

        let result = df.collect().await.unwrap();

        assert_snapshot!(batches_to_string(&result),@r"
        +---+---+
        | a | b |
        +---+---+
        | 1 | 2 |
        | 3 | 4 |
        +---+---+
        ");

        let e = session_ctx
            .read_csv("memory:///", CsvReadOptions::new().terminator(Some(b'\n')))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert_eq!(
            e.strip_backtrace(),
            "Arrow error: Csv error: incorrect number of fields for line 1, expected 2 got more than 2"
        )
    }

    #[tokio::test]
    async fn test_create_external_table_with_terminator() -> Result<()> {
        let ctx = SessionContext::new();
        ctx.sql(
            r#"
            CREATE EXTERNAL TABLE t1 (
            col1 TEXT,
            col2 TEXT
            ) STORED AS CSV
            LOCATION 'tests/data/cr_terminator.csv'
            OPTIONS ('format.terminator' E'\r', 'format.has_header' 'true');
    "#,
        )
        .await?
        .collect()
        .await?;

        let df = ctx.sql(r#"select * from t1"#).await?.collect().await?;
        assert_snapshot!(batches_to_string(&df),@r"
        +------+--------+
        | col1 | col2   |
        +------+--------+
        | id0  | value0 |
        | id1  | value1 |
        | id2  | value2 |
        | id3  | value3 |
        +------+--------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn test_create_external_table_with_terminator_with_newlines_in_values()
    -> Result<()> {
        let ctx = SessionContext::new();
        ctx.sql(r#"
            CREATE EXTERNAL TABLE t1 (
            col1 TEXT,
            col2 TEXT
            ) STORED AS CSV
            LOCATION 'tests/data/newlines_in_values_cr_terminator.csv'
            OPTIONS ('format.terminator' E'\r', 'format.has_header' 'true', 'format.newlines_in_values' 'true');
    "#).await?.collect().await?;

        let df = ctx.sql(r#"select * from t1"#).await?.collect().await?;
        let expected = [
            "+-------+-----------------------------+",
            "| col1  | col2                        |",
            "+-------+-----------------------------+",
            "| 1     | hello\rworld                 |",
            "| 2     | something\relse              |",
            "| 3     | \rmany\rlines\rmake\rgood test\r |",
            "| 4     | unquoted                    |",
            "| value | end                         |",
            "+-------+-----------------------------+",
        ];
        assert_batches_eq!(expected, &df);
        Ok(())
    }

    #[tokio::test]
    async fn write_csv_results_error_handling() -> Result<()> {
        let ctx = SessionContext::new();

        // register a local file system object store
        let tmp_dir = TempDir::new()?;
        let local = Arc::new(LocalFileSystem::new_with_prefix(&tmp_dir)?);
        let local_url = Url::parse("file://local").unwrap();
        ctx.register_object_store(&local_url, local);
        let options = CsvReadOptions::default()
            .schema_infer_max_records(2)
            .has_header(true);
        let df = ctx.read_csv("tests/data/corrupt.csv", options).await?;

        let out_dir_url = "file://local/out";
        let e = df
            .write_csv(
                out_dir_url,
                crate::dataframe::DataFrameWriteOptions::new(),
                None,
            )
            .await
            .expect_err("should fail because input file does not match inferred schema");
        assert_eq!(
            e.strip_backtrace(),
            "Arrow error: Parser error: Error while parsing value 'd' as type 'Int64' for column 0 at line 4. Row data: '[d,4]'"
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_csv_results() -> Result<()> {
        // create partitioned input file and context
        let tmp_dir = TempDir::new()?;
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(8)
                .set_str("datafusion.catalog.has_header", "false"),
        );

        let schema = populate_csv_partitions(&tmp_dir, 8, ".csv")?;

        // register csv file with the execution context
        ctx.register_csv(
            "test",
            tmp_dir.path().to_str().unwrap(),
            CsvReadOptions::new().schema(&schema),
        )
        .await?;

        // register a local file system object store
        let tmp_dir = TempDir::new()?;
        let local = Arc::new(LocalFileSystem::new_with_prefix(&tmp_dir)?);
        let local_url = Url::parse("file://local").unwrap();

        ctx.register_object_store(&local_url, local);

        // execute a simple query and write the results to CSV
        let out_dir = tmp_dir.as_ref().to_str().unwrap().to_string() + "/out/";
        let out_dir_url = "file://local/out/";
        let df = ctx.sql("SELECT c1, c2 FROM test").await?;
        df.write_csv(
            out_dir_url,
            crate::dataframe::DataFrameWriteOptions::new(),
            None,
        )
        .await?;

        // create a new context and verify that the results were saved to a partitioned csv file
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().set_str("datafusion.catalog.has_header", "false"),
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::UInt32, false),
            Field::new("c2", DataType::UInt64, false),
        ]));

        // get name of first part
        let paths = fs::read_dir(&out_dir).unwrap();
        let mut part_0_name: String = "".to_owned();
        for path in paths {
            let path = path.unwrap();
            let name = path
                .path()
                .file_name()
                .expect("Should be a file name")
                .to_str()
                .expect("Should be a str")
                .to_owned();
            if name.ends_with("_0.csv") {
                part_0_name = name;
                break;
            }
        }

        assert!(
            !part_0_name.is_empty(),
            "Did not find part_0 in csv output files!"
        );
        // register each partition as well as the top level dir
        let csv_read_option = CsvReadOptions::new().schema(&schema).has_header(false);
        ctx.register_csv(
            "part0",
            &format!("{out_dir}/{part_0_name}"),
            csv_read_option.clone(),
        )
        .await?;
        ctx.register_csv("allparts", &out_dir, csv_read_option)
            .await?;

        let part0 = ctx.sql("SELECT c1, c2 FROM part0").await?.collect().await?;
        let allparts = ctx
            .sql("SELECT c1, c2 FROM allparts")
            .await?
            .collect()
            .await?;

        let allparts_count: usize = allparts.iter().map(|batch| batch.num_rows()).sum();

        assert_eq!(part0[0].schema(), allparts[0].schema());

        assert_eq!(allparts_count, 80);

        Ok(())
    }

    fn get_value(metrics: &MetricsSet, metric_name: &str) -> usize {
        match metrics.sum_by_name(metric_name) {
            Some(v) => v.as_usize(),
            _ => {
                panic!(
                    "Expected metric not found. Looking for '{metric_name}' in\n\n{metrics:#?}"
                );
            }
        }
    }

    /// Get the schema for the aggregate_test_* csv files with an additional filed not present in the files.
    fn aggr_test_schema_with_missing_col() -> SchemaRef {
        let fields =
            Fields::from_iter(aggr_test_schema().fields().iter().cloned().chain(
                std::iter::once(Arc::new(Field::new(
                    "missing_col",
                    DataType::Int64,
                    true,
                ))),
            ));

        let schema = Schema::new(fields);

        Arc::new(schema)
    }

    /// Files sharing the table `(a INT, b TEXT, c INT, d TEXT)` but written
    /// with different header layouts
    const HEADER_LAYOUT_FILES: [(&str, &str); 3] = [
        ("full.csv", "a,b,c,d\n1,x,10,p\n4,y,40,s\n"),
        ("missing_middle.csv", "a,d\n2,q\n5,t\n"),
        ("reordered.csv", "d,extra,c,a\nr,ignored,30,3\n"),
    ];

    #[derive(Debug, Clone, Copy)]
    enum HeaderLayoutRead {
        Local,
        /// Tiny object store chunks so the header spans several chunks
        Chunked,
        /// Byte-range partitions that start mid-file
        Repartitioned,
    }

    fn write_header_layout_files(dir: &std::path::Path) -> Result<()> {
        for (name, contents) in HEADER_LAYOUT_FILES {
            fs::write(dir.join(name), contents)?;
        }
        Ok(())
    }

    fn header_layout_ctx(read: HeaderLayoutRead) -> SessionContext {
        let ctx = match read {
            HeaderLayoutRead::Local | HeaderLayoutRead::Chunked => SessionContext::new(),
            HeaderLayoutRead::Repartitioned => SessionContext::new_with_config(
                SessionConfig::new()
                    .with_target_partitions(4)
                    .with_repartition_file_min_size(1),
            ),
        };
        if matches!(read, HeaderLayoutRead::Chunked) {
            ctx.register_object_store(
                &Url::parse("file://").unwrap(),
                Arc::new(ChunkedStore::new(Arc::new(LocalFileSystem::new()), 3)),
            );
        }
        ctx
    }

    async fn header_layout_table(
        ctx: &SessionContext,
        location: &str,
        options: &str,
    ) -> Result<()> {
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE t (a INT, b TEXT, c INT, d TEXT) \
             STORED AS CSV LOCATION '{location}' \
             OPTIONS ('format.has_header' 'true'{options})"
        ))
        .await?
        .collect()
        .await?;
        Ok(())
    }

    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[case::repartitioned(HeaderLayoutRead::Repartitioned)]
    #[tokio::test]
    async fn csv_match_columns_by_header(#[case] read: HeaderLayoutRead) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        write_header_layout_files(tmp_dir.path())?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true'",
        )
        .await?;

        let plan = ctx
            .sql("SELECT * FROM t")
            .await?
            .create_physical_plan()
            .await?;
        let plan = datafusion_physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(plan.contains("match_columns_by_header=true"), "{plan}");
        if matches!(read, HeaderLayoutRead::Repartitioned) {
            assert!(plan.contains("missing_middle.csv:"), "{plan}");
        }

        let all = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        let projected = ctx
            .sql("SELECT d, c FROM t ORDER BY d")
            .await?
            .collect()
            .await?;
        let missing_only = ctx
            .sql("SELECT count(b), count(*) FROM t")
            .await?
            .collect()
            .await?;

        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&all), @r"
            +---+---+----+---+
            | a | b | c  | d |
            +---+---+----+---+
            | 1 | x | 10 | p |
            | 2 |   |    | q |
            | 3 |   | 30 | r |
            | 4 | y | 40 | s |
            | 5 |   |    | t |
            +---+---+----+---+
            ");
            assert_snapshot!(batches_to_string(&projected), @r"
            +---+----+
            | d | c  |
            +---+----+
            | p | 10 |
            | q |    |
            | r | 30 |
            | s | 40 |
            | t |    |
            +---+----+
            ");
            assert_snapshot!(batches_to_string(&missing_only), @r"
            +------------+----------+
            | count(t.b) | count(*) |
            +------------+----------+
            | 2          | 5        |
            +------------+----------+
            ");
        }
        Ok(())
    }

    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[case::repartitioned(HeaderLayoutRead::Repartitioned)]
    #[tokio::test]
    async fn csv_match_columns_by_header_with_comments(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(
            tmp_dir.path().join("a.csv"),
            "# generated\n# by test\nd,c,a\nr,30,3\n# trailing\ns,40,4\n",
        )?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.comment' '#'",
        )
        .await?;

        let batches = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&batches), @r"
            +---+---+----+---+
            | a | b | c  | d |
            +---+---+----+---+
            | 3 |   | 30 | r |
            | 4 |   | 40 | s |
            +---+---+----+---+
            ");
        }
        Ok(())
    }

    /// The header is found the way the CSV parser finds it: after a UTF-8
    /// BOM, comment lines and blank lines
    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[case::repartitioned(HeaderLayoutRead::Repartitioned)]
    #[tokio::test]
    async fn csv_match_columns_by_header_with_bom_and_blank_lines(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(
            tmp_dir.path().join("a.csv"),
            "\u{feff}# generated\n\n\r\nd,c,a\nr,30,3\n\ns,40,4\n",
        )?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.comment' '#'",
        )
        .await?;

        let batches = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&batches), @r"
            +---+---+----+---+
            | a | b | c  | d |
            +---+---+----+---+
            | 3 |   | 30 | r |
            | 4 |   | 40 | s |
            +---+---+----+---+
            ");
        }
        Ok(())
    }

    /// Wherever a file is split into two byte ranges, exactly one of them
    /// skips the header row
    #[rstest]
    #[case::bom("\u{feff}a,b\n1,x\n2,y\n")]
    #[case::carriage_return_blank_line("\ra,b\n1,x\n2,y\n")]
    #[case::blank_line("\na,b\n1,x\n2,y\n")]
    #[case::comment("# c\na,b\n1,x\n2,y\n")]
    #[case::no_prefix("a,b\n1,x\n2,y\n")]
    #[tokio::test]
    async fn csv_match_columns_by_header_with_any_range_split(
        #[case] contents: &str,
    ) -> Result<()> {
        use datafusion_datasource::PartitionedFile;
        use datafusion_datasource::file_groups::FileGroup;

        let tmp_dir = TempDir::new()?;
        let path = tmp_dir.path().join("a.csv");
        fs::write(&path, contents)?;
        let path = object_store::path::Path::from_filesystem_path(path.as_path())?;
        let size = contents.len() as u64;

        let table_schema = TableSchema::from(&Arc::new(Schema::new(vec![
            Field::new("b", DataType::Utf8, true),
            Field::new("a", DataType::Int32, true),
        ])));
        let options = CsvOptions {
            has_header: Some(true),
            comment: Some(b'#'),
            ..Default::default()
        };
        let source = Arc::new(
            CsvSource::new(table_schema)
                .with_csv_options(options)
                .with_match_columns_by_header(true),
        );

        for split in 1..contents.len() as i64 {
            let file_groups = [(0, split), (split, size as i64)]
                .into_iter()
                .map(|(start, end)| {
                    FileGroup::new(vec![
                        PartitionedFile::new(path.to_string(), size)
                            .with_range(start, end),
                    ])
                })
                .collect();
            let config = partitioned_csv_config(file_groups, source.clone())?;
            let csv = DataSourceExec::from_data_source(config);
            let batches =
                datafusion_physical_plan::collect(csv, SessionContext::new().task_ctx())
                    .await?;
            assert_batches_sorted_eq!(
                [
                    "+---+---+",
                    "| b | a |",
                    "+---+---+",
                    "| x | 1 |",
                    "| y | 2 |",
                    "+---+---+",
                ],
                &batches
            );
        }
        Ok(())
    }

    /// A terminator inside a quoted header field does not end the header
    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[tokio::test]
    async fn csv_match_columns_by_header_with_quoted_terminator(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(
            tmp_dir.path().join("a.csv"),
            "\"x;y\",c,a;\"p;q\",30,3;s,40,4;",
        )?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.terminator' ';'",
        )
        .await?;

        let batches = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&batches), @r"
            +---+---+----+---+
            | a | b | c  | d |
            +---+---+----+---+
            | 3 |   | 30 |   |
            | 4 |   | 40 |   |
            +---+---+----+---+
            ");
        }
        Ok(())
    }

    #[tokio::test]
    async fn csv_match_columns_by_header_with_truncated_rows() -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(tmp_dir.path().join("a.csv"), "d,a,c\nr,1,10\ns,2\n")?;

        let ctx = SessionContext::new();
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.truncated_rows' 'true'",
        )
        .await?;

        let batches = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        assert_snapshot!(batches_to_string(&batches), @r"
        +---+---+----+---+
        | a | b | c  | d |
        +---+---+----+---+
        | 1 |   | 10 | r |
        | 2 |   |    | s |
        +---+---+----+---+
        ");
        Ok(())
    }

    /// A quoted empty header names a column that is not in the table, so it is
    /// not read positionally into `a`
    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[tokio::test]
    async fn csv_match_columns_by_header_quoted_empty_header(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(tmp_dir.path().join("a.csv"), "\"\"\n42\n")?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true'",
        )
        .await?;

        let batches = ctx.sql("SELECT * FROM t").await?.collect().await?;
        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&batches), @r"
            +---+---+---+---+
            | a | b | c | d |
            +---+---+---+---+
            |   |   |   |   |
            +---+---+---+---+
            ");
        }
        Ok(())
    }

    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[tokio::test]
    async fn csv_match_columns_by_header_comment_only_file(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(tmp_dir.path().join("a.csv"), "# only\n# comments\n")?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.comment' '#'",
        )
        .await?;

        let batches = ctx.sql("SELECT * FROM t").await?.collect().await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        Ok(())
    }

    /// The first occurrence of a duplicated header name is read and the
    /// second is never parsed
    #[rstest]
    #[case::local(HeaderLayoutRead::Local)]
    #[case::chunked(HeaderLayoutRead::Chunked)]
    #[tokio::test]
    async fn csv_match_columns_by_header_duplicate_header(
        #[case] read: HeaderLayoutRead,
    ) -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(tmp_dir.path().join("a.csv"), "a,a\n1,not_an_int\n")?;

        let ctx = header_layout_ctx(read);
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true'",
        )
        .await?;

        let batches = ctx.sql("SELECT * FROM t").await?.collect().await?;
        insta::allow_duplicates! {
            assert_snapshot!(batches_to_string(&batches), @r"
            +---+---+---+---+
            | a | b | c | d |
            +---+---+---+---+
            | 1 |   |   |   |
            +---+---+---+---+
            ");
        }
        Ok(())
    }

    #[tokio::test]
    async fn csv_columns_mapped_by_position_by_default() -> Result<()> {
        let tmp_dir = TempDir::new()?;
        fs::write(tmp_dir.path().join("a.csv"), "a,d\n2,q\n")?;

        let ctx = SessionContext::new();
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.truncated_rows' 'true'",
        )
        .await?;

        let batches = ctx.sql("SELECT * FROM t").await?.collect().await?;
        assert_snapshot!(batches_to_string(&batches), @r"
        +---+---+---+---+
        | a | b | c | d |
        +---+---+---+---+
        | 2 | q |   |   |
        +---+---+---+---+
        ");
        Ok(())
    }

    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn csv_match_columns_by_header_gzip() -> Result<()> {
        use flate2::Compression;
        use flate2::write::GzEncoder;

        let tmp_dir = TempDir::new()?;
        for (name, contents) in HEADER_LAYOUT_FILES {
            let file = File::create(tmp_dir.path().join(format!("{name}.gz")))?;
            let mut encoder = GzEncoder::new(file, Compression::default());
            encoder.write_all(contents.as_bytes())?;
            encoder.finish()?;
        }

        let ctx = SessionContext::new();
        header_layout_table(
            &ctx,
            &format!("{}/", tmp_dir.path().display()),
            ", 'format.match_columns_by_header' 'true', 'format.compression' 'gzip'",
        )
        .await?;

        let batches = ctx
            .sql("SELECT * FROM t ORDER BY a")
            .await?
            .collect()
            .await?;
        assert_snapshot!(batches_to_string(&batches), @r"
        +---+---+----+---+
        | a | b | c  | d |
        +---+---+----+---+
        | 1 | x | 10 | p |
        | 2 |   |    | q |
        | 3 |   | 30 | r |
        | 4 | y | 40 | s |
        | 5 |   |    | t |
        +---+---+----+---+
        ");
        Ok(())
    }
}
