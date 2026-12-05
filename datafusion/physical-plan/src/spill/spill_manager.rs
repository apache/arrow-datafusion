// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Define the `SpillManager` struct, which is responsible for reading and writing `RecordBatch`es to raw files based on the provided configurations.

use super::{SpillReaderStream, in_progress_spill_file::InProgressSpillFile};
use crate::coop::cooperative;
use crate::{common::spawn_buffered, metrics::SpillMetrics};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result, config::SpillCompression};
use datafusion_execution::SendableRecordBatchStream;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_execution::spill_file::SpillFile;
use log::debug;
use std::borrow::Borrow;
use std::sync::Arc;

/// The `SpillManager` is responsible for the following tasks:
/// - Reading and writing `RecordBatch`es to raw files based on the provided configurations.
/// - Updating the associated metrics.
///
/// Note: The caller (external operators such as `SortExec`) is responsible for interpreting the spilled files.
/// For example, all records within the same spill file are ordered according to a specific order.
#[derive(Debug, Clone)]
pub struct SpillManager {
    env: Arc<RuntimeEnv>,
    pub(crate) metrics: SpillMetrics,
    schema: SchemaRef,
    /// Number of batches to buffer in memory during disk reads
    batch_read_buffer_capacity: usize,
    /// general-purpose compression options
    pub(crate) compression: SpillCompression,
    /// See [`Self::with_max_batch_bytes`]
    max_batch_bytes: Option<usize>,
}

impl SpillManager {
    pub fn new(env: Arc<RuntimeEnv>, metrics: SpillMetrics, schema: SchemaRef) -> Self {
        Self {
            env,
            metrics,
            schema,
            batch_read_buffer_capacity: 2,
            compression: SpillCompression::default(),
            max_batch_bytes: None,
        }
    }

    pub fn with_batch_read_buffer_capacity(
        mut self,
        batch_read_buffer_capacity: usize,
    ) -> Self {
        self.batch_read_buffer_capacity = batch_read_buffer_capacity;
        self
    }

    pub fn with_compression_type(mut self, spill_compression: SpillCompression) -> Self {
        self.compression = spill_compression;
        self
    }

    /// Bounds the in-memory size of each batch written through this manager, or `None`
    /// for no bound.
    ///
    /// A batch is bounded by `batch_size` rows, so with wide rows it can be very large in
    /// bytes. A reader must decode each spilled batch whole, and a merge of spill files
    /// reserves memory for the largest batch of each file (`max_record_batch_memory`).
    /// With a bound, a larger batch is split into row ranges of at most this size (best
    /// effort: one row, or rows that share data, can be larger), and each range is written
    /// as its own IPC message.
    /// Row order is kept, but one appended batch can come back as several batches, so a
    /// reader that expects one batch per append (such as [`crate::spill::spill_pool`])
    /// must not use a bounded manager.
    pub(crate) fn with_max_batch_bytes(mut self, max_batch_bytes: Option<usize>) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    /// See [`Self::with_max_batch_bytes`]
    pub(crate) fn max_batch_bytes(&self) -> Option<usize> {
        self.max_batch_bytes
    }

    /// The size this manager records for a written `batch`, to compare a batch read back
    /// with `max_record_batch_memory`. A bounded manager counts the IPC padding too (see
    /// [`super::spill_pieces::recorded_size`]).
    pub(crate) fn recorded_size(&self, batch: &RecordBatch) -> Result<usize> {
        if self.max_batch_bytes.is_some() {
            super::spill_pieces::recorded_size(
                batch,
                self.compression != SpillCompression::Uncompressed,
            )
        } else {
            batch.get_sliced_size()
        }
    }

    /// The size recorded for a piece of `size` bytes (see [`Self::recorded_size`]) that
    /// was written as `written` bytes.
    ///
    /// The compressed IPC writer writes a buffer that does not get smaller as it is. The
    /// reader keeps such a buffer as a slice of the whole message, so the decoded batch
    /// also holds the message, which is at most `written` bytes. For example, the offsets
    /// of a list of compressible strings stay uncompressed. A bounded manager adds
    /// `written` for a compressed file, so that the recorded size stays an upper bound.
    /// It is too large by the uncompressed buffers, at most twice the decoded size.
    /// An unbounded manager records `size`.
    pub(crate) fn read_back_size(&self, size: usize, written: usize) -> usize {
        if self.max_batch_bytes.is_some()
            && self.compression != SpillCompression::Uncompressed
        {
            size + written
        } else {
            size
        }
    }

    /// Returns the schema for batches managed by this SpillManager
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn env(&self) -> &RuntimeEnv {
        &self.env
    }

    /// Creates a temporary file for in-progress operations, returning an error
    /// message if file creation fails. The file can be used to append batches
    /// incrementally and then finish the file when done.
    pub fn create_in_progress_file(
        &self,
        request_msg: &str,
    ) -> Result<InProgressSpillFile> {
        let temp_file = self.env.disk_manager.create_tmp_file(request_msg)?;
        Ok(InProgressSpillFile::new(Arc::new(self.clone()), temp_file))
    }

    /// Spill input `batches` into a single file in an atomic operation. If it is
    /// intended to incrementally write in-memory batches into the same spill file,
    /// use [`Self::create_in_progress_file`] instead.
    /// None is returned if no batches are spilled.
    ///
    /// # Errors
    /// - Returns an error if spilling would exceed the disk usage limit configured
    ///   by `max_temp_directory_size` in `DiskManager`
    pub fn spill_record_batch_and_finish(
        &self,
        batches: &[RecordBatch],
        request_msg: &str,
    ) -> Result<Option<Arc<dyn SpillFile>>> {
        let mut in_progress_file = self.create_in_progress_file(request_msg)?;

        for batch in batches {
            in_progress_file.append_batch(batch)?;
        }

        in_progress_file.finish()
    }

    /// Spill an iterator of `RecordBatch`es to disk and return the spill file and the size of the largest batch in memory
    /// Note that this expects the caller to provide *non-sliced* batches, so the memory calculation of each batch is accurate.
    pub(crate) fn spill_record_batch_iter_and_return_max_batch_memory(
        &self,
        mut iter: impl Iterator<Item = Result<impl Borrow<RecordBatch>>>,
        request_description: &str,
    ) -> Result<Option<(Arc<dyn SpillFile>, usize)>> {
        let mut in_progress_file = self.create_in_progress_file(request_description)?;

        let mut max_record_batch_size = 0;

        iter.try_for_each(|batch| {
            let batch = batch?;
            let borrowed = batch.borrow();
            if borrowed.num_rows() == 0 {
                return Ok(());
            }
            let gc_sliced_size = in_progress_file.append_batch(borrowed)?;
            max_record_batch_size = max_record_batch_size.max(gc_sliced_size);
            Result::<_, DataFusionError>::Ok(())
        })?;

        let file = in_progress_file.finish()?;

        Ok(file.map(|f| (f, max_record_batch_size)))
    }

    /// Spill a stream of `RecordBatch`es and return the file, maximum batch memory,
    /// and maximum batch row count.
    pub(crate) async fn spill_record_batch_stream_and_return_max_batch_stats(
        &self,
        stream: &mut SendableRecordBatchStream,
        request_description: &str,
    ) -> Result<Option<(Arc<dyn SpillFile>, usize, usize)>> {
        use futures::StreamExt;

        let mut in_progress_file = self.create_in_progress_file(request_description)?;

        let result = async {
            let mut max_record_batch_size = 0;
            let mut max_batch_rows = 0;

            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let stats = in_progress_file
                    .append_batch_async_with_stats(&batch)
                    .await?;

                max_record_batch_size = max_record_batch_size.max(stats.memory_size);
                max_batch_rows = max_batch_rows.max(stats.rows);
            }

            let file = in_progress_file.finish_async().await?;

            Ok(file.map(|f| (f, max_record_batch_size, max_batch_rows)))
        }
        .await;

        if result.is_err()
            && let Err(error) = in_progress_file.abort_async().await
        {
            debug!("Failed to abort in-progress stream spill: {error}");
        }

        result
    }

    /// Reads a spill file as a stream. The file must be created by the current
    /// `SpillManager`; otherwise an error will be returned.
    ///
    /// Output is produced in FIFO order: the batch appended first is read first.
    ///
    /// # Arg `max_record_batch_memory`
    ///
    /// Most callers should pass `None`. This is mainly useful for the
    /// memory-limited sort-preserving merge path.
    ///
    /// When provided, this value is used only as a validation hint. If a
    /// decoded batch exceeds this threshold, a debug-level log message is
    /// emitted.
    ///
    /// That path uses the maximum spilled batch size to conservatively estimate
    /// the merge degree when merging multiple sorted runs.
    pub fn read_spill_as_stream(
        &self,
        spill_file_path: Arc<dyn SpillFile>,
        max_record_batch_memory: Option<usize>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = Box::pin(cooperative(SpillReaderStream::new(
            Arc::clone(&self.schema),
            spill_file_path,
            max_record_batch_memory,
        )?));

        Ok(spawn_buffered(stream, self.batch_read_buffer_capacity))
    }

    /// Same as `read_spill_as_stream`, but without buffering.
    pub fn read_spill_as_stream_unbuffered(
        &self,
        spill_file_path: Arc<dyn SpillFile>,
        max_record_batch_memory: Option<usize>,
    ) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(cooperative(SpillReaderStream::new(
            Arc::clone(&self.schema),
            spill_file_path,
            max_record_batch_memory,
        )?)))
    }
}

pub(crate) trait GetSlicedSize {
    /// Returns the size of the `RecordBatch` when sliced.
    /// Note: if multiple arrays or even a single array share the same data buffers, we may double count each buffer.
    /// Therefore, make sure we call gc() or gc_view_arrays() before using this method.
    fn get_sliced_size(&self) -> Result<usize>;
}

impl GetSlicedSize for RecordBatch {
    fn get_sliced_size(&self) -> Result<usize> {
        let mut total = 0;
        for array in self.columns() {
            let data = array.to_data();
            // Since https://github.com/apache/arrow-rs/issues/8230 this also
            // accounts for the variadic data buffers retained by view arrays
            total += data.get_slice_memory_size()?;
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::SpillManager;
    use crate::common::collect;
    use crate::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
    use crate::spill::{get_record_batch_memory_size, spill_manager::GetSlicedSize};
    use crate::stream::RecordBatchStreamAdapter;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::{
        array::{ArrayRef, Int32Array, StringArray, StringViewArray},
        record_batch::RecordBatch,
    };
    use async_trait::async_trait;
    use bytes::Bytes;
    use datafusion_common::{DataFusionError, Result, not_impl_err};
    use datafusion_execution::disk_manager::DiskManagerBuilder;
    use datafusion_execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion_execution::{
        AsyncSpillWriter, SendableRecordBatchStream, SpillFile, SpillWriter,
        TempFileFactory,
    };
    use futures::Stream;
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct AbortTrackingTempFileFactory {
        abort_count: Arc<AtomicUsize>,
    }

    impl TempFileFactory for AbortTrackingTempFileFactory {
        fn create_temp_file(&self, _description: &str) -> Result<Arc<dyn SpillFile>> {
            Ok(Arc::new(AbortTrackingSpillFile {
                abort_count: Arc::clone(&self.abort_count),
            }))
        }
    }

    struct AbortTrackingSpillFile {
        abort_count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SpillFile for AbortTrackingSpillFile {
        fn path(&self) -> Option<&Path> {
            None
        }

        fn size(&self) -> Option<u64> {
            Some(0)
        }

        fn read_stream(
            &self,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>> {
            Ok(Box::pin(futures::stream::empty()))
        }

        fn open_writer(&self) -> Result<Box<dyn SpillWriter>> {
            not_impl_err!("test backend only supports asynchronous writes")
        }

        async fn open_async_writer(&self) -> Result<Box<dyn AsyncSpillWriter>> {
            Ok(Box::new(AbortTrackingWriter {
                abort_count: Arc::clone(&self.abort_count),
            }))
        }
    }

    struct AbortTrackingWriter {
        abort_count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl AsyncSpillWriter for AbortTrackingWriter {
        async fn write_all(&mut self, _data: Bytes) -> Result<()> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<()> {
            Ok(())
        }

        async fn abort(&mut self) -> Result<()> {
            self.abort_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn build_test_spill_manager(
        env: Arc<RuntimeEnv>,
        schema: Arc<Schema>,
    ) -> SpillManager {
        let metrics = SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        SpillManager::new(env, metrics, schema)
    }

    fn build_writer_batch(schema: Arc<Schema>) -> Result<RecordBatch> {
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .map_err(Into::into)
    }

    #[tokio::test]
    async fn test_read_spill_as_stream_from_another_spill_manager_same_schema()
    -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let writer_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let reader_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let writer =
            build_test_spill_manager(Arc::clone(&env), Arc::clone(&writer_schema));
        let reader = build_test_spill_manager(env, Arc::clone(&reader_schema));
        let written_batch = build_writer_batch(Arc::clone(&writer_schema))?;

        let spill_file = writer
            .spill_record_batch_and_finish(
                std::slice::from_ref(&written_batch),
                "writer",
            )?
            .unwrap();

        // Same-schema reads through a different SpillManager currently pass
        // because only schema compatibility is validated. This is not a
        // supported usage pattern.
        let stream = reader.read_spill_as_stream(spill_file, None)?;
        assert_eq!(stream.schema(), reader_schema);

        let batches = collect(stream).await?;
        assert_eq!(batches, vec![written_batch]);

        Ok(())
    }

    #[tokio::test]
    async fn test_read_spill_as_stream_from_another_spill_manager_different_schema()
    -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let writer_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let reader_schema = Arc::new(Schema::new(vec![
            Field::new("other_id", DataType::Int32, true),
            Field::new("other_value", DataType::Utf8, true),
        ]));

        let writer =
            build_test_spill_manager(Arc::clone(&env), Arc::clone(&writer_schema));
        let reader = build_test_spill_manager(env, Arc::clone(&reader_schema));
        let written_batch = build_writer_batch(Arc::clone(&writer_schema))?;

        let spill_file = writer
            .spill_record_batch_and_finish(
                std::slice::from_ref(&written_batch),
                "writer",
            )?
            .unwrap();

        let stream = reader.read_spill_as_stream(spill_file, None)?;
        let err = collect(stream)
            .await
            .expect_err("schema mismatch should fail fast");
        let err = err.to_string();
        assert!(err.contains("Spill file schema mismatch"));
        assert!(err.contains("expected"));
        assert!(err.contains("got"));

        Ok(())
    }

    #[tokio::test]
    async fn test_stream_spill_aborts_after_input_error() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let abort_count = Arc::new(AtomicUsize::new(0));
        let disk_manager_builder = DiskManagerBuilder::default().with_temp_file_factory(
            Arc::new(AbortTrackingTempFileFactory {
                abort_count: Arc::clone(&abort_count),
            }),
        );
        let env = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(disk_manager_builder)
            .build_arc()?;
        let manager = build_test_spill_manager(env, Arc::clone(&schema));
        let batch = build_writer_batch(Arc::clone(&schema))?;
        let input = futures::stream::iter(vec![
            Ok(batch),
            Err(DataFusionError::Execution(
                "injected input stream failure".to_string(),
            )),
        ]);
        let mut stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, input));

        let error = manager
            .spill_record_batch_stream_and_return_max_batch_stats(
                &mut stream,
                "abort-test",
            )
            .await
            .err()
            .expect("the injected stream error should be returned");

        assert!(error.to_string().contains("injected input stream failure"));
        assert_eq!(abort_count.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn check_sliced_size_for_string_view_array() -> Result<()> {
        let array_length = 50;
        let short_len = 8;
        let long_len = 25;

        // Build StringViewArray that includes both inline strings and non inlined strings
        let strings: Vec<String> = (0..array_length)
            .map(|i| {
                if i % 2 == 0 {
                    "a".repeat(short_len)
                } else {
                    "b".repeat(long_len)
                }
            })
            .collect();

        let string_array = StringViewArray::from(strings);
        let array_ref: ArrayRef = Arc::new(string_array);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "strings",
                DataType::Utf8View,
                false,
            )])),
            vec![array_ref],
        )
        .unwrap();

        // We did not slice the batch, so these two memory size should be equal
        assert_eq!(
            batch.get_sliced_size().unwrap(),
            get_record_batch_memory_size(&batch)
        );

        // Slice the batch into half
        let half_batch = batch.slice(0, array_length / 2);
        // Now sliced_size is smaller because the views buffer is sliced
        assert!(
            half_batch.get_sliced_size().unwrap()
                < get_record_batch_memory_size(&half_batch)
        );
        // `get_slice_memory_size` accounts for the retained
        // variadic data buffers as well, so it matches `get_sliced_size`
        let data = arrow::array::Array::to_data(&half_batch.column(0));
        let views_sliced_size = data.get_slice_memory_size()?;
        assert_eq!(views_sliced_size, half_batch.get_sliced_size().unwrap());

        Ok(())
    }
}
