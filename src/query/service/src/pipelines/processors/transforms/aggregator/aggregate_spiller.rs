// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::mem;
use std::sync::Arc;
use std::time::Instant;

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline_transforms::traits::Location;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use log::debug;
use log::info;
use parquet::file::metadata::RowGroupMetaData;

use crate::pipelines::processors::transforms::aggregator::SerializedPayload;
use crate::pipelines::processors::transforms::aggregator::SpilledPayload;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::Layout;
use crate::spillers::SpillAdapter;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataReader;
use crate::spillers::SpillsDataWriter;

const BYTES_PER_MIB: usize = 1024 * 1024;
/// Minimum buffered bytes before flushing an open bucket writer after a spill call, so idle
/// Parquet writers do not hold huge column buffers while avoiding tiny fragmented row groups.
const FLUSH_WRITER_MIN_BYTES: usize = 32 * BYTES_PER_MIB;
/// Target uncompressed bytes per Parquet row group when streaming batches into an open spill file.
const TARGET_ROW_GROUP_BYTES: usize = 64 * BYTES_PER_MIB;

struct PayloadWriter {
    path: String,
    writer: SpillsDataWriter,
    buffered_bytes: usize,
    target_row_group_bytes: usize,
}

impl PayloadWriter {
    fn try_create(
        prefix: &str,
        writer_pool_bytes: usize,
        target_row_group_bytes: usize,
    ) -> Result<Self> {
        let data_operator = DataOperator::instance();
        let target = SpillTarget::from_storage_params(data_operator.spill_params());
        let operator = data_operator.spill_operator();
        let buffer_pool = SpillsBufferPool::instance();
        let file_path = format!("{}/{}", prefix, GlobalUniq::unique());
        let spills_data_writer =
            buffer_pool.writer(operator, file_path.clone(), writer_pool_bytes, target)?;

        Ok(PayloadWriter {
            path: file_path,
            writer: spills_data_writer,
            buffered_bytes: 0,
            target_row_group_bytes: target_row_group_bytes.max(1),
        })
    }

    fn write_batch(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let bytes = block.memory_size();
        self.writer.write(block)?;
        self.buffered_bytes += bytes;
        if self.buffered_bytes >= self.target_row_group_bytes {
            self.flush_row_group()?;
        }
        Ok(())
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.buffered_bytes == 0 {
            return Ok(());
        }
        self.writer.flush()?;
        self.buffered_bytes = 0;
        Ok(())
    }

    fn close(self) -> Result<(String, usize, Vec<RowGroupMetaData>)> {
        let (bytes_written, row_groups) = self.writer.close()?;
        Ok((self.path, bytes_written, row_groups))
    }
}

#[derive(Default)]
struct WriteStats {
    rows: usize,
    bytes: usize,
}

impl WriteStats {
    fn add_rows(&mut self, rows: usize) {
        self.rows += rows;
    }

    fn add_bytes(&mut self, bytes: usize) {
        self.bytes += bytes;
    }

    fn take(&mut self) -> Self {
        mem::take(self)
    }
}

struct AggregatePayloadWriters {
    spill_prefix: String,
    partition_count: usize,
    writer_pool_bytes: usize,
    target_row_group_bytes: usize,
    writers: Vec<Option<PayloadWriter>>,
    write_stats: WriteStats,
    ctx: Arc<QueryContext>,
}

impl AggregatePayloadWriters {
    pub fn create(
        prefix: &str,
        partition_count: usize,
        writer_pool_bytes: usize,
        target_row_group_bytes: usize,
        ctx: Arc<QueryContext>,
    ) -> Self {
        AggregatePayloadWriters {
            spill_prefix: prefix.to_string(),
            partition_count,
            writer_pool_bytes,
            target_row_group_bytes,
            writers: Self::empty_writers(partition_count),
            write_stats: WriteStats::default(),
            ctx,
        }
    }

    fn empty_writers(partition_count: usize) -> Vec<Option<PayloadWriter>> {
        std::iter::repeat_with(|| None)
            .take(partition_count)
            .collect::<Vec<_>>()
    }

    fn has_writer(&self, bucket: usize) -> bool {
        self.writers[bucket].is_some()
    }

    fn ensure_writer(&mut self, bucket: usize) -> Result<&mut PayloadWriter> {
        if self.writers[bucket].is_none() {
            self.writers[bucket] = Some(PayloadWriter::try_create(
                &self.spill_prefix,
                self.writer_pool_bytes,
                self.target_row_group_bytes,
            )?);
        }

        Ok(self.writers[bucket].as_mut().unwrap())
    }

    pub fn write_batch(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        self.ensure_writer(bucket)?.write_batch(block)
    }

    pub fn flush_if_ge(&mut self, bucket: usize, min_bytes: usize) -> Result<()> {
        if let Some(writer) = self.writers[bucket].as_mut()
            && writer.buffered_bytes >= min_bytes
        {
            writer.flush_row_group()?;
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> Result<Vec<SpilledPayload>> {
        let writers = mem::replace(&mut self.writers, Self::empty_writers(self.partition_count));

        if writers.iter().all(|writer| writer.is_none()) {
            return Ok(Vec::new());
        }

        let mut spilled_payloads = Vec::new();
        for (partition_id, writer) in writers.into_iter().enumerate() {
            let Some(writer) = writer else {
                continue;
            };
            let (path, written_size, row_groups) = writer.close()?;

            if written_size != 0 {
                info!(
                    "Write aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, batch_count: {})",
                    partition_id,
                    path,
                    written_size,
                    row_groups.iter().map(|rg| rg.num_rows()).sum::<i64>(),
                    row_groups.len()
                );
            }

            self.ctx.add_spill_file(
                Location::Remote(path.clone()),
                Layout::Aggregate,
                written_size,
            );

            if row_groups.is_empty() {
                continue;
            }

            if written_size > 0 {
                self.write_stats.add_bytes(written_size);
            }

            for row_group in row_groups {
                self.write_stats.add_rows(row_group.num_rows() as usize);
                spilled_payloads.push(SpilledPayload {
                    bucket: partition_id as isize,
                    location: path.clone(),
                    row_group,
                });
            }
        }

        let stats = self.write_stats.take();
        flush_write_profile(&self.ctx, stats);

        Ok(spilled_payloads)
    }
}

#[derive(Default)]
struct PendingBucket {
    blocks: Vec<DataBlock>,
    bytes: usize,
    rows: usize,
}

impl PendingBucket {
    fn push(&mut self, block: DataBlock) {
        self.rows += block.num_rows();
        self.bytes += block.memory_size();
        self.blocks.push(block);
    }

    fn take(&mut self) -> Vec<DataBlock> {
        self.bytes = 0;
        self.rows = 0;
        mem::take(&mut self.blocks)
    }

    fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }
}

pub struct AggregateSpiller {
    read_setting: ReadSettings,
    /// Pending small blocks per bucket before a file writer is opened, avoiding the full-column
    /// scatter copy of `BlockPartitionStream` since callers already route by bucket.
    pending: Vec<PendingBucket>,
    max_block_rows: usize,
    max_block_bytes: usize,
    data_schema: DataSchemaRef,
    payload_writers: AggregatePayloadWriters,
}

impl AggregateSpiller {
    /// Take buffered states only if this round has not written any blocks. Once
    /// a writer exists, the tails must stay with the spilled states for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<(usize, Vec<DataBlock>)>> {
        if self.payload_writers.writers.iter().any(Option::is_some) {
            return None;
        }
        Some(self.take_pending())
    }

    /// A spiller writing blocks of up to `max_block_rows` rows (0: no limit) and
    /// `max_block_bytes` bytes, per partition of `partition_count`.
    pub fn try_create(
        ctx: Arc<QueryContext>,
        partition_count: usize,
        data_schema: DataSchemaRef,
        max_block_rows: usize,
        max_block_bytes: usize,
    ) -> Result<Self> {
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_setting = ReadSettings::from_settings(&table_ctx.get_settings())?;
        let spill_prefix = ctx.query_id_spill_prefix();
        let writer_pool_bytes = ctx
            .get_settings()
            .get_spill_writer_memory_pool_size_mb()?
            .saturating_mul(BYTES_PER_MIB);

        let per_writer_pool_bytes = if partition_count > 4 {
            writer_pool_bytes.div_ceil(2)
        } else {
            writer_pool_bytes
        };
        let payload_writers = AggregatePayloadWriters::create(
            &spill_prefix,
            partition_count,
            per_writer_pool_bytes,
            max_block_bytes.max(TARGET_ROW_GROUP_BYTES),
            ctx,
        );

        let pending = std::iter::repeat_with(PendingBucket::default)
            .take(partition_count)
            .collect();

        Ok(Self {
            read_setting,
            data_schema,
            pending,
            max_block_rows: if max_block_rows == 0 {
                usize::MAX
            } else {
                max_block_rows
            },
            max_block_bytes: if max_block_bytes == 0 {
                usize::MAX
            } else {
                max_block_bytes
            },
            payload_writers,
        })
    }

    pub fn spill(&mut self, partition_id: usize, block: DataBlock) -> Result<()> {
        self.spill_batch(partition_id, block)
    }

    /// Spill one block already belonging to `partition_id` without re-partitioning or copying it.
    pub fn spill_batch(&mut self, partition_id: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        if self.payload_writers.has_writer(partition_id) {
            return self.payload_writers.write_batch(partition_id, block);
        }

        let bucket = &mut self.pending[partition_id];
        bucket.push(block);
        if bucket.bytes >= self.max_block_bytes || bucket.rows >= self.max_block_rows {
            let blocks = bucket.take();
            for b in blocks {
                self.payload_writers.write_batch(partition_id, b)?;
            }
            self.payload_writers.flush_if_ge(partition_id, 1)?;
        }
        Ok(())
    }

    /// Flush an open writer for `partition_id` if it holds enough buffered bytes, releasing
    /// Parquet column buffers between spills.
    pub fn flush_bucket_writer(&mut self, partition_id: usize) -> Result<()> {
        self.payload_writers
            .flush_if_ge(partition_id, FLUSH_WRITER_MIN_BYTES)
    }

    /// The blocks still buffered, grouped by partition.
    fn take_pending(&mut self) -> Vec<(usize, Vec<DataBlock>)> {
        let mut pending_blocks = Vec::new();
        for (id, bucket) in self.pending.iter_mut().enumerate() {
            if !bucket.is_empty() {
                pending_blocks.push((id, bucket.take()));
            }
        }
        pending_blocks
    }

    pub fn spill_finish(&mut self) -> Result<Vec<SpilledPayload>> {
        let pending_blocks = self.take_pending();
        for (bucket, blocks) in pending_blocks {
            for block in blocks {
                self.payload_writers.write_batch(bucket, block)?;
            }
        }

        let payloads = self.payload_writers.finalize()?;
        debug!(
            "[AggregateSpiller] spill finish with {} payloads",
            payloads.len()
        );
        Ok(payloads)
    }

    /// Create a streaming reader over all `row_groups` of one spilled file so background
    /// prefetching overlaps remote fetches with CPU decoding and hash-table merging.
    pub fn restore_reader(
        &self,
        location: String,
        row_groups: Vec<RowGroupMetaData>,
    ) -> Result<SpillsDataReader> {
        let data_operator = DataOperator::instance();
        let target = SpillTarget::from_storage_params(data_operator.spill_params());
        let operator = data_operator.spill_operator();
        let buffer_pool = SpillsBufferPool::instance();

        buffer_pool.reader(
            operator,
            location,
            self.data_schema.clone(),
            row_groups,
            target,
            self.read_setting,
        )
    }

    #[allow(dead_code)]
    pub fn restore(&self, payload: SpilledPayload) -> Result<SerializedPayload> {
        restore_payload(self.read_setting, payload, &self.data_schema)
    }
}

fn restore_payload(
    read_setting: ReadSettings,
    payload: SpilledPayload,
    data_schema: &DataSchemaRef,
) -> Result<SerializedPayload> {
    let SpilledPayload {
        bucket,
        location,
        row_group,
    } = payload;

    let data_operator = DataOperator::instance();
    let target = SpillTarget::from_storage_params(data_operator.spill_params());
    let operator = data_operator.spill_operator();
    let buffer_pool = SpillsBufferPool::instance();

    let mut reader = buffer_pool.reader(
        operator.clone(),
        location.clone(),
        data_schema.clone(),
        vec![row_group.clone()],
        target,
        read_setting,
    )?;

    let instant = Instant::now();
    let data_block = reader.read()?;
    let elapsed = instant.elapsed();

    let read_size = reader.read_bytes();

    info!(
        "Read aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, elapsed: {:?})",
        bucket,
        location,
        read_size,
        row_group.num_rows(),
        elapsed
    );

    if let Some(block) = data_block {
        Ok(SerializedPayload {
            bucket,
            data_block: block,
        })
    } else {
        Err(ErrorCode::Internal("read empty block from final aggregate"))
    }
}

fn flush_write_profile(ctx: &Arc<QueryContext>, stats: WriteStats) {
    if stats.rows > 0 || stats.bytes > 0 {
        let progress_val = ProgressValues {
            rows: stats.rows,
            bytes: stats.bytes,
        };
        ctx.get_aggregate_spill_progress().incr(&progress_val);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use crate::pipelines::processors::transforms::aggregator::AggregateSpiller;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_aggregate_payload_writers_local_stream() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;

        let partition_count = 4;
        let mut spiller = AggregateSpiller::try_create(
            ctx.clone(),
            partition_count,
            Arc::new(DataSchema::empty()),
            1024,
            1024 * 1024,
        )?;

        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1i32, 2, 3])]);

        spiller.spill(0, block.clone())?;
        spiller.spill(2, block)?;

        let payloads = spiller.spill_finish()?;

        assert_eq!(payloads.len(), 2);

        let spilled_files = ctx.get_spilled_files();
        assert_eq!(spilled_files.len(), 2);

        let buckets: HashSet<_> = payloads.iter().map(|p| p.bucket).collect();
        assert!(buckets.contains(&0));
        assert!(buckets.contains(&2));

        Ok(())
    }
}
