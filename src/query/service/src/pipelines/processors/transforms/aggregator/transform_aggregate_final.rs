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

use std::any::Any;
use std::collections::VecDeque;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use async_channel::Receiver;
use async_channel::Sender;
use databend_common_base::base::WatchNotify;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggregateHashTable;
use databend_common_expression::BlockConcatStream;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::HashTableConfig;
use databend_common_expression::Payload;
use databend_common_expression::PayloadFlushState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::SortColumnDescription;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::EventCause;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::MemorySettings;

use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::pipelines::processors::transforms::aggregator::AggregateMeta;
use crate::pipelines::processors::transforms::aggregator::AggregatePayload;
use crate::pipelines::processors::transforms::aggregator::AggregateSpiller;
use crate::pipelines::processors::transforms::aggregator::AggregateStatesMeta;
use crate::pipelines::processors::transforms::aggregator::AggregatorParams;
use crate::pipelines::processors::transforms::aggregator::SerializedPayload;
use crate::pipelines::processors::transforms::aggregator::SpilledPayload;
use crate::pipelines::processors::transforms::aggregator::statistics::AggregationStatistics;
use crate::pipelines::processors::transforms::aggregator::statistics::FinalAggregateFinishMode;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

// --- Partition geometry ---
/// In-memory partitions of the hash table. Kept at 4 so pure-memory queries incur zero extra
/// partitioning or arena overhead compared to the unspilled path.
const SPILL_BUCKET_NUM: usize = 4;
const SPILL_BUCKET_BITS: u64 = SPILL_BUCKET_NUM.trailing_zeros() as u64;
/// Each spilled in-memory bucket is split into 2 disjoint sub-buckets on flush using the next
/// radix bit of the already-stored group hash, yielding 8 spill buckets on storage so Depth=1
/// restores only 1/8 of the table and avoids recursive Depth=2 spills.
const SPILL_SUB_BUCKET_NUM: usize = 2;
const SPILL_SUB_BUCKET_BITS: u64 = SPILL_SUB_BUCKET_NUM.trailing_zeros() as u64;
const SPILL_DISK_BUCKET_NUM: usize = SPILL_BUCKET_NUM * SPILL_SUB_BUCKET_NUM;
const SPILL_DISK_BITS: u64 = SPILL_BUCKET_BITS + SPILL_SUB_BUCKET_BITS;
/// The bits of the group hash that partition a hash table; each spill depth takes the next
/// `SPILL_DISK_BITS` of them (`SPILL_BUCKET_BITS` in memory + `SPILL_SUB_BUCKET_BITS` on flush).
const PARTITION_HASH_BITS: u64 = 48;

/// Chunk size used when splitting a spilled bucket's pages so pages are freed incrementally while
/// streaming serialized batches to the spiller.
const SPILL_FLUSH_CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// An input block.
enum FinalInput {
    /// Partial aggregate states of this node.
    Payloads(Vec<AggregatePayload>),
    /// Partial aggregate states serialized by another node.
    Serialized(Vec<SerializedPayload>),
    /// Raw rows the partial aggregate forwarded.
    Raw(DataBlock),
}

pub struct FinalAggregateTask {
    task_id: u64,
    spilled_depth: usize,
    spilled_payload: Vec<SpilledPayload>,
    tx: Sender<FinalAggregateTask>,
}

struct PendingOutput {
    payloads: VecDeque<Payload>,
    stream: BlockConcatStream,
}

pub struct TransformFinalAggregate {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    input_data: Option<FinalInput>,
    channel_data: Option<FinalAggregateTask>,
    output_data: VecDeque<DataBlock>,
    pending_output: Option<PendingOutput>,
    should_finish: bool,
    /// Held while reading the input: the input finishes by taking it, see `finish`, after which
    /// the processor reads the tasks of the channel.
    tx: Option<Sender<FinalAggregateTask>>,
    rx: Receiver<FinalAggregateTask>,
    output_finished: WatchNotify,
    /// Bit `b` is set once bucket `b` of the hash table spilled in the current round (the input,
    /// or a task of the channel). The groups of such a bucket still in memory are spilled too
    /// at the end of the round, so that they merge with their spilled states instead of being
    /// output twice. The other buckets are output from memory.
    spilled_buckets: u32,
    /// How many times the table was output and reset under memory pressure, see
    /// `AggregatorParams::allow_duplicate_groups`.
    pressure_outputs: usize,

    // Created on the first non-empty input. With the global shuffle there are many final
    // processors and most of them may never receive rows, so an eagerly allocated
    // hash table (and its hash index) per processor is pure overhead.
    hashtable: Option<AggregateHashTable>,
    params: Arc<AggregatorParams>,
    flush_state: PayloadFlushState,
    statistics: AggregationStatistics,
    id: usize,
    max_partition_depth: usize,
    current_partition_depth: usize,
    spiller: AggregateSpiller,
    settings: MemorySettings,
    max_aggregate_spill_level: usize,
    next_task_id: Arc<AtomicU64>,
}

impl TransformFinalAggregate {
    #[allow(clippy::too_many_arguments)]
    pub fn try_create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        params: Arc<AggregatorParams>,
        id: usize,
        ctx: Arc<QueryContext>,
        tx: Sender<FinalAggregateTask>,
        rx: Receiver<FinalAggregateTask>,
        next_task_id: Arc<AtomicU64>,
    ) -> Result<Box<dyn Processor>> {
        let settings = ctx.get_settings();
        let available_partition_depths = (PARTITION_HASH_BITS / SPILL_DISK_BITS) as usize;
        let max_partition_depth = available_partition_depths.saturating_sub(1);
        let max_aggregate_spill_level =
            (settings.get_max_aggregate_spill_level()? as usize).min(max_partition_depth);

        let flush_state = PayloadFlushState::default();

        let spiller = AggregateSpiller::try_create(
            ctx.clone(),
            SPILL_DISK_BUCKET_NUM,
            params.states_schema(),
            // Every final processor buffers the blocks it spills on its own: halve the block
            // bytes to bound the buffers of all of them.
            0,
            params.max_block_bytes / 2,
        )?;

        Ok(Box::new(TransformFinalAggregate {
            input,
            output,
            input_data: None,
            channel_data: None,
            output_data: VecDeque::new(),
            pending_output: None,
            should_finish: false,
            tx: Some(tx),
            rx,
            output_finished: WatchNotify::new(),
            spilled_buckets: 0,
            pressure_outputs: 0,
            hashtable: None,
            params,
            flush_state,
            statistics: AggregationStatistics::new("FinalAggregate"),
            id,
            max_partition_depth,
            current_partition_depth: 0,
            spiller,
            settings: MemorySettings::from_aggregate_settings(&ctx)?,
            max_aggregate_spill_level,
            next_task_id,
        }))
    }
}

impl TransformFinalAggregate {
    fn next_task_id(&self) -> u64 {
        self.next_task_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Ensures `self.hashtable` is initialized for the current partition depth.
    /// Kept separate from borrowing `self.hashtable` so callers can also borrow `self.flush_state`.
    fn ensure_hashtable(&mut self) {
        if self.hashtable.is_none() {
            self.hashtable = Some(AggregateHashTable::new_with_partitioned_arenas(
                self.params.group_data_types.clone(),
                self.params.aggregate_functions.clone(),
                HashTableConfig::default()
                    .with_initial_radix_bits(SPILL_BUCKET_BITS)
                    .with_partition_start_bit(
                        self.current_partition_depth as u64 * SPILL_DISK_BITS,
                    ),
            ));
        }
    }

    /// Drop the current hash table and switch to `partition_depth`. The next hash
    /// table is created by `ensure_hashtable` when data arrives.
    fn reset_hashtable(&mut self, partition_depth: usize) {
        self.hashtable = None;
        self.current_partition_depth = partition_depth;
    }

    // One final-aggregate processor handles both the original input stream and
    // recursively spilled tasks received from the channel. Those tasks may
    // belong to different spill depths, and each depth must consume a different
    // hash-bit window when building the internal partitions. The window start is
    // `spilled_depth * SPILL_DISK_BITS`.
    fn ensure_spill_depth(&mut self, spilled_depth: usize) {
        let partition_depth = spilled_depth.min(self.max_partition_depth);
        if self.current_partition_depth != partition_depth {
            self.reset_hashtable(partition_depth);
        }
    }

    fn handle_serialized(
        &mut self,
        payload: SerializedPayload,
        need_check_spill: bool,
    ) -> Result<()> {
        if payload.data_block.is_empty() {
            return Ok(());
        }

        let rows = payload.data_block.num_rows();
        let bytes = payload.data_block.memory_size();
        self.statistics.record_block(rows, bytes);

        let _ = self.merge_serialized(payload)?;
        self.check_spill(need_check_spill)
    }

    fn handle_raw(&mut self, block: DataBlock, need_check_spill: bool) -> Result<()> {
        let rows = block.num_rows();
        self.statistics.record_block(rows, block.memory_size());

        if rows != 0 {
            self.ensure_hashtable();
            let ht = self.hashtable.as_mut().unwrap();
            let group_columns = ProjectedBlock::project(&self.params.group_columns, &block);
            let params = self
                .params
                .aggregate_functions_arguments
                .iter()
                .map(|args| ProjectedBlock::project(args, &block))
                .collect::<Vec<_>>();
            let _ = ht.add_raw_groups(&mut self.flush_state, group_columns, &params, rows)?;
        }
        self.check_spill(need_check_spill)
    }

    /// Merge the serialized states straight into the hash table: a serialized block holds the
    /// states, then the group keys.
    fn merge_serialized(&mut self, payload: SerializedPayload) -> Result<usize> {
        self.ensure_hashtable();
        let ht = self.hashtable.as_mut().unwrap();
        let block = &payload.data_block;
        let num_states = self.params.num_states();
        let states = (0..num_states).collect::<Vec<_>>();
        let groups =
            (num_states..num_states + self.params.group_data_types.len()).collect::<Vec<_>>();
        ht.add_serialized_groups(
            &mut self.flush_state,
            ProjectedBlock::project(&groups, block),
            ProjectedBlock::project(&states, block),
            block.num_rows(),
        )
    }

    fn handle_aggregate_payload(
        &mut self,
        payload: AggregatePayload,
        need_check_spill: bool,
    ) -> Result<()> {
        let rows = payload.payload.len();
        let bytes = payload.payload.memory_size();
        self.statistics.record_block(rows, bytes);

        if rows != 0 {
            self.ensure_hashtable();
            let ht = self.hashtable.as_mut().unwrap();
            ht.combine_payload(&payload.payload, &mut self.flush_state)?;
        }

        self.check_spill(need_check_spill)
    }

    fn check_spill(&mut self, need_check_spill: bool) -> Result<()> {
        if self.params.allow_duplicate_groups {
            // The consumer merges repeated groups, so output the groups aggregated so far rather
            // than spilling them and merging them back at the end. Checked whatever the spill
            // level: this is what bounds the memory of the table.
            if self.hashtable.is_some() && self.settings.check_spill() {
                let (rows, _) = self.output_hashtable(Some(self.output_stream()))?;
                self.pressure_outputs += 1;
                // The pressure may not come from this table: then the table is reset on
                // every input, which these logs make visible.
                log::info!(
                    "Final aggregate output its groups under memory pressure: processor={}, rows={}, outputs_so_far={}",
                    self.id,
                    rows,
                    self.pressure_outputs,
                );
            }
            return Ok(());
        }

        if !need_check_spill {
            return Ok(());
        }

        // Only memory pressure spills buckets, and only as many buckets as needed to cover overflow.
        if self.settings.check_spill() {
            self.spill_under_pressure()?;
        }

        Ok(())
    }

    /// Spills the buckets of the hash table that take the most memory (preferring already-spilled
    /// buckets first), until they free as much as the memory is over its limit.
    fn spill_under_pressure(&mut self) -> Result<()> {
        let Some(hashtable) = self.hashtable.as_ref() else {
            return Ok(());
        };

        let partition_bytes = hashtable.partition_bytes();
        let overflow = self
            .settings
            .check_spill_remain()
            .map_or(0, |remain| remain.min(0).unsigned_abs());
        let buckets = buckets_to_spill(&partition_bytes, self.spilled_buckets, overflow);
        log::info!(
            "Final aggregate spills buckets {:?} under memory pressure: processor={}, depth={}, memory_over_limit={}",
            buckets,
            self.id,
            self.current_partition_depth,
            overflow,
        );
        self.spill_buckets(&buckets)
    }

    /// Coalesces the output blocks of one hash table to the block size of the aggregate.
    fn output_stream(&self) -> BlockConcatStream {
        BlockConcatStream::create(self.params.max_block_rows, self.params.max_block_bytes)
    }

    fn handle_input(&mut self, input: FinalInput, need_check_spill: bool) -> Result<()> {
        match input {
            FinalInput::Payloads(payloads) => {
                for payload in payloads {
                    check_interrupt()?;
                    self.handle_aggregate_payload(payload, need_check_spill)?;
                }
            }
            FinalInput::Serialized(payloads) => {
                for payload in payloads {
                    check_interrupt()?;
                    self.handle_serialized(payload, need_check_spill)?;
                }
            }
            FinalInput::Raw(block) => self.handle_raw(block, need_check_spill)?,
        }
        Ok(())
    }

    /// Spills the groups of `buckets` and marks them spilled for this round. The other buckets
    /// stay in the hash table, dropped once empty.
    fn spill_buckets(&mut self, buckets: &[usize]) -> Result<()> {
        // No hash table means nothing was aggregated since the last reset.
        let Some(hashtable) = self.hashtable.as_mut() else {
            return Ok(());
        };

        let partition_count = hashtable.payload.partition_count();
        let keeps_groups = hashtable
            .payload
            .partition_bytes()
            .iter()
            .enumerate()
            .any(|(bucket, bytes)| *bytes != 0 && !buckets.contains(&bucket));
        let payloads = match keeps_groups {
            true => hashtable.take_partitions(buckets),
            // Nothing stays: drop the whole table.
            false => {
                let hashtable = self.hashtable.take().unwrap();
                hashtable
                    .payload
                    .into_bucket_payloads()
                    .filter(|(bucket, _)| buckets.contains(bucket))
                    .collect()
            }
        };

        let sub_start_bit =
            self.current_partition_depth as u64 * SPILL_DISK_BITS + SPILL_BUCKET_BITS;
        for (bucket, payload) in payloads {
            check_interrupt()?;
            debug_assert!(bucket < partition_count);
            if payload.len() == 0 {
                continue;
            }
            self.spilled_buckets |= 1 << bucket;
            let base_disk_bucket = bucket * SPILL_SUB_BUCKET_NUM;
            // Split pages without copying so each chunk's pages are freed as soon as its batches
            // are streamed into the Parquet writer, avoiding a full-bucket DataBlock copy in RAM.
            // Sub-partitioning on flush emits full BATCH_SIZE blocks into 8 disjoint storage
            // buckets while keeping 4 RAM partitions for zero overhead on non-spilling queries.
            for chunk in payload.split_pages(usize::MAX, SPILL_FLUSH_CHUNK_BYTES) {
                chunk.for_each_partitioned_block(
                    sub_start_bit,
                    SPILL_SUB_BUCKET_BITS,
                    |sub_idx, block| {
                        check_interrupt()?;
                        let data_block = block.consume_convert_to_full();
                        self.spiller
                            .spill_batch(base_disk_bucket + sub_idx, data_block)
                    },
                )?;
            }
            for sub_idx in 0..SPILL_SUB_BUCKET_NUM {
                self.spiller
                    .flush_bucket_writer(base_disk_bucket + sub_idx)?;
            }
        }
        Ok(())
    }

    fn finish(
        &mut self,
        task_id: Option<u64>,
        spilled_depth: usize,
        tx: Sender<FinalAggregateTask>,
    ) -> Result<()> {
        let (output_rows, hash_index_resizes, finish_mode) = if self.spilled_buckets == 0 {
            let output_stream = self.output_stream();
            let (output_rows, hash_index_resizes) = self.start_streaming_output(output_stream)?;
            (
                output_rows,
                hash_index_resizes,
                FinalAggregateFinishMode::InMemory,
            )
        } else {
            // The groups of the spilled buckets still in memory join their spilled states.
            let spilled_buckets = (0..SPILL_BUCKET_NUM)
                .filter(|bucket| self.spilled_buckets & (1 << bucket) != 0)
                .collect::<Vec<_>>();
            self.spill_buckets(&spilled_buckets)?;

            // The buckets that never spilled are complete: output them from memory.
            let output_stream = self.output_stream();
            let (mut output_rows, mut hash_index_resizes) =
                self.start_streaming_output(output_stream)?;

            if let Some(pending_blocks) = self.spiller.take_pending_if_unspilled() {
                // Disjoint buckets can be output and released one at a time without
                // another spill check or buffering results to form larger blocks.
                for (bucket, blocks) in pending_blocks {
                    self.ensure_spill_depth(spilled_depth);
                    // These states were already counted as input.
                    for data_block in blocks {
                        self.merge_serialized(SerializedPayload {
                            bucket: bucket as isize,
                            data_block,
                        })?;
                    }
                    let (rows, resizes) = self.output_hashtable(None)?;
                    output_rows += rows;
                    hash_index_resizes += resizes;
                }
                (
                    output_rows,
                    hash_index_resizes,
                    FinalAggregateFinishMode::Buffered,
                )
            } else {
                self.spill_finish(spilled_depth, tx)?;
                (
                    output_rows,
                    hash_index_resizes,
                    FinalAggregateFinishMode::Spilled,
                )
            }
        };

        self.statistics.log_final_finish_statistics(
            task_id,
            self.id,
            spilled_depth,
            output_rows,
            hash_index_resizes,
            finish_mode,
        );
        self.spilled_buckets = 0;
        Ok(())
    }

    fn process_channel_task(&mut self, task: FinalAggregateTask) -> Result<()> {
        self.ensure_spill_depth(task.spilled_depth);
        self.statistics.reset();
        let need_check_spill = task.spilled_depth < self.max_aggregate_spill_level;

        let mut payloads = task.spilled_payload.into_iter().peekable();
        while let Some((bucket, location, row_groups)) = take_next_file_group(&mut payloads) {
            let total_rows: i64 = row_groups.iter().map(|rg| rg.num_rows()).sum();
            let start = std::time::Instant::now();
            let mut reader = self.spiller.restore_reader(location.clone(), row_groups)?;
            while let Some(data_block) = reader.read()? {
                check_interrupt()?;
                self.handle_serialized(SerializedPayload { bucket, data_block }, need_check_spill)?;
            }
            log::info!(
                "Read aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, elapsed: {:?})",
                bucket,
                location,
                reader.read_bytes(),
                total_rows,
                start.elapsed(),
            );
        }

        self.finish(Some(task.task_id), task.spilled_depth, task.tx)
    }

    fn output_hashtable(
        &mut self,
        mut output_stream: Option<BlockConcatStream>,
    ) -> Result<(usize, usize)> {
        // No hash table means nothing was aggregated, so there is nothing to output.
        let Some(hashtable) = self.hashtable.take() else {
            return Ok((0, 0));
        };
        let output_rows = hashtable.payload.len();
        let hash_index_resizes = hashtable.hash_index_resize_count();
        self.flush_state.clear();

        // With a top N above, only the first rows of each table are needed: the groups of
        // different tables are distinct.
        let mut top_n_blocks = Vec::new();
        // Consuming the hash table drops its index before result materialization. Each
        // payload owns its arena, so finishing one partition also releases its states.
        for payload in hashtable.into_payloads() {
            loop {
                check_interrupt()?;
                let Some(block) = payload.merge_result(&mut self.flush_state)? else {
                    self.flush_state.clear();
                    break;
                };
                if let Some((order_by, limit)) = &self.params.top_n {
                    top_n_blocks.push(block);
                    if top_n_blocks.len() >= TOP_N_PRUNE_BLOCKS {
                        top_n_blocks = vec![sort_blocks(&top_n_blocks, order_by, *limit)?];
                    }
                } else if let Some(output_stream) = output_stream.as_mut() {
                    if let Some(block) = output_stream.push(block) {
                        self.output_data.push_back(block);
                    }
                } else {
                    self.output_data.push_back(block);
                }
            }
        }
        if let Some((order_by, limit)) = &self.params.top_n
            && !top_n_blocks.is_empty()
        {
            self.output_data
                .push_back(sort_blocks(&top_n_blocks, order_by, *limit)?);
        }
        if let Some(block) = output_stream.and_then(|mut stream| stream.finish()) {
            self.output_data.push_back(block);
        }
        Ok((output_rows, hash_index_resizes))
    }

    fn start_streaming_output(&mut self, stream: BlockConcatStream) -> Result<(usize, usize)> {
        if self.params.top_n.is_some() {
            return self.output_hashtable(Some(stream));
        }
        // No hash table means nothing was aggregated, so there is nothing to output.
        let Some(hashtable) = self.hashtable.take() else {
            return Ok((0, 0));
        };
        let output_rows = hashtable.payload.len();
        let hash_index_resizes = hashtable.hash_index_resize_count();
        self.flush_state.clear();
        // Consuming the hash table drops its index before result materialization.
        self.pending_output = Some(PendingOutput {
            payloads: hashtable.into_payloads().into(),
            stream,
        });
        Ok((output_rows, hash_index_resizes))
    }

    fn output_next_block(&mut self) -> Result<()> {
        let Some(pending) = self.pending_output.as_mut() else {
            return Ok(());
        };
        while let Some(payload) = pending.payloads.front() {
            check_interrupt()?;
            let Some(block) = payload.merge_result(&mut self.flush_state)? else {
                // Each payload owns its arena, so dropping it releases its states.
                pending.payloads.pop_front();
                self.flush_state.clear();
                continue;
            };
            if let Some(block) = pending.stream.push(block) {
                self.output_data.push_back(block);
                return Ok(());
            }
        }
        if let Some(mut pending) = self.pending_output.take()
            && let Some(block) = pending.stream.finish()
        {
            self.output_data.push_back(block);
        }
        Ok(())
    }

    fn spill_finish(&mut self, spilled_depth: usize, tx: Sender<FinalAggregateTask>) -> Result<()> {
        let spilled_payload = self.spiller.spill_finish()?;
        let mut chunks = (0..SPILL_DISK_BUCKET_NUM)
            .map(|_| vec![])
            .collect::<Vec<_>>();
        for payload in spilled_payload.into_iter() {
            chunks[payload.bucket as usize].push(payload);
        }

        let next_spill_depth = spilled_depth + 1;
        for (bucket, chunk) in chunks.into_iter().enumerate() {
            // Only the buckets that spilled have states to merge.
            if chunk.is_empty() {
                continue;
            }
            let task_id = self.next_task_id();
            let rows = chunk
                .iter()
                .map(|payload| payload.row_group.num_rows() as usize)
                .sum::<usize>();
            log::info!(
                "Spill finish emitted task: task_id={}, processor={}, spill_depth={}, bucket={}, payloads={}, rows={}",
                task_id,
                self.id,
                spilled_depth,
                bucket,
                chunk.len(),
                rows,
            );
            let spilled = FinalAggregateTask {
                task_id,
                spilled_depth: next_spill_depth,
                spilled_payload: chunk,
                tx: tx.clone(),
            };
            tx.try_send(spilled).map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to send final aggregate meta to spiller: {}",
                    e
                ))
            })?;
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for TransformFinalAggregate {
    fn name(&self) -> String {
        "TransformFinalAggregate".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            let _ = self.tx.take();
            self.output_data.clear();
            self.pending_output = None;
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.pop_front() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        // Nothing is read until the pending output is all output.
        if self.pending_output.is_some() {
            return Ok(Event::Sync);
        }

        if self.input_data.is_some() {
            return Ok(Event::Sync);
        }

        if self.channel_data.is_some() {
            return Ok(Event::Sync);
        }

        if self.input.has_data() {
            let mut data_block = self.input.pull_data().unwrap()?;
            self.input_data = match data_block.take_meta() {
                None => (data_block.num_rows() != 0).then_some(FinalInput::Raw(data_block)),
                Some(meta) if AggregateStatesMeta::downcast_ref_from(&meta).is_some() => {
                    let states = AggregateStatesMeta::downcast_from(meta).unwrap();
                    Some(FinalInput::Serialized(states.into_payloads(data_block)?))
                }
                Some(meta) => match AggregateMeta::downcast_from(meta) {
                    Some(meta) => Some(FinalInput::Payloads(meta.payloads)),
                    None => {
                        return Err(ErrorCode::Internal(
                            "TransformFinalAggregate only accepts aggregate states or raw rows",
                        ));
                    }
                },
            };
            if self.input_data.is_some() {
                return Ok(Event::Sync);
            }
        }

        if self.input.is_finished() {
            if self.tx.is_some() {
                // Finish the input, then read the tasks of the channel.
                return Ok(Event::Sync);
            }

            if !self.should_finish {
                return Ok(Event::Async);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if self.pending_output.is_some() {
            return self.output_next_block();
        }

        let input_data = self.input_data.take();
        if let Some(input) = input_data {
            self.ensure_spill_depth(0);
            let need_check_spill = self.max_aggregate_spill_level > 0;
            self.handle_input(input, need_check_spill)?;
            return Ok(());
        } else if let Some(task) = self.channel_data.take() {
            self.process_channel_task(task)?;
        } else {
            self.ensure_spill_depth(0);
            let sender = mem::take(&mut self.tx)
                .expect("logic error: called finished for input data more than once");
            self.finish(None, 0, sender)?;
        }

        // Output the first block of the hash table `finish` took, if any.
        self.output_next_block()
    }

    fn un_reacted(&self, cause: EventCause, _id: usize) -> Result<()> {
        if matches!(cause, EventCause::Output(_)) && self.output.is_finished() {
            // event() cannot run while async_process() is waiting. Wake only
            // this processor: peers may still need the shared task channel.
            self.output_finished.notify_waiters();
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        tokio::select! {
            biased;
            _ = self.output_finished.notified() => {}
            task = self.rx.recv() => {
                match task {
                    Ok(meta) => self.channel_data = Some(meta),
                    Err(_) => self.should_finish = true,
                }
            }
        }

        Ok(())
    }
}

/// Groups consecutive spilled payloads sharing the same `(bucket, location)` so all row groups
/// of one spilled file are streamed through a single reader.
fn take_next_file_group(
    payloads: &mut std::iter::Peekable<std::vec::IntoIter<SpilledPayload>>,
) -> Option<(
    isize,
    String,
    Vec<parquet::file::metadata::RowGroupMetaData>,
)> {
    let first = payloads.next()?;
    let bucket = first.bucket;
    let location = first.location;
    let mut row_groups = vec![first.row_group];
    while payloads
        .peek()
        .is_some_and(|next| next.bucket == bucket && next.location == location)
    {
        row_groups.push(payloads.next().unwrap().row_group);
    }
    Some((bucket, location, row_groups))
}

/// The buckets to spill to free `overflow` bytes, from the bytes each bucket holds:
/// already-spilled buckets first (largest first), then unspilled buckets (largest first).
///
/// Always picks at least one bucket if any holds bytes.
fn buckets_to_spill(bucket_bytes: &[usize], spilled: u32, mut overflow: usize) -> Vec<usize> {
    let mut by_size = bucket_bytes
        .iter()
        .copied()
        .enumerate()
        .filter(|(_, bytes)| *bytes != 0)
        .collect::<Vec<_>>();
    by_size.sort_by_key(|&(bucket, bytes)| {
        let already_spilled = spilled & (1 << bucket) != 0;
        (!already_spilled, std::cmp::Reverse(bytes))
    });

    let mut buckets = Vec::with_capacity(by_size.len());
    for (bucket, bytes) in by_size {
        buckets.push(bucket);
        if bytes >= overflow {
            break;
        }
        overflow -= bytes;
    }
    buckets
}

/// The blocks of a top N are reduced to its first rows once there are this many.
const TOP_N_PRUNE_BLOCKS: usize = 32;

/// The first `limit` rows of `blocks` ordered by `order_by`.
fn sort_blocks(
    blocks: &[DataBlock],
    order_by: &[SortColumnDescription],
    limit: usize,
) -> Result<DataBlock> {
    DataBlock::sort(&DataBlock::concat(blocks)?, order_by, Some(limit))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bumpalo::Bump;
    use databend_common_base::runtime::MemStat;
    use databend_common_base::runtime::ParentMemStat;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_functions::aggregates::AGGR_REGISTRY;
    use databend_common_pipeline::core::ProcessorPtr;
    use databend_common_pipeline::core::port::connect;
    use futures::FutureExt;

    use super::*;
    use crate::test_kits::TestFixture;

    fn create_params() -> Result<Arc<AggregatorParams>> {
        let key_type = DataType::Number(NumberDataType::UInt64);
        AggregatorParams::try_create(
            Arc::new(DataSchema::new(vec![DataField::new(
                "key",
                key_type.clone(),
            )])),
            vec![key_type],
            &[0],
            &[],
            &[],
            1024,
            1024 * 1024,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_finished_output_interrupts_final_aggregate_receive() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let (tx, rx) = async_channel::unbounded();
        let params = create_params()?;
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // The ports are not yet used by a processor or executor.
        unsafe { connect(&downstream, &output) };
        downstream.set_need_data();
        input.finish();
        let mut processor = TransformFinalAggregate::try_create(
            input,
            output,
            params,
            0,
            ctx,
            tx.clone(),
            rx,
            Arc::new(AtomicU64::new(1)),
        )?;
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(matches!(processor.event()?, Event::Async));
        let processor = ProcessorPtr::create(processor);

        // Match executor scheduling: poll sequentially and invoke only the
        // thread-safe un_reacted hook while async_process is pending.
        let mut task = unsafe { processor.async_process() };
        assert!(futures::poll!(&mut task).is_pending());
        downstream.finish();
        unsafe { processor.un_reacted(EventCause::Output(0))? };
        task.now_or_never()
            .expect("a finished output must wake the receiver even with a live sender")?;
        assert!(matches!(
            unsafe { processor.event(EventCause::Other)? },
            Event::Finished
        ));
        drop(tx);
        Ok(())
    }

    // Final processors that only receive empty payloads must not allocate a hash table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_final_aggregate_without_rows_creates_no_hashtable() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let (tx, rx) = async_channel::unbounded();
        let params = create_params()?;
        let upstream = OutputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // The ports are not yet used by a processor or executor.
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();
        input.set_need_data();

        let empty_payloads = AggregateHashTable::new(
            params.group_data_types.clone(),
            params.aggregate_functions.clone(),
            HashTableConfig::default().with_initial_radix_bits(2),
            Arc::new(Bump::new()),
        )
        .payload
        .into_bucket_payloads()
        .map(|(bucket, payload)| AggregatePayload {
            bucket: bucket as isize,
            payload,
        })
        .collect::<Vec<_>>();
        upstream.push_data(Ok(AggregateMeta::payloads_block(empty_payloads)));
        upstream.finish();

        let mut processor = TransformFinalAggregate::try_create(
            input,
            output,
            params,
            0,
            ctx,
            tx.clone(),
            rx,
            Arc::new(AtomicU64::new(1)),
        )?;
        let has_hashtable = |processor: &mut Box<dyn Processor>| {
            processor
                .as_any()
                .downcast_mut::<TransformFinalAggregate>()
                .unwrap()
                .hashtable
                .is_some()
        };
        assert!(!has_hashtable(&mut processor));

        // Merge the empty payloads.
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(!has_hashtable(&mut processor));

        // Finish the input stage: nothing to output, then wait on the task channel.
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(!has_hashtable(&mut processor));
        assert!(matches!(processor.event()?, Event::Async));
        assert!(!downstream.has_data());
        drop(tx);
        Ok(())
    }

    // With `allow_duplicate_groups`, memory pressure makes the final aggregate output the groups
    // it holds, so a group seen again is output again, and nothing is ever spilled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_allow_duplicate_groups_outputs_under_memory_pressure() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        // Every memory check reports pressure.
        ctx.get_settings()
            .set_setting("force_aggregate_data_spill".to_string(), "1".to_string())?;
        let (tx, rx) = async_channel::unbounded();
        let mut params = create_params()?;
        Arc::get_mut(&mut params).unwrap().allow_duplicate_groups = true;
        let upstream = OutputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // The ports are not yet used by a processor or executor.
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        input.set_need_data();

        let mut processor = TransformFinalAggregate::try_create(
            input,
            output,
            params,
            0,
            ctx,
            tx.clone(),
            rx,
            Arc::new(AtomicU64::new(1)),
        )?;
        let keys = || DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![1u64, 2])]);

        let mut output_rows = 0;
        for _ in 0..2 {
            downstream.set_need_data();
            upstream.push_data(Ok(keys()));
            assert!(matches!(processor.event()?, Event::Sync));
            processor.process()?;
            // The groups of this block were output right away.
            assert!(matches!(processor.event()?, Event::NeedConsume));
            output_rows += downstream.pull_data().unwrap()?.num_rows();
        }
        assert_eq!(output_rows, 4, "each block outputs the same two groups");

        downstream.set_need_data();
        upstream.finish();
        // Finish the input stage: no retained groups, no spilled task to wait for.
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(!downstream.has_data());
        let final_aggregate = processor
            .as_any()
            .downcast_mut::<TransformFinalAggregate>()
            .unwrap();
        assert_eq!(final_aggregate.spilled_buckets, 0);
        assert!(final_aggregate.hashtable.is_none());
        assert_eq!(final_aggregate.pressure_outputs, 2);
        drop(tx);
        Ok(())
    }

    // The groups are output a block at a time: a block is built only once the previous one was
    // pushed, so the blocks of all the groups are never held at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_final_aggregate_outputs_one_block_per_process() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let (tx, rx) = async_channel::unbounded();
        // Blocks of 1024 rows.
        let params = create_params()?;
        let upstream = OutputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // The ports are not yet used by a processor or executor.
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        input.set_need_data();

        let mut processor = TransformFinalAggregate::try_create(
            input,
            output,
            params,
            0,
            ctx,
            tx.clone(),
            rx,
            Arc::new(AtomicU64::new(1)),
        )?;
        let groups = 10_000u64;
        upstream.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data((0..groups).collect::<Vec<_>>()),
        ])));
        upstream.finish();

        let mut output_rows = 0;
        let mut output_blocks = 0;
        loop {
            downstream.set_need_data();
            match processor.event()? {
                Event::Sync => {
                    processor.process()?;
                    let final_aggregate = processor
                        .as_any()
                        .downcast_mut::<TransformFinalAggregate>()
                        .unwrap();
                    assert!(final_aggregate.output_data.len() <= 1);
                }
                Event::NeedConsume => {
                    output_rows += downstream.pull_data().unwrap()?.num_rows();
                    output_blocks += 1;
                }
                // All output: waiting on the task channel.
                Event::Async => break,
                event => panic!("unexpected event {event:?}"),
            }
        }
        assert_eq!(output_rows as u64, groups);
        assert!(output_blocks > 1);
        drop(tx);
        Ok(())
    }

    fn create_count_params(max_block_bytes: usize) -> Result<Arc<AggregatorParams>> {
        let key_type = DataType::Number(NumberDataType::UInt64);
        let count = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count",
            params: &[],
            args_type: &[],
            distinct: false,
            order_by: &[],
        })?;
        AggregatorParams::try_create(
            Arc::new(DataSchema::new(vec![DataField::new(
                "key",
                key_type.clone(),
            )])),
            vec![key_type],
            &[0],
            &[count],
            &[vec![]],
            1024,
            max_block_bytes,
        )
    }

    /// Memory settings whose usage the test sets, see `set_memory_usage`.
    fn test_memory_settings(limit: usize) -> (MemorySettings, Arc<MemStat>) {
        let mem_stat = MemStat::create_child(None, 0, ParentMemStat::Root);
        let settings = MemorySettings::builder()
            .with_max_query_memory_usage(limit, Some(mem_stat.clone()))
            .build();
        (settings, mem_stat)
    }

    fn set_memory_usage(mem_stat: &MemStat, usage: usize) {
        let delta = usage as i64 - mem_stat.get_memory_usage() as i64;
        let _ = mem_stat.record_memory::<false>(delta, 0);
    }

    fn final_aggregate(processor: &mut Box<dyn Processor>) -> &mut TransformFinalAggregate {
        processor
            .as_any()
            .downcast_mut::<TransformFinalAggregate>()
            .unwrap()
    }

    /// Runs the processor until it needs more input or finishes, collecting its output.
    async fn run_processor(
        processor: &mut Box<dyn Processor>,
        downstream: &InputPort,
        output: &mut Vec<DataBlock>,
    ) -> Result<()> {
        loop {
            downstream.set_need_data();
            match processor.event()? {
                Event::Sync => processor.process()?,
                Event::Async => processor.async_process().await?,
                Event::NeedConsume => output.push(downstream.pull_data().unwrap()?),
                Event::NeedData | Event::Finished => return Ok(()),
            }
        }
    }

    /// The count of each group output, failing on a group output twice.
    fn group_counts(blocks: &[DataBlock]) -> HashMap<u64, u64> {
        let mut counts = HashMap::new();
        for block in blocks {
            let count = block.get_by_offset(0).to_column();
            let key = block.get_by_offset(1).to_column();
            let count = UInt64Type::try_downcast_column(&count).unwrap();
            let key = UInt64Type::try_downcast_column(&key).unwrap();
            for (key, count) in key.iter().zip(count.iter()) {
                assert!(
                    counts.insert(*key, *count).is_none(),
                    "group {key} output twice"
                );
            }
        }
        counts
    }

    fn keys_block(keys: std::ops::Range<u64>) -> DataBlock {
        DataBlock::new_from_columns(vec![UInt64Type::from_data(keys.collect::<Vec<_>>())])
    }

    // Memory pressure spills only the buckets it takes, and once it is gone the spilled buckets
    // aggregate in memory again instead of spilling every input block. Each group is output once
    // with all its rows, whether its bucket stayed in memory, spilled into the buffers of the
    // spiller (large spill blocks), or spilled to files restored by a task (small spill blocks).
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_final_aggregate_spills_buckets_on_demand() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        for max_block_bytes in [16 * 1024 * 1024, 1024] {
            let ctx = fixture.new_query_ctx().await?;
            let (tx, rx) = async_channel::unbounded();
            let params = create_count_params(max_block_bytes)?;
            let upstream = OutputPort::create();
            let input = InputPort::create();
            let output = OutputPort::create();
            let downstream = InputPort::create();
            // The ports are not yet used by a processor or executor.
            unsafe {
                connect(&input, &upstream);
                connect(&downstream, &output);
            }
            input.set_need_data();

            let mut processor = TransformFinalAggregate::try_create(
                input,
                output,
                params,
                0,
                ctx.clone(),
                tx,
                rx,
                Arc::new(AtomicU64::new(1)),
            )?;
            let limit = 1 << 30;
            let (settings, mem_stat) = test_memory_settings(limit);
            final_aggregate(&mut processor).settings = settings;

            let groups = 20_000;
            let mut output_blocks = vec![];

            // No pressure: nothing spills.
            upstream.push_data(Ok(keys_block(0..groups)));
            run_processor(&mut processor, &downstream, &mut output_blocks).await?;
            assert_eq!(final_aggregate(&mut processor).spilled_buckets, 0);

            // Just over the limit: spilling the largest bucket frees enough.
            set_memory_usage(&mem_stat, limit + 1);
            upstream.push_data(Ok(keys_block(0..groups)));
            run_processor(&mut processor, &downstream, &mut output_blocks).await?;
            let final_aggregate_ref = final_aggregate(&mut processor);
            let spilled_buckets = final_aggregate_ref.spilled_buckets;
            assert_eq!(spilled_buckets.count_ones(), 1);
            let spilled_bucket = spilled_buckets.trailing_zeros() as usize;
            let bucket_bytes = final_aggregate_ref
                .hashtable
                .as_ref()
                .unwrap()
                .payload
                .partition_bytes();
            assert_eq!(bucket_bytes[spilled_bucket], 0);
            assert!(
                bucket_bytes
                    .iter()
                    .enumerate()
                    .all(|(bucket, bytes)| bucket == spilled_bucket || *bytes != 0)
            );

            // The pressure is gone: the spilled bucket aggregates in memory again, nothing spills.
            set_memory_usage(&mem_stat, 0);
            for _ in 0..2 {
                upstream.push_data(Ok(keys_block(0..groups)));
                run_processor(&mut processor, &downstream, &mut output_blocks).await?;
            }
            let final_aggregate_ref = final_aggregate(&mut processor);
            assert_eq!(final_aggregate_ref.spilled_buckets, spilled_buckets);
            let hashtable = final_aggregate_ref.hashtable.as_ref().unwrap();
            assert_eq!(hashtable.payload.len(), groups as usize);
            assert!(
                hashtable
                    .payload
                    .partition_bytes()
                    .iter()
                    .all(|bytes| *bytes != 0)
            );
            assert!(output_blocks.is_empty());

            upstream.finish();
            run_processor(&mut processor, &downstream, &mut output_blocks).await?;
            assert!(matches!(processor.event()?, Event::Finished));

            let counts = group_counts(&output_blocks);
            assert_eq!(counts.len(), groups as usize);
            assert!(counts.values().all(|count| *count == 4));

            // Only the spilled bucket went to files, and only with blocks smaller than it.
            let spilled_files = ctx.get_spilled_files().len();
            match max_block_bytes > 1024 * 1024 {
                true => assert_eq!(spilled_files, 0),
                false => assert!(spilled_files > 0),
            }
        }
        Ok(())
    }

    // Under persistent pressure every bucket spills, as before: the groups are still output once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_final_aggregate_spills_all_buckets_under_persistent_pressure() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let (tx, rx) = async_channel::unbounded();
        let params = create_count_params(1024)?;
        let upstream = OutputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // The ports are not yet used by a processor or executor.
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        input.set_need_data();

        let mut processor = TransformFinalAggregate::try_create(
            input,
            output,
            params,
            0,
            ctx.clone(),
            tx,
            rx,
            Arc::new(AtomicU64::new(1)),
        )?;
        let limit = 1 << 20;
        let (settings, mem_stat) = test_memory_settings(limit);
        final_aggregate(&mut processor).settings = settings;
        // Far over the limit: no bucket frees enough.
        set_memory_usage(&mem_stat, limit * 1024);

        let groups = 20_000;
        let mut output_blocks = vec![];
        for _ in 0..3 {
            upstream.push_data(Ok(keys_block(0..groups)));
            run_processor(&mut processor, &downstream, &mut output_blocks).await?;
            let final_aggregate_ref = final_aggregate(&mut processor);
            assert!(final_aggregate_ref.hashtable.is_none());
            assert_eq!(
                final_aggregate_ref.spilled_buckets,
                (1 << SPILL_BUCKET_NUM) - 1
            );
        }

        upstream.finish();
        run_processor(&mut processor, &downstream, &mut output_blocks).await?;
        assert!(matches!(processor.event()?, Event::Finished));
        let counts = group_counts(&output_blocks);
        assert_eq!(counts.len(), groups as usize);
        assert!(counts.values().all(|count| *count == 3));
        Ok(())
    }

    #[test]
    fn test_buckets_to_spill_frees_the_overflow_largest_first() {
        assert_eq!(buckets_to_spill(&[0, 0, 0, 0], 0, 100), Vec::<usize>::new());
        // At least one bucket, the largest.
        assert_eq!(buckets_to_spill(&[10, 40, 20, 30], 0, 0), vec![1]);
        assert_eq!(buckets_to_spill(&[10, 40, 20, 30], 0, 40), vec![1]);
        assert_eq!(buckets_to_spill(&[10, 40, 20, 30], 0, 41), vec![1, 3]);
        assert_eq!(buckets_to_spill(&[10, 40, 0, 30], 0, 1000), vec![1, 3, 0]);
        // Already-spilled buckets come before unspilled ones.
        assert_eq!(buckets_to_spill(&[10, 40, 20, 30], 1 << 2, 15), vec![2]);
        assert_eq!(buckets_to_spill(&[10, 40, 20, 30], 1 << 2, 25), vec![2, 1]);
    }
}
