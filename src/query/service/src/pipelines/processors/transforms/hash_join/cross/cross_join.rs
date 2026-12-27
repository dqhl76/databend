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

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::MemorySettings;

use super::probe::CrossJoinProbe;
use super::replay::CrossReplayState;
use super::replay::ProbeSource;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::common::JOIN_BUFFER_LIMITS;
use crate::pipelines::processors::transforms::hash_join::common::JoinSpiller;
use crate::pipelines::processors::transforms::hash_join::common::SquashBlocks;
use crate::pipelines::processors::transforms::hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::spillers::SpillBatch;
use crate::spillers::SpillBuffer;
use crate::spillers::SpillReader;
use crate::spillers::SpilledChunk;

/// The build bytes a processor holds even under memory pressure. Every round reads the whole probe
/// side again, so small rounds would cost more than they save.
const MIN_BUILD_BYTES: usize = 32 * 1024 * 1024;

enum ReplayStage {
    FlushProbe,
    RestoreBuild,
    Probe,
}

/// Joins every build row with every probe row, filtered by the join condition.
///
/// The build side stays in memory until it causes memory pressure. Then both sides are spilled
/// and `final_probe` joins them in rounds, see [`CrossReplayState`].
pub struct CrossJoin {
    desc: Arc<HashJoinDesc>,
    basic_state: Arc<BasicHashJoinState>,
    replay_state: Arc<CrossReplayState>,
    /// All columns of the build chunks, which are stored projected.
    chunk_columns: BTreeSet<usize>,

    /// Blocks of the side being consumed, while it is not spilled.
    squash_blocks: SquashBlocks,
    filter_executor: Option<FilterExecutor>,
    max_block_size: usize,
    max_block_bytes: usize,

    memory_settings: MemorySettings,
    /// Build bytes this processor added to memory, in this round once the join spills.
    build_bytes: usize,
    /// [`MIN_BUILD_BYTES`], or 0 if the spill is forced.
    min_build_bytes: usize,
    spiller: JoinSpiller,
    /// Rows of the side being spilled that are not written yet, and the chunks that are.
    buffer: SpillBuffer,
    spilled: Vec<SpilledChunk>,
    /// Reads the build chunks. It stays open across rounds, as it reads ahead.
    build_reader: Option<SpillReader>,
    /// Probe rows without columns to replay.
    probe_rows: usize,

    stage: ReplayStage,
    round: usize,
}

impl CrossJoin {
    pub fn create(
        ctx: Arc<QueryContext>,
        function_ctx: FunctionContext,
        desc: Arc<HashJoinDesc>,
        basic_state: Arc<BasicHashJoinState>,
        replay_state: Arc<CrossReplayState>,
    ) -> Result<CrossJoin> {
        let settings = ctx.get_settings();
        let max_block_size = (settings.get_max_block_size()? as usize).max(1);
        let max_block_bytes = settings.get_max_block_bytes()? as usize;
        let filter_executor = desc.other_predicate.clone().map(|predicate| {
            FilterExecutor::new(
                predicate,
                function_ctx,
                max_block_size,
                None,
                &BUILTIN_FUNCTIONS,
                false,
            )
        });

        Ok(CrossJoin {
            basic_state,
            replay_state,
            chunk_columns: (0..desc.build_projection.len()).collect(),
            squash_blocks: SquashBlocks::new(max_block_size, max_block_bytes),
            filter_executor,
            max_block_size,
            max_block_bytes,
            memory_settings: MemorySettings::from_join_settings(&ctx)?,
            build_bytes: 0,
            min_build_bytes: match settings.get_force_join_data_spill()? {
                true => 0,
                false => MIN_BUILD_BYTES,
            },
            spiller: JoinSpiller::create(&ctx)?,
            buffer: SpillBuffer::new(1, JOIN_BUFFER_LIMITS),
            spilled: vec![],
            build_reader: None,
            probe_rows: 0,
            stage: ReplayStage::FlushProbe,
            round: 0,
            desc,
        })
    }

    fn need_spill(&self) -> bool {
        // A cache scan reads the build chunks from memory.
        !self.desc.build_side_cached
            // Rows without columns take no memory, and cannot be spilled.
            && !self.desc.build_projection.is_empty()
            && self.build_bytes >= self.min_build_bytes
            && self.memory_settings.check_spill()
    }

    fn spill_block(&mut self, block: DataBlock) -> Result<()> {
        let ready = self.buffer.push(0, block);
        self.write(ready)
    }

    fn write(&mut self, batches: Vec<SpillBatch>) -> Result<()> {
        for (_, blocks) in batches {
            check_interrupt()?;
            self.spilled.push(self.spiller.write(blocks)?);
        }
        Ok(())
    }

    /// Writes what is still buffered and returns all chunks written, if any.
    fn finish_spill(&mut self) -> Result<Option<Vec<SpilledChunk>>> {
        let rest = self.buffer.drain();
        self.write(rest)?;
        let chunks = std::mem::take(&mut self.spilled);
        Ok((!chunks.is_empty()).then_some(chunks))
    }

    fn spill_build_chunks(&mut self) -> Result<()> {
        while let Some(chunk) = self.basic_state.pop_chunk() {
            self.spill_block(chunk)?;
        }
        Ok(())
    }

    fn flush_probe(&mut self) -> Result<()> {
        if let Some(chunks) = self.finish_spill()? {
            self.replay_state
                .add_probe_source(ProbeSource::Chunks(chunks));
        }
        if self.probe_rows > 0 {
            self.replay_state
                .add_probe_source(ProbeSource::Rows(self.probe_rows));
        }
        Ok(())
    }

    fn next_build_block(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;
            if let Some(reader) = &mut self.build_reader {
                if let Some(block) = reader.read()? {
                    self.replay_state.finish_build_rows(block.num_rows());
                    return Ok(Some(block));
                }
                self.build_reader = None;
            }

            let Some(chunks) = self.replay_state.steal_build_chunks() else {
                return Ok(None);
            };
            self.build_reader = Some(self.spiller.read(chunks));
        }
    }

    /// Loads build blocks until this processor holds enough and memory is short.
    fn restore_build(&mut self) -> Result<()> {
        self.build_bytes = 0;
        while self.build_bytes == 0
            || self.build_bytes < self.min_build_bytes
            || !self.memory_settings.check_spill()
        {
            let Some(block) = self.next_build_block()? else {
                break;
            };
            self.build_bytes += block.memory_size();
            self.basic_state.push_chunk(block);
        }
        Ok(())
    }

    fn stream(&mut self) -> CrossJoinStream<'_> {
        CrossJoinStream {
            basic_state: &self.basic_state,
            chunk_columns: &self.chunk_columns,
            filter_executor: &mut self.filter_executor,
            max_block_size: self.max_block_size,
            max_block_bytes: self.max_block_bytes,
            cursor: None,
        }
    }
}

impl Join for CrossJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        let mut chunk = match data {
            Some(data) => {
                let block = data.project(&self.desc.build_projection);
                self.build_bytes += block.memory_size();
                self.squash_blocks.add_block(block)?
            }
            None => self.squash_blocks.finalize()?,
        };
        while let Some(ready) = chunk {
            self.basic_state.push_chunk(ready);
            chunk = self.squash_blocks.take_ready()?;
        }

        if !self.replay_state.is_spilled() && self.need_spill() {
            self.replay_state.set_spilled();
        }
        if self.replay_state.is_spilled() {
            self.spill_build_chunks()?;
        }
        Ok(())
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        if self.replay_state.is_spilled() {
            // Processors that finished before the spill started left their chunks in memory.
            self.spill_build_chunks()?;
            if let Some(chunks) = self.finish_spill()? {
                self.replay_state.add_build_chunks(chunks);
            }
        }
        Ok(None)
    }

    fn can_skip_probe(&self) -> bool {
        true
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        let probe = data.project(&self.desc.probe_projection);
        if !self.replay_state.is_spilled() {
            let mut stream = self.stream();
            stream.start(probe);
            return Ok(Box::new(stream));
        }

        if probe.num_columns() == 0 {
            self.probe_rows += probe.num_rows();
        } else {
            self.spill_block(probe)?;
        }
        Ok(Box::new(EmptyJoinStream))
    }

    /// Every returned stream is one stage: the processors wait for each other after it.
    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        if !self.replay_state.is_spilled() {
            return Ok(None);
        }

        match self.stage {
            ReplayStage::FlushProbe => {
                self.flush_probe()?;
                self.stage = ReplayStage::RestoreBuild;
                Ok(Some(Box::new(EmptyJoinStream)))
            }
            ReplayStage::RestoreBuild => {
                if !self.replay_state.enter_round(self.round, &self.basic_state) {
                    return Ok(None);
                }
                self.round += 1;
                self.restore_build()?;
                self.stage = ReplayStage::Probe;
                Ok(Some(Box::new(EmptyJoinStream)))
            }
            ReplayStage::Probe => {
                self.stage = ReplayStage::RestoreBuild;
                Ok(Some(Box::new(ReplayProbeStream {
                    replay_state: self.replay_state.clone(),
                    spiller: self.spiller.clone(),
                    reader: None,
                    stream: self.stream(),
                })))
            }
        }
    }
}

/// Joins one probe block with the build chunks in memory.
struct CrossJoinStream<'a> {
    basic_state: &'a BasicHashJoinState,
    chunk_columns: &'a BTreeSet<usize>,
    filter_executor: &'a mut Option<FilterExecutor>,
    max_block_size: usize,
    max_block_bytes: usize,
    cursor: Option<CrossJoinProbe>,
}

impl CrossJoinStream<'_> {
    fn start(&mut self, probe: DataBlock) {
        self.cursor = Some(CrossJoinProbe::new(
            probe,
            *self.basic_state.build_rows,
            self.max_block_bytes,
        ));
    }
}

impl JoinStream for CrossJoinStream<'_> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        let build_blocks = &self.basic_state.chunks;
        let Some(cursor) = self
            .cursor
            .as_mut()
            .filter(|cursor| !cursor.is_finished(build_blocks))
        else {
            return Ok(None);
        };

        let block = cursor.next(
            build_blocks,
            self.chunk_columns,
            self.filter_executor,
            self.max_block_size,
        )?;
        // The condition may reject whole batches: yield, so that a closed output is noticed.
        Ok(Some(block.unwrap_or_else(DataBlock::empty)))
    }
}

/// Joins the spilled probe side with the build chunks of one round.
struct ReplayProbeStream<'a> {
    replay_state: Arc<CrossReplayState>,
    spiller: JoinSpiller,
    reader: Option<SpillReader>,
    stream: CrossJoinStream<'a>,
}

impl ReplayProbeStream<'_> {
    fn next_probe_block(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;
            if let Some(reader) = &mut self.reader {
                if let Some(block) = reader.read()? {
                    return Ok(Some(block));
                }
                self.reader = None;
            }

            match self.replay_state.steal_probe_source() {
                None => return Ok(None),
                Some(ProbeSource::Rows(rows)) => return Ok(Some(DataBlock::new(vec![], rows))),
                Some(ProbeSource::Chunks(chunks)) => self.reader = Some(self.spiller.read(chunks)),
            }
        }
    }
}

impl JoinStream for ReplayProbeStream<'_> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            if let Some(block) = self.stream.next()? {
                return Ok(Some(block));
            }
            let Some(probe) = self.next_probe_block()? else {
                return Ok(None);
            };
            self.stream.start(probe);
        }
    }
}
