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

use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::hash_util::hash_by_method;
use databend_common_pipeline::core::check_interrupt;

use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::common::JOIN_BUFFER_LIMITS;
use crate::pipelines::processors::transforms::hash_join::common::JoinSpiller;
use crate::pipelines::processors::transforms::hash_join::grace::grace_state::GraceHashJoinState;
use crate::pipelines::processors::transforms::hash_join::grace::grace_state::PartitionChunks;
use crate::pipelines::processors::transforms::hash_join::hybrid::HybridHashJoin;
use crate::pipelines::processors::transforms::hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join_table::hash_bits;
use crate::sessions::QueryContext;
use crate::spillers::SpillBatch;
use crate::spillers::SpillBuffer;
use crate::spillers::SpillReader;

const PARTITIONS: usize = 16;

pub struct GraceHashJoin {
    pub(crate) desc: Arc<HashJoinDesc>,
    pub(crate) hash_method_kind: HashMethodKind,
    pub(crate) function_context: FunctionContext,

    pub(crate) shift_bits: usize,

    pub(crate) stage: RestoreStage,
    pub(crate) state: Arc<GraceHashJoinState>,

    pub(crate) spiller: JoinSpiller,
    /// Rows of the side being consumed that are not written yet.
    pub(crate) buffer: SpillBuffer,
    /// Chunks of the side being consumed, by partition.
    pub(crate) partitions: Vec<PartitionChunks>,

    pub(crate) memory_hash_join: HybridHashJoin,
}

impl Join for GraceHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        match data {
            None => self.flush_buffer(),
            Some(data) => {
                let keys = self.desc.build_keys(&data, &self.function_context)?;
                self.spill_block(keys, data)
            }
        }
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.flush_buffer()?;
        for (id, chunks) in self.take_partitions() {
            self.state.add_build_chunks(id, chunks);
        }
        Ok(None)
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        let keys = self.desc.probe_keys(&data, &self.function_context)?;
        self.spill_block(keys, data)?;
        Ok(Box::new(EmptyJoinStream))
    }

    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        match self.stage {
            RestoreStage::FlushMemory => {
                self.finalize_probe_data()?;
                self.stage = RestoreStage::RestoreBuild;
                Ok(Some(Box::new(EmptyJoinStream)))
            }
            RestoreStage::RestoreBuild => {
                if !self.state.advance() {
                    return Ok(None);
                }

                self.restore_build_data()?;
                self.stage = RestoreStage::RestoreBuildFinal;
                Ok(Some(Box::new(EmptyJoinStream)))
            }
            RestoreStage::RestoreBuildFinal => {
                self.stage = RestoreStage::RestoreProbe;
                while let Some(_x) = self.memory_hash_join.final_build()? {
                    check_interrupt()?;
                }
                Ok(Some(Box::new(EmptyJoinStream)))
            }
            RestoreStage::RestoreProbe => {
                self.stage = RestoreStage::RestoreProbeFinal;
                Ok(Some(RestoreProbeStream::create(self)))
            }
            RestoreStage::RestoreProbeFinal => unsafe {
                // Note that this is safe: we are not violating the uniqueness of mutable references,
                // as the reuse of join always waits for the stream to be fully consumed.
                // However, it seems impossible to express this without using unsafe code.
                let join: &mut HybridHashJoin = &mut *(&mut self.memory_hash_join as *mut _);
                if let Some(stream) = join.final_probe()? {
                    return Ok(Some(stream));
                }

                self.stage = RestoreStage::RestoreBuild;
                self.state.release();
                self.memory_hash_join.reset();
                Ok(Some(Box::new(EmptyJoinStream)))
            },
        }
    }
}

impl GraceHashJoin {
    pub fn create(
        ctx: Arc<QueryContext>,
        function_ctx: FunctionContext,
        hash_method_kind: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<GraceHashJoinState>,
        memory_hash_join: HybridHashJoin,
        shift_bits: usize,
    ) -> Result<GraceHashJoin> {
        Ok(GraceHashJoin {
            desc,
            state,
            shift_bits,
            hash_method_kind,
            memory_hash_join,
            function_context: function_ctx,
            stage: RestoreStage::FlushMemory,
            spiller: JoinSpiller::create(&ctx)?,
            buffer: SpillBuffer::new(PARTITIONS, JOIN_BUFFER_LIMITS),
            partitions: vec![vec![]; PARTITIONS],
        })
    }

    fn restore_build_data(&mut self) -> Result<()> {
        while let Some(chunks) = self.state.steal_build_chunks() {
            let mut reader = self.spiller.read(chunks);
            loop {
                check_interrupt()?;
                let Some(data_block) = reader.read()? else {
                    break;
                };
                self.memory_hash_join.add_block(Some(data_block))?;
            }
        }

        self.memory_hash_join.add_block(None)
    }

    fn spill_block(&mut self, keys: DataBlock, data: DataBlock) -> Result<()> {
        let partition_ids = self.partition_ids(keys)?;
        let blocks = data.scatter(&partition_ids, PARTITIONS)?;
        drop(data);
        for (id, block) in blocks.into_iter().enumerate() {
            let ready = self.buffer.push(id, block);
            self.write(ready)?;
        }
        Ok(())
    }

    fn flush_buffer(&mut self) -> Result<()> {
        let rest = self.buffer.drain();
        self.write(rest)
    }

    fn write(&mut self, batches: Vec<SpillBatch>) -> Result<()> {
        for (id, blocks) in batches {
            check_interrupt()?;
            self.partitions[id].push(self.spiller.write(blocks)?);
        }
        Ok(())
    }

    /// The chunks written so far, by partition.
    fn take_partitions(&mut self) -> Vec<(usize, PartitionChunks)> {
        self.partitions
            .iter_mut()
            .map(std::mem::take)
            .enumerate()
            .filter(|(_, chunks)| !chunks.is_empty())
            .collect()
    }

    fn partition_ids(&self, mut keys: DataBlock) -> Result<Vec<u64>> {
        self.desc.remove_keys_nullable(&mut keys);

        let num_rows = keys.num_rows();
        let mut hashes = Vec::with_capacity(num_rows);
        hash_by_method(
            &self.hash_method_kind,
            keys.columns().into(),
            num_rows,
            &mut hashes,
        )?;
        for hash in hashes.iter_mut() {
            *hash = get_partition_id(*hash, self.shift_bits);
        }
        Ok(hashes)
    }

    fn finalize_probe_data(&mut self) -> Result<()> {
        self.flush_buffer()?;
        for (id, chunks) in self.take_partitions() {
            self.state.add_probe_chunks(id, chunks);
        }
        Ok(())
    }
}

/// Partition id of a row at the grace level `shift_bits / 4`.
///
/// A restored partition is joined by an in-memory hash table that hashes the same keys with the
/// same hash: the bucket index is the top bits of the hash (`hash >> hash_shift`) and the
/// early-filtering tag is the low 4 bits (`hash & 0b1111`). Partition bits taken directly from
/// either end would be constant inside a partition, e.g. the top 4 bits would leave only 1/16 of
/// the buckets reachable (1/256 one level deeper) and turn probes into long chain walks.
///
/// Each level instead takes the parity of the tag nibble and its own nibble
/// `[4 + shift_bits, 8 + shift_bits)`. Over GF(2) these parities are independent of each other
/// and of the tag bits, and they only fall within the bucket bits when the bucket index also covers
/// the tag bits (capacity above 2^(hash width - 4)), where the in-memory table already shares tag
/// and bucket bits. So inside a partition the bucket index and the tag stay as spread as the
/// remaining hash bits allow. The highest bit read is `7 + shift_bits`, which stays within the
/// hash width (32 bits for the SSE4.2 CRC hash) for every level allowed by `HybridHashJoinState`.
#[inline(always)]
fn get_partition_id(hash: u64, shift_bits: usize) -> u64 {
    debug_assert!(shift_bits + 8 <= hash_bits() as usize);
    ((hash >> (4 + shift_bits)) ^ hash) & 0b1111
}

pub enum RestoreStage {
    FlushMemory,
    RestoreBuild,
    RestoreBuildFinal,
    RestoreProbe,
    RestoreProbeFinal,
}

pub struct RestoreProbeStream<'a> {
    join: &'a mut GraceHashJoin,
    spills_reader: Option<SpillReader>,
    joined_stream: Option<Box<dyn JoinStream + 'a>>,
}

impl<'a> RestoreProbeStream<'a> {
    pub fn create(join: &'a mut GraceHashJoin) -> Box<dyn JoinStream + 'a> {
        Box::new(RestoreProbeStream {
            join,
            spills_reader: None,
            joined_stream: None,
        })
    }
}

impl JoinStream for RestoreProbeStream<'_> {
    #[allow(clippy::missing_transmute_annotations)]
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            if let Some(mut joined_stream) = self.joined_stream.take() {
                if let Some(joined_data) = joined_stream.next()? {
                    self.joined_stream = Some(joined_stream);
                    return Ok(Some(joined_data));
                }
            }

            let Some(block) = self.next_probe_block()? else {
                return Ok(None);
            };

            // Note that this is safe: we are not violating the uniqueness of mutable references,
            // as the reuse of join always waits for the stream to be fully consumed.
            // However, it seems impossible to express this without using unsafe code.
            unsafe {
                let join: &mut GraceHashJoin = &mut *(self.join as *mut _);
                self.joined_stream = Some(std::mem::transmute(
                    join.memory_hash_join.probe_block(block)?,
                ));
            }
        }
    }
}

impl RestoreProbeStream<'_> {
    fn next_probe_block(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;
            if self.spills_reader.is_none() {
                let Some(chunks) = self.join.state.steal_probe_chunks() else {
                    return Ok(None);
                };
                self.spills_reader = Some(self.join.spiller.read(chunks));
            }

            if let Some(mut spills_reader) = self.spills_reader.take() {
                if let Some(v) = spills_reader.read()? {
                    self.spills_reader = Some(spills_reader);
                    return Ok(Some(v));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::get_partition_id;
    use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashTable;

    // A uniform hash truncated to `width` bits: 32 models the SSE4.2 CRC hash, 64 the others.
    fn hash(key: u64, width: u32) -> u64 {
        let mut h = key;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51afd7ed558ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
        h ^= h >> 33;
        h >> (64 - width)
    }

    // Buckets and tags reached by the hashes of one partition after `levels` grace levels,
    // sampling 8x the capacity so that a correct partitioning reaches about all of them.
    fn partition_coverage(width: u32, levels: usize, build_rows: usize) -> (f64, usize) {
        let capacity = HashJoinHashTable::<u64>::with_build_row_num(build_rows)
            .pointers
            .len();
        let hash_shift = width - capacity.trailing_zeros();

        let mut buckets = HashSet::new();
        let mut tags = HashSet::new();
        let mut sampled = 0;
        let mut key = 0;
        while sampled < capacity * 8 {
            key += 1;
            let h = hash(key, width);
            if (0..levels).all(|level| get_partition_id(h, level * 4) == 5) {
                buckets.insert(h >> hash_shift);
                tags.insert(h & 0b1111);
                sampled += 1;
            }
        }
        (buckets.len() as f64 / capacity as f64, tags.len())
    }

    #[test]
    fn test_partition_keeps_all_buckets_reachable() {
        for width in [32, 64] {
            for levels in [1, 2] {
                let (bucket_coverage, tags) = partition_coverage(width, levels, 1 << 10);
                assert!(
                    bucket_coverage > 0.99,
                    "width {width}, levels {levels}: only {bucket_coverage} of buckets reachable"
                );
                assert_eq!(tags, 16, "width {width}, levels {levels}");
            }
        }
    }

    #[test]
    fn test_partition_is_balanced() {
        for width in [32, 64] {
            for shift_bits in [0, 4, 24] {
                let mut counts = [0usize; 16];
                for key in 0..(1 << 16) {
                    counts[get_partition_id(hash(key, width), shift_bits) as usize] += 1;
                }
                let expected = (1 << 16) / 16;
                for count in counts {
                    assert!(
                        count.abs_diff(expected) < expected / 10,
                        "width {width}, shift {shift_bits}: {counts:?}"
                    );
                }
            }
        }
    }
}
