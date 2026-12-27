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

use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::check_interrupt;
use log::info;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::BufferLimits;
use crate::spillers::ReadOptions;
use crate::spillers::SpillBatch;
use crate::spillers::SpillBuffer;
use crate::spillers::SpillReader;
use crate::spillers::SpillStore;
use crate::spillers::SpilledChunk;

/// Spills serialized aggregate states by bucket.
pub struct AggregateSpiller {
    ctx: Arc<QueryContext>,
    store: SpillStore,
    buffer: SpillBuffer,
    /// The chunks written in this round, by bucket.
    buckets: Vec<Vec<SpilledChunk>>,
}

impl AggregateSpiller {
    pub fn create(ctx: Arc<QueryContext>, buckets: usize) -> Self {
        AggregateSpiller {
            store: ctx.spill_store(),
            ctx,
            buffer: SpillBuffer::new(buckets, BufferLimits {
                chunk_bytes: 8 << 20,
                total_bytes: 64 << 20,
            }),
            buckets: vec![vec![]; buckets],
        }
    }

    pub fn spill(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        let ready = self.buffer.push(bucket, block);
        self.write(ready)
    }

    fn write(&mut self, batches: Vec<SpillBatch>) -> Result<()> {
        for (bucket, blocks) in batches {
            check_interrupt()?;
            self.buckets[bucket].push(self.store.write(blocks)?);
        }
        Ok(())
    }

    /// Takes the buffered states back if this round has not written any. Otherwise
    /// they must stay with the written states of their bucket for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<SpillBatch>> {
        let written = self.buckets.iter().any(|chunks| !chunks.is_empty());
        (!written).then(|| self.buffer.drain())
    }

    /// Ends the round: returns the chunks of every bucket.
    pub fn spill_finish(&mut self) -> Result<Vec<Vec<SpilledChunk>>> {
        let rest = self.buffer.drain();
        self.write(rest)?;

        let next_round = vec![vec![]; self.buckets.len()];
        let buckets = mem::replace(&mut self.buckets, next_round);
        for (bucket, chunks) in buckets.iter().enumerate() {
            if chunks.is_empty() {
                continue;
            }
            let written = ProgressValues {
                rows: chunks.iter().map(SpilledChunk::rows).sum(),
                bytes: chunks.iter().map(SpilledChunk::bytes).sum(),
            };
            info!(
                "Write aggregate spill finished: (bucket: {}, bytes: {}, rows: {}, chunks: {})",
                bucket,
                written.bytes,
                written.rows,
                chunks.len()
            );
            self.ctx.get_aggregate_spill_progress().incr(&written);
        }
        Ok(buckets)
    }

    pub fn restore(&self, chunks: Vec<SpilledChunk>) -> SpillReader {
        self.store.read(chunks, ReadOptions::default())
    }
}
