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

use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::BufferLimits;
use crate::spillers::ReadOptions;
use crate::spillers::SpillReader;
use crate::spillers::SpillStore;
use crate::spillers::SpilledChunk;

/// What a join processor buffers of the side it spills.
pub const JOIN_BUFFER_LIMITS: BufferLimits = BufferLimits {
    chunk_bytes: 8 << 20,
    total_bytes: 64 << 20,
};

/// Writes and reads the blocks spilled by a join.
#[derive(Clone)]
pub struct JoinSpiller {
    ctx: Arc<QueryContext>,
    store: SpillStore,
    options: ReadOptions,
}

impl JoinSpiller {
    pub fn create(ctx: &Arc<QueryContext>) -> Result<JoinSpiller> {
        Ok(JoinSpiller {
            ctx: ctx.clone(),
            store: ctx.spill_store(),
            options: ReadOptions {
                max_rows: ctx.get_settings().get_max_block_size()? as usize,
                ..Default::default()
            },
        })
    }

    pub fn write(&self, blocks: Vec<DataBlock>) -> Result<SpilledChunk> {
        let chunk = self.store.write(blocks)?;
        self.ctx.get_join_spill_progress().incr(&ProgressValues {
            rows: chunk.rows(),
            bytes: chunk.bytes(),
        });
        Ok(chunk)
    }

    pub fn read(&self, chunks: Vec<SpilledChunk>) -> SpillReader {
        self.store.read(chunks, self.options)
    }
}
