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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader as SortSpillReader;
use databend_common_pipeline_transforms::traits::SpilledBlock;

use super::ReadOptions;
use super::SpillReader;
use super::SpillStore;
use super::SpilledChunk;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

#[derive(Clone)]
pub struct SortSpillerImpl {
    store: SpillStore,
    memory_settings: MemorySettings,
    use_parquet: bool,
}

impl SortSpillerImpl {
    pub fn new(ctx: Arc<QueryContext>) -> Result<Self> {
        Ok(SortSpillerImpl {
            store: ctx.spill_store(),
            memory_settings: MemorySettings::from_sort_settings(&ctx)?,
            use_parquet: ctx.get_settings().get_spilling_file_format()?.is_parquet(),
        })
    }
}

impl SortSpiller for SortSpillerImpl {
    type Reader = SortReader;

    fn spill(&self, block: DataBlock) -> Result<SpilledBlock> {
        let chunk = self.store.write_as(vec![block], self.use_parquet)?;
        Ok(SpilledBlock::new(chunk))
    }

    fn reader(&self, block: &SpilledBlock) -> Result<SortReader> {
        let Some(chunk) = block.downcast_ref::<SpilledChunk>() else {
            return Err(ErrorCode::Internal("Not a block spilled by this sort"));
        };
        let reader = self.store.read(vec![chunk.clone()], ReadOptions::default());
        Ok(SortReader(reader))
    }

    fn memory_settings(&self) -> &MemorySettings {
        &self.memory_settings
    }
}

pub struct SortReader(SpillReader);

impl SortSpillReader for SortReader {
    fn read(mut self) -> Result<DataBlock> {
        self.0
            .read()?
            .ok_or_else(|| ErrorCode::Internal("A spilled sort block has no rows"))
    }
}
