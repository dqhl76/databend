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
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_storages_common_cache::TempPath;

use crate::MemorySettings;

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub enum Location {
    Remote(String),
    Local(TempPath),
}

impl Location {
    pub fn is_local(&self) -> bool {
        matches!(self, Location::Local(_))
    }

    pub fn is_remote(&self) -> bool {
        matches!(self, Location::Remote(_))
    }
}

/// A block spilled by a [`SortSpiller`], which only knows itself where the block is.
#[derive(Clone)]
pub struct SpilledBlock(Arc<dyn Any + Send + Sync>);

impl SpilledBlock {
    pub fn new<T: Any + Send + Sync>(block: T) -> Self {
        SpilledBlock(Arc::new(block))
    }

    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        self.0.downcast_ref()
    }

    fn address(&self) -> usize {
        Arc::as_ptr(&self.0).cast::<()>() as usize
    }
}

impl PartialEq for SpilledBlock {
    fn eq(&self, other: &Self) -> bool {
        self.address() == other.address()
    }
}

impl Eq for SpilledBlock {}

impl Hash for SpilledBlock {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.address().hash(state)
    }
}

impl std::fmt::Debug for SpilledBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SpilledBlock({:#x})", self.address())
    }
}

/// A prefetched spill block, decoded on the consuming processor's thread.
pub trait SpillReader: Send {
    fn read(self) -> Result<DataBlock>;
}

pub trait SortSpiller: Clone + Send + Sync + 'static {
    type Reader: SpillReader;

    fn spill(&self, data_block: DataBlock) -> Result<SpilledBlock>;
    fn reader(&self, block: &SpilledBlock) -> Result<Self::Reader>;
    fn memory_settings(&self) -> &MemorySettings;
}

#[async_trait::async_trait]
pub trait DataBlockSpill: Clone + Send + Sync + 'static {
    async fn spill(&self, data_block: DataBlock) -> Result<Location> {
        self.merge_and_spill(vec![data_block]).await
    }
    async fn merge_and_spill(&self, data_block: Vec<DataBlock>) -> Result<Location>;
    async fn restore(&self, location: &Location) -> Result<DataBlock>;
}
