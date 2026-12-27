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

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use crate::spillers::SpilledChunk;

/// The chunks one processor spilled for one partition.
pub type PartitionChunks = Vec<SpilledChunk>;

/// What all processors spilled for one partition.
#[derive(Default)]
struct SpilledPartition {
    build: Vec<PartitionChunks>,
    probe: Vec<PartitionChunks>,
}

#[derive(Default)]
enum Restore {
    #[default]
    Idle,
    Partition(SpilledPartition),
    Finished,
}

#[derive(Default)]
struct GraceState {
    /// The spilled partitions that are not restored yet.
    partitions: BTreeMap<usize, SpilledPartition>,
    /// The partition that all processors restore together.
    current: Restore,
}

/// The partitions spilled by one level of a join, shared by its processors.
#[derive(Default)]
pub struct GraceHashJoinState(Mutex<GraceState>);

impl GraceHashJoinState {
    pub fn add_build_chunks(&self, partition: usize, chunks: PartitionChunks) {
        let mut state = self.lock();
        let partition = state.partitions.entry(partition).or_default();
        partition.build.push(chunks);
    }

    pub fn add_probe_chunks(&self, partition: usize, chunks: PartitionChunks) {
        let mut state = self.lock();
        let partition = state.partitions.entry(partition).or_default();
        partition.probe.push(chunks);
    }

    /// The `index`-th list of spilled build chunks. They stay listed until the probe input is
    /// finished.
    pub fn build_chunks(&self, index: usize) -> Option<PartitionChunks> {
        let state = self.lock();
        let mut lists = state.partitions.values().flat_map(|p| &p.build);
        lists.nth(index).cloned()
    }

    /// Moves to the next partition unless another processor already did. Returns false if there is
    /// none.
    pub fn advance(&self) -> bool {
        let mut state = self.lock();
        if matches!(state.current, Restore::Idle) {
            state.current = match state.partitions.pop_first() {
                Some((_, partition)) => Restore::Partition(partition),
                None => Restore::Finished,
            };
        }
        matches!(state.current, Restore::Partition(_))
    }

    /// Ends the current partition.
    pub fn release(&self) {
        self.lock().current = Restore::Idle;
    }

    /// Takes build chunks of the current partition.
    pub fn steal_build_chunks(&self) -> Option<PartitionChunks> {
        match &mut self.lock().current {
            Restore::Partition(partition) => partition.build.pop(),
            _ => None,
        }
    }

    /// Takes probe chunks of the current partition.
    pub fn steal_probe_chunks(&self) -> Option<PartitionChunks> {
        match &mut self.lock().current {
            Restore::Partition(partition) => partition.probe.pop(),
            _ => None,
        }
    }

    fn lock(&self) -> MutexGuard<'_, GraceState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
