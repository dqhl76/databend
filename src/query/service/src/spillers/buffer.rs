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

use databend_common_expression::DataBlock;

/// When a [`SpillBuffer`] hands out the blocks of a partition.
#[derive(Clone, Copy, Debug)]
pub struct BufferLimits {
    /// Bytes of one partition that are worth a write.
    pub chunk_bytes: usize,
    /// Bytes of all partitions. Above it the largest partition is written first.
    pub total_bytes: usize,
}

/// The blocks of one partition that are written together.
pub type SpillBatch = (usize, Vec<DataBlock>);

#[derive(Default)]
struct PendingBlocks {
    blocks: Vec<DataBlock>,
    bytes: usize,
}

/// Collects small blocks by partition until they are worth a write. It only holds memory: the
/// owner writes the batches it hands out, or takes them back.
pub struct SpillBuffer {
    limits: BufferLimits,
    partitions: Vec<PendingBlocks>,
    bytes: usize,
}

impl SpillBuffer {
    pub fn new(partitions: usize, limits: BufferLimits) -> Self {
        SpillBuffer {
            limits,
            partitions: (0..partitions).map(|_| PendingBlocks::default()).collect(),
            bytes: 0,
        }
    }

    /// Adds `block` to `partition` and returns the batches to write now.
    pub fn push(&mut self, partition: usize, block: DataBlock) -> Vec<SpillBatch> {
        let mut ready = vec![];
        if block.is_empty() {
            return ready;
        }

        // A block of several chunks is cut, so that it is also read back chunk by chunk.
        let bytes = block.estimate_block_size(block.num_columns());
        let rows = block.num_rows();
        let pieces = (bytes / self.limits.chunk_bytes.max(1)).clamp(1, rows);
        if pieces == 1 {
            self.add(partition, block, bytes, &mut ready);
        } else {
            for piece in 0..pieces {
                let range = rows * piece / pieces..rows * (piece + 1) / pieces;
                self.add(partition, block.slice(range), bytes / pieces, &mut ready);
            }
        }

        while self.bytes > self.limits.total_bytes {
            let largest = (0..self.partitions.len()).max_by_key(|id| self.partitions[*id].bytes);
            match largest {
                Some(largest) => ready.extend(self.take(largest)),
                None => break,
            }
        }
        ready
    }

    fn add(
        &mut self,
        partition: usize,
        block: DataBlock,
        bytes: usize,
        ready: &mut Vec<SpillBatch>,
    ) {
        let pending = &mut self.partitions[partition];
        pending.blocks.push(block);
        pending.bytes += bytes;
        self.bytes += bytes;
        if pending.bytes >= self.limits.chunk_bytes {
            ready.extend(self.take(partition));
        }
    }

    fn take(&mut self, partition: usize) -> Option<SpillBatch> {
        let pending = mem::take(&mut self.partitions[partition]);
        self.bytes -= pending.bytes;
        (!pending.blocks.is_empty()).then_some((partition, pending.blocks))
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.iter().all(|p| p.blocks.is_empty())
    }

    /// Takes every block still held, one batch per partition.
    pub fn drain(&mut self) -> Vec<SpillBatch> {
        (0..self.partitions.len())
            .filter_map(|partition| self.take(partition))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;

    use super::*;

    fn block(rows: usize) -> DataBlock {
        DataBlock::new_from_columns(vec![Int64Type::from_data(vec![7i64; rows])])
    }

    fn shape(batches: &[SpillBatch]) -> Vec<(usize, Vec<usize>)> {
        batches
            .iter()
            .map(|(id, blocks)| (*id, blocks.iter().map(|b| b.num_rows()).collect()))
            .collect()
    }

    #[test]
    fn test_push_and_drain() {
        let mut buffer = SpillBuffer::new(3, BufferLimits {
            chunk_bytes: 100 * 8,
            total_bytes: 150 * 8,
        });
        assert!(buffer.push(0, block(0)).is_empty());
        assert!(buffer.push(0, block(60)).is_empty());
        // The partition is worth a write.
        assert_eq!(shape(&buffer.push(0, block(40))), vec![(0, vec![60, 40])]);

        // All partitions hold too much: the largest goes first.
        assert!(buffer.push(0, block(50)).is_empty());
        assert!(buffer.push(1, block(70)).is_empty());
        assert_eq!(shape(&buffer.push(2, block(40))), vec![(1, vec![70])]);

        assert_eq!(shape(&buffer.drain()), vec![(0, vec![50]), (2, vec![40])]);
        assert!(buffer.drain().is_empty());
        assert_eq!(buffer.bytes, 0);
    }

    #[test]
    fn test_push_cuts_large_blocks() {
        let mut buffer = SpillBuffer::new(1, BufferLimits {
            chunk_bytes: 100 * 8,
            total_bytes: 1000 * 8,
        });
        assert_eq!(shape(&buffer.push(0, block(250))), vec![
            (0, vec![125]),
            (0, vec![125])
        ]);
        assert!(buffer.drain().is_empty());
    }
}
