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

// A new AggregateHashtable which inspired by duckdb's https://duckdb.org/2022/03/07/aggregate-hashtable.html

use std::sync::Arc;

use bumpalo::Bump;
use databend_common_exception::Result;
use smallvec::SmallVec;

use super::BATCH_SIZE;
use super::DictValueHashes;
use super::HashIndex;
use super::HashTableConfig;
use super::Payload;
use super::StateAddr;
use super::group_hash_entries;
use super::hash_index::PREFETCH_DISTANCE;
use super::hash_index_adapter::AdapterImpl;
use super::hash_index_adapter::PartitionAdapterImpl;
use super::partial_controller::DistinctSampler;
use super::partial_controller::PartialAddStats;
use super::partitioned_payload::PartitionedPayload;
use super::payload::GroupRows;
use super::payload_flush::PayloadFlushState;
use super::probe_state::ProbeState;
use super::row_ptr::RowIds;
use super::row_ptr::RowPtr;
use crate::BlockEntry;
use crate::Column;
use crate::ProjectedBlock;
use crate::aggregate::aggregate_function::AggregateCallRef;
use crate::aggregate::aggregate_function::AggregateStateSet;
use crate::types::DataType;
use crate::types::EncodedColumn;

const SMALL_CAPACITY_RESIZE_COUNT: usize = 4;

/// The rows per code below which [`AggregateHashTable::add_groups`] does not probe by codes.
const ROWS_PER_CODE: usize = 4;

/// The rows per code of a block below which [`AggregateHashTable::add_groups_partial`] does not
/// probe by codes. The codes of a block are shared by its slices, and the partial table sees each
/// group once per window instead of once per final table, so fewer rows per code still pay.
const PARTIAL_ROWS_PER_CODE: usize = 2;

#[derive(Default)]
struct GroupKeyState {
    dict_hashes: Option<DictValueHashes>,
    // Independent code dimensions: (group column index, mixed-radix stride).
    code_columns: SmallVec<[(usize, usize); 4]>,
    rank_of_code: Vec<u32>,
    code_addresses: Vec<RowPtr>,
    /// The states of the groups of `code_addresses`.
    code_places: Vec<StateAddr>,
}

/// Codes alone identify values only if a nullable key has no NULL rows. Keep
/// the wrapper on the actual group key (including when probing representatives).
fn group_key_by_codes(entry: &BlockEntry) -> Option<&EncodedColumn> {
    let column = match entry.as_column()? {
        Column::Nullable(nullable) if nullable.validity().null_count() == 0 => nullable.column(),
        column => column,
    };
    match column {
        Column::Encoded(encoded) => Some(encoded),
        _ => None,
    }
}

impl GroupKeyState {
    /// Sets up probing by codes if every group key is an encoded column, with at least
    /// `rows_per_code` rows per combination of codes.
    fn init_codes(
        &mut self,
        group_columns: ProjectedBlock,
        row_count: usize,
        rows_per_code: usize,
    ) {
        let mut code_space = 1usize;
        for (index, entry) in group_columns.iter().enumerate() {
            let Some(encoded) = group_key_by_codes(entry) else {
                return;
            };
            let (codes, count) = encoded.codes();
            // Dictionary projections retain their input keys. Check sharing once per block.
            if self.code_columns.iter().any(|(column, _)| {
                group_key_by_codes(&group_columns[*column])
                    .is_some_and(|other| codes.shares_storage(other.codes().0))
            }) {
                continue;
            }
            let stride = code_space;
            let Ok(count) = usize::try_from(count) else {
                return;
            };
            let Some(next_space) = code_space.checked_mul(count) else {
                return;
            };
            code_space = next_space;
            if code_space.saturating_mul(rows_per_code) > row_count {
                return;
            }
            self.code_columns.push((index, stride));
        }
        if u32::try_from(code_space).is_err() {
            return;
        }
        self.rank_of_code.resize(code_space, u32::MAX);
        self.code_addresses.resize(code_space, RowPtr::null());
        self.code_places.resize(code_space, StateAddr::null());
    }

    /// Forgets the groups of the codes.
    fn clear_addresses(&mut self) {
        self.code_addresses.fill(RowPtr::null());
        self.code_places.fill(StateAddr::null());
    }
}

/// The group keys of an input block that [`AggregateHashTable::add_groups_partial`] aggregates in
/// slices: the slices share the dictionaries of the block, so the groups of its codes are found
/// once for all of them, or else its dictionaries are hashed once.
pub struct BlockGroupKeys {
    state: GroupKeyState,
    /// The payload the groups of the codes are in: they are found again once it is taken.
    payload_id: Option<u64>,
}

impl BlockGroupKeys {
    pub fn new(group_columns: ProjectedBlock, row_count: usize) -> Self {
        let mut state = GroupKeyState::default();
        state.init_codes(group_columns, row_count, PARTIAL_ROWS_PER_CODE);
        if state.code_addresses.is_empty() {
            state.dict_hashes = DictValueHashes::new(group_columns, row_count);
        }
        BlockGroupKeys {
            state,
            payload_id: None,
        }
    }

    /// Whether the groups are found by the codes of the rows.
    pub fn by_codes(&self) -> bool {
        !self.state.code_addresses.is_empty()
    }
}

/// Index capacity of a new table, and of a partial table restarted after it emits.
const INITIAL_CAPACITY: usize = 8192 * 4;
const MIN_PARTITION_CAPACITY: usize = 512;

/// Growth policy shared by single and partitioned indices: grow by 4x for the first
/// `SMALL_CAPACITY_RESIZE_COUNT` resizes to avoid repeated early rehashes, then by 2x.
fn next_growth_capacity(current: usize, resize_count: usize) -> usize {
    if resize_count < SMALL_CAPACITY_RESIZE_COUNT {
        current * 4
    } else {
        current * 2
    }
}

/// Inserts every row of `payload` (belonging to `partition`) into `hash_index`, prefetching
/// upcoming slot chunks while scanning pages sequentially.
fn insert_partition_into_index(
    hash_index: &mut HashIndex,
    row_ids: &RowIds,
    partition: usize,
    payload: &Payload,
) {
    for (page_index, page) in payload.pages.iter().enumerate() {
        let first_row_id = row_ids.first_row_id(partition, page_index);
        for idx in 0..page.rows {
            // Setting a slot reads its chunk first: fetch the chunks of the rows ahead,
            // the rows of a page being read in order.
            if idx + PREFETCH_DISTANCE < page.rows {
                let ahead = payload.data_ptr(page, idx + PREFETCH_DISTANCE);
                hash_index.prefetch(ahead.hash(&payload.row_layout));
            }
            let row_ptr = payload.data_ptr(page, idx);
            let hash = row_ptr.hash(&payload.row_layout);
            hash_index.probe_slot_and_set(hash, first_row_id | idx as u64);
        }
    }
}

struct SingleHashIndex {
    index: HashIndex,
    resize_count: usize,
}

impl SingleHashIndex {
    fn new(payload: &PartitionedPayload) -> Self {
        let new_rows = HashIndex::threshold_for_capacity(HashIndex::slots_for(INITIAL_CAPACITY));
        Self {
            index: HashIndex::with_capacity(INITIAL_CAPACITY, payload.max_row_id(new_rows)),
            resize_count: 0,
        }
    }

    fn probe_and_create(
        &mut self,
        payload: &mut PartitionedPayload,
        state: &mut ProbeState,
        groups: GroupRows,
        row_count: usize,
        source_states: Option<&[StateAddr; BATCH_SIZE]>,
    ) -> usize {
        if row_count + self.index.count() > self.index.resize_threshold() {
            let new_capacity = next_growth_capacity(self.index.capacity(), self.resize_count);
            self.resize(payload, new_capacity);
        }

        let mut adapter = AdapterImpl {
            payload,
            groups,
            source_states,
        };
        self.index.probe_and_create(state, row_count, &mut adapter)
    }

    fn resize(&mut self, payload: &mut PartitionedPayload, new_capacity: usize) {
        self.resize_count += 1;
        // Free the old index before allocating the new one so the two never coexist in memory.
        self.index = HashIndex::dummy();
        // Every row of the payload is in the index, and the index grows again before it holds
        // more groups than its threshold: the ids it can meet until then are known now.
        let new_capacity = HashIndex::slots_for(new_capacity);
        let new_rows =
            HashIndex::threshold_for_capacity(new_capacity).saturating_sub(payload.len());
        let mut hash_index = HashIndex::with_capacity(new_capacity, payload.max_row_id(new_rows));
        payload.renumber_pages();
        for (partition, part_payload) in payload.payloads.iter().enumerate() {
            insert_partition_into_index(&mut hash_index, &payload.row_ids, partition, part_payload);
        }
        self.index = hash_index;
    }

    /// Empty the index for the next window of a partial table, widening row ids if the next
    /// window's rows would exceed the current id width.
    fn restart(&mut self, payload: &PartitionedPayload) {
        let capacity = self.index.capacity();
        let max_id = payload.max_row_id(self.index.resize_threshold());
        if self.index.holds_id(max_id) {
            self.index.reset();
        } else {
            self.index = HashIndex::dummy();
            self.index = HashIndex::with_capacity(capacity, max_id);
        }
    }

    fn reset_initial(&mut self, payload: &PartitionedPayload) {
        self.index = HashIndex::dummy();
        let new_rows = HashIndex::threshold_for_capacity(HashIndex::slots_for(INITIAL_CAPACITY));
        self.index = HashIndex::with_capacity(INITIAL_CAPACITY, payload.max_row_id(new_rows));
    }

    fn add_partition_bytes(&self, payload: &PartitionedPayload, bytes: &mut [usize]) {
        let total_rows = payload.len();
        let index_bytes = self.index.allocated_bytes();
        if total_rows > 0 && index_bytes > 0 {
            for (b, part_payload) in bytes.iter_mut().zip(&payload.payloads) {
                *b += index_bytes.saturating_mul(part_payload.len()) / total_rows;
            }
        }
    }
}

struct PartitionSlot {
    index: HashIndex,
    resize_count: usize,
}

impl PartitionSlot {
    fn new() -> Self {
        Self {
            index: HashIndex::dummy(),
            resize_count: 0,
        }
    }

    fn clear_index(&mut self) {
        self.index = HashIndex::dummy();
        self.resize_count = 0;
    }
}

/// One independent `HashIndex` per partition so spilling a partition drops only its slot in O(1)
/// with zero rebuild of surviving partitions.
struct PartitionedHashIndex {
    slots: Vec<PartitionSlot>,
    initial_capacity: usize,
    /// Cumulative number of partition index rebuilds over the table's lifetime (for statistics).
    total_resize_count: usize,
}

impl PartitionedHashIndex {
    fn new(partition_count: usize) -> Self {
        Self {
            slots: (0..partition_count).map(|_| PartitionSlot::new()).collect(),
            initial_capacity: (INITIAL_CAPACITY / partition_count.max(1))
                .max(MIN_PARTITION_CAPACITY),
            total_resize_count: 0,
        }
    }

    fn clear_partition(&mut self, partition: usize) {
        self.slots[partition].clear_index();
    }

    fn resize_count(&self) -> usize {
        self.total_resize_count
    }

    fn add_partition_bytes(&self, bytes: &mut [usize]) {
        for (b, slot) in bytes.iter_mut().zip(&self.slots) {
            *b += slot.index.allocated_bytes();
        }
    }

    fn probe_and_create(
        &mut self,
        payload: &mut PartitionedPayload,
        state: &mut ProbeState,
        groups: GroupRows,
        row_count: usize,
        source_states: Option<&[StateAddr; BATCH_SIZE]>,
    ) -> usize {
        if row_count == 0 {
            return 0;
        }
        let partition_count = self.slots.len();
        state.reset_partitions(partition_count);
        for row in 0..row_count {
            let p = payload.partition_index(state.group_hashes[row]);
            let (count, sel) = &mut state.partition_entries[p];
            sel[*count as usize] = row.into();
            *count += 1;
        }

        let mut new_groups = 0;
        for partition in 0..partition_count {
            let count = state.partition_entries[partition].0 as usize;
            if count == 0 {
                continue;
            }
            state.no_match_vector[..count]
                .copy_from_slice(&state.partition_entries[partition].1[..count]);

            self.ensure_partition_index(payload, partition, count);

            let mut adapter = PartitionAdapterImpl {
                payload,
                partition,
                groups,
                source_states,
            };
            new_groups +=
                self.slots[partition]
                    .index
                    .probe_and_create_preset(state, count, &mut adapter);
        }
        new_groups
    }

    fn ensure_partition_index(
        &mut self,
        payload: &PartitionedPayload,
        partition: usize,
        incoming: usize,
    ) {
        let needed_max_id = payload.max_row_id_for_partition(partition, incoming);
        let initial_cap = self.initial_capacity;
        let slot = &mut self.slots[partition];
        if slot.index.is_empty_index() {
            let cap = initial_cap.max(HashIndex::slots_for_groups(incoming));
            let new_rows = HashIndex::threshold_for_capacity(HashIndex::slots_for(cap));
            slot.index = HashIndex::with_capacity(
                cap,
                payload.max_row_id_for_partition(partition, new_rows),
            );
            return;
        }

        let need_grow = incoming + slot.index.count() > slot.index.resize_threshold();
        let need_widen = !slot.index.holds_id(needed_max_id);
        if !need_grow && !need_widen {
            return;
        }

        let new_capacity = if need_grow {
            let min_needed = HashIndex::slots_for_groups(incoming + slot.index.count());
            next_growth_capacity(slot.index.capacity(), slot.resize_count).max(min_needed)
        } else {
            slot.index.capacity()
        };
        self.rebuild_partition(payload, partition, new_capacity);
    }

    fn rebuild_partition(
        &mut self,
        payload: &PartitionedPayload,
        partition: usize,
        new_capacity: usize,
    ) {
        self.total_resize_count += 1;
        let slot = &mut self.slots[partition];
        slot.resize_count += 1;
        // Free the old partition index before allocating the new one.
        slot.index = HashIndex::dummy();

        let new_capacity = HashIndex::slots_for(new_capacity);
        let part_payload = &payload.payloads[partition];
        let new_rows =
            HashIndex::threshold_for_capacity(new_capacity).saturating_sub(part_payload.len());
        let max_id = payload.max_row_id_for_partition(partition, new_rows);
        let mut hash_index = HashIndex::with_capacity(new_capacity, max_id);
        insert_partition_into_index(&mut hash_index, &payload.row_ids, partition, part_payload);
        slot.index = hash_index;
    }
}

enum HashIndices {
    Single(SingleHashIndex),
    Partitioned(PartitionedHashIndex),
}

impl HashIndices {
    #[cfg(test)]
    fn single_ref(&self) -> &SingleHashIndex {
        match self {
            HashIndices::Single(single) => single,
            HashIndices::Partitioned(_) => unreachable!("expected single hash index"),
        }
    }

    fn single_mut(&mut self) -> &mut SingleHashIndex {
        match self {
            HashIndices::Single(single) => single,
            HashIndices::Partitioned(_) => unreachable!("expected single hash index"),
        }
    }

    fn partitioned_mut(&mut self) -> &mut PartitionedHashIndex {
        match self {
            HashIndices::Partitioned(partitioned) => partitioned,
            HashIndices::Single(_) => unreachable!("expected partitioned hash index"),
        }
    }

    fn resize_count(&self) -> usize {
        match self {
            HashIndices::Single(single) => single.resize_count,
            HashIndices::Partitioned(partitioned) => partitioned.resize_count(),
        }
    }

    fn add_partition_bytes(&self, payload: &PartitionedPayload, bytes: &mut [usize]) {
        match self {
            HashIndices::Single(single) => single.add_partition_bytes(payload, bytes),
            HashIndices::Partitioned(partitioned) => partitioned.add_partition_bytes(bytes),
        }
    }

    #[cfg(test)]
    fn total_capacity(&self) -> usize {
        match self {
            HashIndices::Single(single) => single.index.capacity(),
            HashIndices::Partitioned(partitioned) => {
                partitioned.slots.iter().map(|s| s.index.capacity()).sum()
            }
        }
    }
}

pub struct AggregateHashTable {
    // Hash index entries store the ids of rows in these payload pages. Any path that replaces
    // the payload must clear or rebuild the index before probing it again.
    pub payload: PartitionedPayload,
    config: HashTableConfig,
    hash_index: HashIndices,
    /// The partial index restarted in place since the payload was taken, so the payload holds
    /// more rows than the index bounds.
    partial_restarted: bool,
    /// Counts the payloads taken from the table, see [`BlockGroupKeys`].
    payload_id: u64,
}

impl AggregateHashTable {
    pub fn new(
        group_types: Vec<DataType>,
        aggrs: Vec<AggregateCallRef>,
        config: HashTableConfig,
        arena: Arc<Bump>,
    ) -> Self {
        let payload = Self::new_payload(&config, group_types, aggrs, arena);
        Self::with_payload(config, payload)
    }

    fn new_payload(
        config: &HashTableConfig,
        group_types: Vec<DataType>,
        aggrs: Vec<AggregateCallRef>,
        arena: Arc<Bump>,
    ) -> PartitionedPayload {
        if config.route_partitions > 1 {
            return PartitionedPayload::new_routed(
                group_types,
                aggrs,
                config.route_partitions,
                vec![arena],
            );
        }
        PartitionedPayload::new_with_start_bit(
            group_types,
            aggrs,
            1 << config.initial_radix_bits,
            config.partition_start_bit,
            vec![arena],
        )
    }

    pub fn new_with_partitioned_arenas(
        group_types: Vec<DataType>,
        aggrs: Vec<AggregateCallRef>,
        config: HashTableConfig,
    ) -> Self {
        assert!(
            !config.partial_agg,
            "partition-local aggregate arenas cannot be used by a repartitioning hash table"
        );
        let partition_count = 1 << config.initial_radix_bits;
        let arenas = (0..partition_count)
            .map(|_| Arc::new(Bump::new()))
            .collect();
        let payload = PartitionedPayload::new_with_start_bit(
            group_types,
            aggrs,
            partition_count,
            config.partition_start_bit,
            arenas,
        );
        Self {
            payload,
            config,
            hash_index: HashIndices::Partitioned(PartitionedHashIndex::new(
                partition_count as usize,
            )),
            partial_restarted: false,
            payload_id: 0,
        }
    }

    fn with_payload(config: HashTableConfig, payload: PartitionedPayload) -> Self {
        let hash_index = HashIndices::Single(SingleHashIndex::new(&payload));
        Self {
            payload,
            config,
            hash_index,
            partial_restarted: false,
            payload_id: 0,
        }
    }

    pub fn into_payloads(self) -> Vec<Payload> {
        self.payload
            .into_bucket_payloads()
            .map(|(_, payload)| payload)
            .collect()
    }

    pub fn add_groups(
        &mut self,
        state: &mut ProbeState,
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<usize> {
        let mut group_state = GroupKeyState::default();
        group_state.init_codes(group_columns, row_count, ROWS_PER_CODE);
        // Probing by codes hashes only one representative row per code combination, so
        // hashing the dictionaries up front is only worth it without codes.
        if group_state.code_addresses.is_empty() {
            group_state.dict_hashes = DictValueHashes::new(group_columns, row_count);
        }

        let mut new_count = 0;
        Self::for_each_batch(
            group_columns,
            params,
            agg_states,
            row_count,
            |group_columns, params, agg_states, rows| {
                new_count += self.add_groups_inner(
                    state,
                    group_columns,
                    params,
                    agg_states,
                    rows,
                    &mut group_state,
                )?;
                Ok(())
            },
        )?;
        Ok(new_count)
    }

    /// Aggregate raw input rows, reusing the probe state of `flush_state`.
    pub fn add_raw_groups(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        row_count: usize,
    ) -> Result<usize> {
        self.add_groups(
            &mut flush_state.probe_state,
            group_columns,
            params,
            (&[]).into(),
            row_count,
        )
    }

    /// Merge serialized aggregate states into their groups, reusing the probe state of
    /// `flush_state`.
    pub fn add_serialized_groups(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<usize> {
        self.add_groups(
            &mut flush_state.probe_state,
            group_columns,
            &[],
            agg_states,
            row_count,
        )
    }

    /// Adaptive partial aggregation entry point. When the index is full it grows at once to
    /// `capacity`, or restarts in place once it is that large; the group hashes are fed to
    /// `sampler` once it has started. `block_keys`, of the block the rows are a slice of, finds
    /// the groups by the codes of the rows, or hashes the dictionaries of the group columns once
    /// for all the slices, see [`BlockGroupKeys`].
    #[allow(clippy::too_many_arguments)]
    pub fn add_groups_partial(
        &mut self,
        state: &mut ProbeState,
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        row_count: usize,
        capacity: usize,
        mut sampler: Option<&mut DistinctSampler>,
        mut block_keys: Option<&mut BlockGroupKeys>,
    ) -> Result<PartialAddStats> {
        debug_assert!(self.config.partial_agg);
        if let Some(keys) = block_keys.as_deref_mut()
            && keys.payload_id != Some(self.payload_id)
        {
            // The groups of the codes are in a payload that was taken.
            keys.state.clear_addresses();
            keys.payload_id = Some(self.payload_id);
        }
        let mut stats = PartialAddStats::default();
        Self::for_each_batch(
            group_columns,
            params,
            (&[]).into(),
            row_count,
            |group_columns, params, _, rows| {
                stats.rows += rows;
                Self::probe_group_columns(
                    state,
                    group_columns,
                    rows,
                    block_keys.as_deref_mut().map(|keys| &mut keys.state),
                    |state, groups, n| {
                        self.probe_partial(
                            state,
                            groups,
                            n,
                            capacity,
                            sampler.as_deref_mut(),
                            &mut stats,
                        )
                    },
                );
                self.accumulate_states(state, params, (&[]).into(), rows)
            },
        )?;
        Ok(stats)
    }

    /// Calls `f` with each batch of at most `BATCH_SIZE` rows and its number of rows.
    fn for_each_batch(
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        agg_states: ProjectedBlock,
        row_count: usize,
        mut f: impl FnMut(ProjectedBlock, &[ProjectedBlock], ProjectedBlock, usize) -> Result<()>,
    ) -> Result<()> {
        if row_count <= BATCH_SIZE {
            f(group_columns, params, agg_states, row_count)
        } else {
            for start in (0..row_count).step_by(BATCH_SIZE) {
                let end = (start + BATCH_SIZE).min(row_count);
                let step_group_columns = group_columns
                    .iter()
                    .map(|entry| entry.slice(start..end))
                    .collect::<Vec<_>>();

                let step_params: Vec<Vec<BlockEntry>> = params
                    .iter()
                    .map(|c| c.iter().map(|x| x.slice(start..end)).collect())
                    .collect();
                let step_params = step_params.iter().map(|v| v.into()).collect::<Vec<_>>();
                let agg_states = agg_states
                    .iter()
                    .map(|c| c.slice(start..end))
                    .collect::<Vec<_>>();

                f(
                    (&step_group_columns).into(),
                    &step_params,
                    (&agg_states).into(),
                    end - start,
                )?;
            }
            Ok(())
        }
    }

    /// Probe representatives when possible; otherwise hash and probe all rows.
    fn probe_group_columns(
        state: &mut ProbeState,
        group_columns: ProjectedBlock,
        rows: usize,
        keys: Option<&mut GroupKeyState>,
        mut probe: impl FnMut(&mut ProbeState, GroupRows, usize) -> usize,
    ) -> usize {
        let hashes = if let Some(keys) = keys {
            if let Some(added) =
                Self::probe_and_create_by_codes(state, group_columns, rows, keys, &mut probe)
            {
                return added;
            }
            keys.dict_hashes.as_ref()
        } else {
            None
        };
        match hashes {
            Some(dict) => dict.group_hash_entries(group_columns, &mut state.group_hashes[..rows]),
            None => group_hash_entries(group_columns, &mut state.group_hashes[..rows]),
        }
        probe(state, GroupRows::Columns(group_columns), rows)
    }

    // Add new groups and combine the states
    fn add_groups_inner(
        &mut self,
        state: &mut ProbeState,
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        agg_states: ProjectedBlock,
        row_count: usize,
        group_state: &mut GroupKeyState,
    ) -> Result<usize> {
        #[cfg(debug_assertions)]
        {
            for (i, group_column) in group_columns.iter().enumerate() {
                if !self.payload.group_types[i].matches_physical_type(&group_column.data_type()) {
                    return Err(databend_common_exception::ErrorCode::UnknownException(
                        format!(
                            "group_column type not match in index {}, expect: {:?}, actual: {:?}",
                            i,
                            self.payload.group_types[i],
                            group_column.data_type()
                        ),
                    ));
                }
            }
        }

        let new_group_count = Self::probe_group_columns(
            state,
            group_columns,
            row_count,
            Some(group_state),
            |state, groups, n| self.probe_and_create(state, groups, n, None),
        );

        self.accumulate_states(state, params, agg_states, row_count)?;
        Ok(new_group_count)
    }

    /// Finds or creates the groups of `groups`, whose hashes the caller filled in
    /// `state.group_hashes`, in the partial table, and returns the number of new groups.
    fn probe_partial(
        &mut self,
        state: &mut ProbeState,
        groups: GroupRows,
        row_count: usize,
        capacity: usize,
        mut sampler: Option<&mut DistinctSampler>,
        stats: &mut PartialAddStats,
    ) -> usize {
        let single = self.hash_index.single_mut();
        if row_count + single.index.count() > single.index.resize_threshold() {
            if capacity > single.index.capacity() {
                // Grow at once. The index was not restarted since the payload was emitted, so
                // the payload holds one row per key and can rebuild it.
                single.resize(&mut self.payload, capacity);
            } else {
                // The first window holds exactly the distinct groups seen so far, one row each in
                // the payload, as the index was not restarted since the payload was taken.
                if let Some(sampler) = sampler.as_deref_mut()
                    && !sampler.is_started()
                {
                    sampler.start(single.index.count());
                    self.payload
                        .for_each_hash(|hash| sampler.observe_hash(hash));
                }
                // Restart the index in place and keep appending to the payload.
                single.restart(&self.payload);
                self.partial_restarted = true;
                stats.windows += 1;
            }
        }
        if let Some(sampler) = sampler.filter(|sampler| sampler.is_started()) {
            sampler.observe(&state.group_hashes[..row_count]);
        }

        let mut adapter = AdapterImpl {
            payload: &mut self.payload,
            groups,
            source_states: None,
        };
        let new_groups =
            self.hash_index
                .single_mut()
                .index
                .probe_and_create(state, row_count, &mut adapter);
        stats.new_groups += new_groups;
        new_groups
    }

    fn accumulate_states(
        &self,
        state: &mut ProbeState,
        params: &[ProjectedBlock],
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<()> {
        if !self.payload.aggrs.is_empty() {
            let state_places = &state.state_places.as_slice()[0..row_count];
            let states_layout = self.payload.row_layout.states_layout.as_ref().unwrap();
            if agg_states.is_empty() {
                for ((func, params), loc) in self
                    .payload
                    .aggrs
                    .iter()
                    .zip(params.iter())
                    .zip(states_layout.states_loc.iter())
                {
                    func.accumulate_keys(AggregateStateSet::new(state_places, loc), *params)?;
                }
            } else {
                for ((func, state), loc) in self
                    .payload
                    .aggrs
                    .iter()
                    .zip(agg_states.iter())
                    .zip(states_layout.states_loc.iter())
                {
                    func.merge_serialized(AggregateStateSet::new(state_places, loc), state)?;
                }
            }
        }
        Ok(())
    }

    /// Bytes of an index of `capacity` slots.
    pub fn index_bytes_for(capacity: usize) -> usize {
        HashIndex::allocated_bytes_for(capacity)
    }

    /// Index capacity that holds `groups` groups without growing.
    pub fn capacity_for_groups(groups: usize) -> usize {
        HashIndex::slots_for_groups(groups).max(HashIndex::slots_for(INITIAL_CAPACITY))
    }

    /// Bytes held by the groups of the partial table, excluding the index.
    pub fn partial_payload_bytes(&self) -> usize {
        self.payload.memory_size() + self.arena_allocated_bytes()
    }

    /// Whether the partial index restarted in place since the payload was last taken, so that
    /// the payload is no longer bounded by the index.
    pub fn partial_restarted(&self) -> bool {
        self.partial_restarted
    }

    /// Move the groups out and restart with an empty index of the initial capacity.
    pub fn take_partial_payload(&mut self) -> PartitionedPayload {
        let fresh = Self::new_payload(
            &self.config,
            self.payload.group_types.clone(),
            self.payload.aggrs.clone(),
            Arc::new(Bump::new()),
        );
        let payload = std::mem::replace(&mut self.payload, fresh);
        self.payload_id += 1;
        self.hash_index.single_mut().reset_initial(&self.payload);
        self.partial_restarted = false;
        payload
    }

    fn arena_allocated_bytes(&self) -> usize {
        self.payload
            .arenas
            .iter()
            .map(|arena| arena.allocated_bytes())
            .sum::<usize>()
    }

    /// Probes once per distinct combination of codes when every group key is an encoded column
    /// with few codes (see [`EncodedColumn::codes`]). The mixed-radix code indexes addresses
    /// shared by batches of one input block. Unseen codes are deduplicated within the batch,
    /// and their representatives still go through the regular value-aware hash and probe.
    ///
    /// For example, grouping by `(flag, status)` with codes `N=0, R=1` and `F=0, O=1`:
    ///
    /// ```text
    /// row:                0     1     2     3     4     5
    /// keys:             (N,F) (R,O) (N,F) (N,F) (R,O) (N,F)
    /// flag + status * 2:  0     3     0     0     3     0     1. code of each row
    /// representatives:   [0, 1]                               2. first row of each code
    /// probe rows 0 and 1:  (N,F) -> a0, (R,O) -> a1           3. regular hash and probe
    /// addresses:          a0    a1    a0    a0    a1    a0    4. by code
    /// ```
    ///
    /// `None` if the keys do not qualify (a key is not encoded, or there are not several rows
    /// per combination); nothing is changed then.
    fn probe_and_create_by_codes(
        state: &mut ProbeState,
        group_columns: ProjectedBlock,
        row_count: usize,
        group_state: &mut GroupKeyState,
        probe: impl FnOnce(&mut ProbeState, GroupRows, usize) -> usize,
    ) -> Option<usize> {
        if group_state.code_addresses.is_empty() {
            return None;
        }

        // Code of a row = mixed radix number of its independent keys' codes.
        let mut row_codes = vec![0u32; row_count];
        for &(column, stride) in &group_state.code_columns {
            let (codes, _) = group_key_by_codes(&group_columns[column])?.codes();
            for (row_code, code) in row_codes.iter_mut().zip(codes.iter()) {
                *row_code += (code as usize * stride) as u32;
            }
        }

        // Only codes without a cached address need a representative in this batch.
        let mut representatives = Vec::new();
        for (row, code) in row_codes.iter().enumerate() {
            if !group_state.code_addresses[*code as usize]
                .as_ptr()
                .is_null()
            {
                continue;
            }
            let rank = &mut group_state.rank_of_code[*code as usize];
            if *rank == u32::MAX {
                *rank = representatives.len() as u32;
                representatives.push(row as u32);
            }
        }

        let new_group_count = if representatives.is_empty() {
            0
        } else {
            // The representative rows stay encoded.
            let keys = group_columns
                .iter()
                .map(|entry| entry.take(representatives.as_slice()))
                .collect::<Result<Vec<_>>>()
                .inspect_err(|_| group_state.rank_of_code.fill(u32::MAX))
                .ok()?;

            let distinct = representatives.len();
            // Functions map dictionary values without changing codes, so distinct codes can
            // produce equal values. Probe representatives normally to find their actual groups
            // before reusing the addresses for rows with the same code.
            group_hash_entries((&keys).into(), &mut state.group_hashes[..distinct]);
            let count = probe(state, GroupRows::Columns((&keys).into()), distinct);
            for (rank, row) in representatives.iter().enumerate() {
                let code = row_codes[*row as usize] as usize;
                group_state.code_addresses[code] = state.addresses[rank];
                group_state.code_places[code] = state.state_places[rank];
                group_state.rank_of_code[code] = u32::MAX;
            }
            count
        };

        for (row, code) in row_codes.iter().enumerate() {
            state.addresses[row] = group_state.code_addresses[*code as usize];
            state.state_places[row] = group_state.code_places[*code as usize];
        }
        Some(new_group_count)
    }

    fn probe_and_create(
        &mut self,
        state: &mut ProbeState,
        groups: GroupRows,
        row_count: usize,
        source_states: Option<&[StateAddr; BATCH_SIZE]>,
    ) -> usize {
        match &mut self.hash_index {
            HashIndices::Single(single) => {
                single.probe_and_create(&mut self.payload, state, groups, row_count, source_states)
            }
            HashIndices::Partitioned(partitioned) => partitioned.probe_and_create(
                &mut self.payload,
                state,
                groups,
                row_count,
                source_states,
            ),
        }
    }

    pub fn combine_payloads(
        &mut self,
        payloads: &PartitionedPayload,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        for payload in payloads.payloads.iter() {
            self.combine_payload(payload, flush_state)?;
        }
        Ok(())
    }

    pub fn combine_payload(
        &mut self,
        payload: &Payload,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        flush_state.clear();

        // Probe with the rows, without building their group columns.
        while payload.scan_rows(flush_state) {
            let row_count = flush_state.row_count;

            let state = &mut *flush_state.probe_state;
            state.new_groups[..row_count].fill(false);
            let _ = self.probe_and_create(
                state,
                GroupRows::Rows(&flush_state.addresses),
                row_count,
                Some(&flush_state.state_places),
            );

            let Some(layout) = self.payload.row_layout.states_layout.as_ref() else {
                continue;
            };
            let places = &mut state.state_places[..row_count];
            let rhses = &mut flush_state.state_places[..row_count];
            let aggrs = self.payload.aggrs.iter().zip(layout.states_loc.iter());

            // The new groups initialized the states that need manual drop,
            for (aggr, loc) in aggrs.clone().filter(|(a, _)| a.state().need_manual_drop()) {
                aggr.merge_states_keys(AggregateStateSet::new(places, loc), rhses)?;
            }
            // and copied the others: only merge those of the found groups.
            let mut found = 0;
            for row in 0..row_count {
                if !state.new_groups[row] {
                    places[found] = places[row];
                    rhses[found] = rhses[row];
                    found += 1;
                }
            }
            for (aggr, loc) in aggrs.filter(|(a, _)| !a.state().need_manual_drop()) {
                let places = AggregateStateSet::new(&places[..found], loc);
                aggr.merge_states_keys(places, &rhses[..found])?;
            }
        }

        Ok(())
    }

    /// The bytes held by each partition: its payload rows, its arena if partition-local,
    /// and its hash index (or its proportional share of the single index).
    pub fn partition_bytes(&self) -> Vec<usize> {
        let mut bytes = self.payload.partition_bytes();
        self.hash_index
            .add_partition_bytes(&self.payload, &mut bytes);
        bytes
    }

    /// Moves the groups of `partitions` out of the table in O(1), dropping only the taken
    /// partitions' indices without touching or rebuilding the remaining partitions. Not for a
    /// partial table, see `take_partial_payload`.
    pub fn take_partitions(&mut self, partitions: &[usize]) -> Vec<(usize, Payload)> {
        debug_assert!(!self.config.partial_agg);
        let partitioned = self.hash_index.partitioned_mut();
        let taken = partitions
            .iter()
            .map(|&partition| {
                partitioned.clear_partition(partition);
                (partition, self.payload.take_partition(partition))
            })
            .collect();
        self.payload_id += 1;
        taken
    }

    pub fn hash_index_resize_count(&self) -> usize {
        self.hash_index.resize_count()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bumpalo::Bump;

    use super::*;
    use crate::DataBlock;
    use crate::FromData;
    use crate::types::AccessType;
    use crate::types::NumberDataType;
    use crate::types::UInt64Type;

    fn key_blocks(groups: u64, repeats: u64) -> Vec<DataBlock> {
        // Every key `repeats` times, spread over the blocks in a scrambled order: multiplying by a
        // prime that does not divide `rows` permutes 0..rows.
        let rows = groups * repeats;
        let keys = (0..rows)
            .map(|i| (i * 1_000_003 % rows) % groups)
            .collect::<Vec<_>>();
        keys.chunks(8192)
            .map(|chunk| DataBlock::new_from_columns(vec![UInt64Type::from_data(chunk.to_vec())]))
            .collect()
    }

    fn add_blocks(ht: &mut AggregateHashTable, blocks: &[DataBlock]) -> usize {
        let mut state = ProbeState::default();
        let mut new_groups = 0;
        for block in blocks {
            let groups = ProjectedBlock::project(&[0], block);
            new_groups += ht
                .add_groups(&mut state, groups, &[], (&[]).into(), block.num_rows())
                .unwrap();
        }
        new_groups
    }

    #[test]
    fn test_hash_index_widens_ids_with_the_rows() {
        let groups = 200_000;
        let blocks = key_blocks(groups, 3);
        // The ids of the table fit 4 bytes, unless the table counts pages that take them past.
        for (id_bits, id_bytes) in [(0, 4), (32, 8)] {
            let mut ht = AggregateHashTable::new(
                vec![DataType::Number(NumberDataType::UInt64)],
                vec![],
                HashTableConfig::default().with_initial_radix_bits(2),
                Arc::new(Bump::new()),
            );
            if id_bits != 0 {
                let pages = ht.payload.row_ids.pages_for_id_bits(id_bits);
                ht.payload.row_ids.set_extra_pages(pages);
            }

            assert_eq!(add_blocks(&mut ht, &blocks), groups as usize);
            assert_eq!(ht.payload.len(), groups as usize);
            assert_eq!(ht.hash_index.single_ref().index.id_bytes(), id_bytes);
            // Every key finds its group again, so no two groups share an id.
            assert_eq!(add_blocks(&mut ht, &blocks), 0);
            assert_eq!(ht.payload.len(), groups as usize);
        }
    }

    #[test]
    fn test_take_partitions_keeps_the_other_groups() {
        let groups = 200_000;
        let blocks = key_blocks(groups, 2);
        let mut ht = AggregateHashTable::new_with_partitioned_arenas(
            vec![DataType::Number(NumberDataType::UInt64)],
            vec![],
            HashTableConfig::default().with_initial_radix_bits(2),
        );
        assert!(matches!(ht.hash_index, HashIndices::Partitioned(_)));
        assert_eq!(add_blocks(&mut ht, &blocks), groups as usize);
        let payload_bytes = ht.payload.partition_bytes();
        assert!(payload_bytes.iter().all(|bytes| *bytes > 0));
        let lens = ht
            .payload
            .payloads
            .iter()
            .map(|p| p.len())
            .collect::<Vec<_>>();

        // Even the very first spill drops only the taken partitions' indices in O(1) with zero
        // rebuild of surviving partitions.
        let index_capacity = ht.hash_index.total_capacity();
        let resizes_before = ht.hash_index_resize_count();
        let taken = ht.take_partitions(&[1, 3]);
        assert_eq!(
            taken
                .iter()
                .map(|(p, payload)| (*p, payload.len()))
                .collect::<Vec<_>>(),
            vec![(1, lens[1]), (3, lens[3])]
        );
        assert_eq!(ht.payload.len(), groups as usize - lens[1] - lens[3]);
        assert!(ht.hash_index.total_capacity() < index_capacity);
        assert_eq!(ht.hash_index_resize_count(), resizes_before);
        assert_eq!(ht.payload.partition_bytes()[0], payload_bytes[0]);
        assert_eq!(ht.partition_bytes()[1], 0);
        assert_eq!(ht.partition_bytes()[3], 0);
        drop(taken);

        // Re-inserting all keys recreates only the taken partitions while surviving partitions
        // hit their existing groups without duplication.
        assert_eq!(add_blocks(&mut ht, &blocks), lens[1] + lens[3]);
        assert_eq!(ht.payload.len(), groups as usize);
        assert_eq!(add_blocks(&mut ht, &blocks), 0);
    }

    #[test]
    fn test_row_ids_name_their_rows() {
        let groups = 200_000;
        let mut ht = AggregateHashTable::new(
            vec![DataType::Number(NumberDataType::UInt64)],
            vec![],
            HashTableConfig::default().with_initial_radix_bits(2),
            Arc::new(Bump::new()),
        );
        assert_eq!(add_blocks(&mut ht, &key_blocks(groups, 1)), groups as usize);
        assert!(ht.payload.payloads.iter().all(|p| p.pages.len() > 1));

        // Each id names its own row, numbered as the rows were appended or as the index was
        // rebuilt.
        for renumber in [false, true] {
            if renumber {
                ht.payload.renumber_pages();
            }
            let payload = &ht.payload;
            let mut rows = std::collections::HashSet::new();
            for (partition, p) in payload.payloads.iter().enumerate() {
                for (page_index, page) in p.pages.iter().enumerate() {
                    let first_row_id = payload.row_ids.first_row_id(partition, page_index);
                    for row in 0..page.rows {
                        let id = first_row_id | row as u64;
                        assert_eq!(
                            payload.row_ids.decoder().row_and_states(id).0,
                            p.data_ptr(page, row)
                        );
                        assert!(rows.insert(id));
                    }
                }
            }
            assert_eq!(rows.len(), groups as usize);
        }
    }

    #[test]
    fn test_partial_restart_widens_ids_with_the_rows() {
        // Distinct keys over several windows of the initial index, whose payload keeps growing.
        let keys = 200_000;
        let blocks = key_blocks(keys, 1);
        for widen in [false, true] {
            let mut ht = AggregateHashTable::new(
                vec![DataType::Number(NumberDataType::UInt64)],
                vec![],
                HashTableConfig::partial_aggregate(),
                Arc::new(Bump::new()),
            );
            let capacity = ht.hash_index.single_ref().index.capacity();
            let mut state = ProbeState::default();
            let mut new_groups = 0;
            for (i, block) in blocks.iter().enumerate() {
                // After the first window, the ids of the next windows outgrow 4 bytes.
                if widen && i == 1 {
                    assert_eq!(ht.hash_index.single_ref().index.id_bytes(), 4);
                    let pages = ht.payload.row_ids.pages_for_id_bits(32);
                    ht.payload.row_ids.set_extra_pages(pages);
                }
                let groups = ProjectedBlock::project(&[0], block);
                let stats = ht
                    .add_groups_partial(
                        &mut state,
                        groups,
                        &[],
                        block.num_rows(),
                        capacity,
                        None,
                        None,
                    )
                    .unwrap();
                new_groups += stats.new_groups;
            }
            assert!(ht.partial_restarted());
            assert_eq!(ht.hash_index.single_ref().index.capacity(), capacity);
            assert_eq!(
                ht.hash_index.single_ref().index.id_bytes(),
                if widen { 8 } else { 4 }
            );
            // Each key comes once, so it is a new group in its window.
            assert_eq!(new_groups, keys as usize);
            assert_eq!(ht.payload.len(), keys as usize);
        }
    }

    #[test]
    fn test_aggregate_flush_partitioned_splits_by_radix_bit() {
        let keys = 10_000u64;
        let mut ht = AggregateHashTable::new_with_partitioned_arenas(
            vec![DataType::Number(NumberDataType::UInt64)],
            vec![],
            HashTableConfig::default()
                .with_initial_radix_bits(2)
                .with_partition_start_bit(0),
        );
        let mut flush_state = PayloadFlushState::default();
        for block in key_blocks(keys, 1) {
            ht.add_raw_groups(
                &mut flush_state,
                ProjectedBlock::project(&[0], &block),
                &[],
                block.num_rows(),
            )
            .unwrap();
        }

        let mut sub_key_sets = (0..8)
            .map(|_| std::collections::HashSet::<u64>::new())
            .collect::<Vec<_>>();
        for (bucket, payload) in ht.payload.into_bucket_payloads() {
            payload
                .for_each_partitioned_block(2, 1, |sub_idx, block| {
                    assert!(sub_idx < 2);
                    let disk_bucket = bucket * 2 + sub_idx;
                    let val = block.columns()[0].value();
                    let col = UInt64Type::try_downcast_column(val.as_column().unwrap()).unwrap();
                    for v in col.iter() {
                        assert!(sub_key_sets[disk_bucket].insert(*v));
                    }
                    Ok(())
                })
                .unwrap();
        }

        // All 8 sub-buckets are non-empty, pairwise disjoint, and cover every key exactly once.
        let mut all = std::collections::HashSet::new();
        for set in &sub_key_sets {
            assert!(!set.is_empty());
            for &k in set {
                assert!(all.insert(k));
            }
        }
        assert_eq!(all.len(), keys as usize);
    }
}
