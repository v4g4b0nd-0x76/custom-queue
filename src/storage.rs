use bytes::Bytes;

use crate::{
    conf::{EngineType, StorageConf},
    conn::{FetchMode, Operation, OperationCommand},
};

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

pub struct Storage {
    conf: StorageConf,
    pub engine: Box<dyn StoragePipeline>,
    global_write_seq: AtomicUsize,
    global_read_seq: AtomicUsize,
}

impl Storage {
    pub async fn new(conf: StorageConf) -> Self {
        let engine: Box<dyn StoragePipeline> = match conf.engine_type {
            EngineType::TieredPool => {
                Box::new(TieredPool::new(conf.pre_alloc_buffs, conf.hierarchy_level))
            }
            EngineType::Arena => {
                Box::new(Arena::new(conf.pre_alloc_buffs, conf.pre_alloc_buff_size))
            }
        };

        Self {
            conf,
            engine,
            global_write_seq: AtomicUsize::new(0),
            global_read_seq: AtomicUsize::new(0),
        }
    }

    pub fn exec_op(&self, op: Operation) -> anyhow::Result<()> {
        match op.command {
            OperationCommand::Enqueue => {
                let shared_handle = Arc::clone(&op.payload);
                let payload_bytes = unsafe { Bytes::from_owner(shared_handle) };

                if let Err(e) = self.try_push(payload_bytes) {
                    eprintln!("Enqueue execution failed: {}", e);
                }
            }
            OperationCommand::Dequeue => {
                if let Some(payloads) = self.try_pop(op.fetch_mode) {
                    for payload in payloads {
                        println!("Drained payload with size: {} bytes", payload.len());
                    }
                }
            }
        }
        Ok(())
    }

    fn try_push(&self, payload: Bytes) -> Result<usize, &'static str> {
        let w_seq = self.global_write_seq.load(Ordering::Relaxed);
        let r_seq = self.global_read_seq.load(Ordering::Relaxed);

        if w_seq - r_seq >= self.engine.total_capacity() {
            return Err("Storage engine is fully congested!");
        }
        self.engine.enqueue(payload, w_seq)?;

        self.global_write_seq.fetch_add(1, Ordering::Release);
        Ok(w_seq)
    }

    fn try_pop(&self, mode: FetchMode) -> Option<Vec<Bytes>> {
        let r_seq = self.global_read_seq.load(Ordering::Relaxed);
        let w_seq = self.global_write_seq.load(Ordering::Relaxed);

        if r_seq == w_seq {
            return None;
        }

        let available = w_seq - r_seq;

        let requested_count = match mode {
            FetchMode::All => available,
            FetchMode::Sized(count) => std::cmp::min(count, available),
        };

        if requested_count == 0 {
            return None;
        }

        if let Some(payloads) = self.engine.drain(r_seq, requested_count) {
            let actual_pulled = payloads.len();
            if actual_pulled > 0 {
                self.global_read_seq
                    .fetch_add(actual_pulled, Ordering::Release);
                return Some(payloads);
            }
        }

        None
    }
}

trait StoragePipeline: Send + Sync {
    fn enqueue(&self, payload: Bytes, current_sequence: usize) -> Result<(), &'static str>;
    fn dequeue(&self, current_sequence: usize) -> Option<Bytes>;

    fn drain(&self, start_sequence: usize, count: usize) -> Option<Vec<Bytes>>;
    fn total_capacity(&self) -> usize;
}

struct FixedSlot {
    sequence_id: usize,
    payload: Bytes,
}

struct PoolTier {
    tier_id: usize,
    slots: Vec<Mutex<FixedSlot>>,
    capacity: usize,
}

struct TieredPool {
    tiers: Vec<PoolTier>,
    total_capacity: usize,
}

impl TieredPool {
    fn new(base_capacity: usize, total_levels: usize) -> Self {
        let mut tiers = Vec::with_capacity(total_levels);
        let mut total_capacity = 0;
        let mut current_tier_capacity = base_capacity;
        for level in 1..=total_levels {
            if current_tier_capacity == 0 {
                current_tier_capacity = 1;
            };
            let mut slots = Vec::with_capacity(current_tier_capacity);
            for _ in 0..current_tier_capacity {
                slots.push(Mutex::new(FixedSlot {
                    sequence_id: usize::MAX,
                    payload: Bytes::new(),
                }));
            }
            tiers.push(PoolTier {
                tier_id: level,
                slots,
                capacity: current_tier_capacity,
            });
            total_capacity += current_tier_capacity;

            current_tier_capacity = if level == 1 {
                (base_capacity * 2) / 3
            } else {
                base_capacity / 3
            };
        }
        Self {
            tiers,
            total_capacity,
        }
    }

    fn route_sequence(&self, seq: usize) -> (&PoolTier, usize) {
        let mut virtual_idx = seq % self.total_capacity;
        for tier in &self.tiers {
            if virtual_idx < tier.capacity {
                return (tier, virtual_idx);
            }
            virtual_idx -= tier.capacity;
        }
        unreachable!("Virtual index out of pool boundaries.");
    }
}

impl StoragePipeline for TieredPool {
    fn enqueue(&self, payload: Bytes, current_sequence: usize) -> Result<(), &'static str> {
        let (target_tier, slot_idx) = self.route_sequence(current_sequence);
        let mut slot = target_tier.slots[slot_idx].lock().unwrap();

        slot.sequence_id = current_sequence;
        slot.payload = payload;

        Ok(())
    }

    fn dequeue(&self, current_sequence: usize) -> Option<Bytes> {
        let (target_tier, slot_idx) = self.route_sequence(current_sequence);
        let mut slot = target_tier.slots[slot_idx].lock().unwrap();

        if slot.sequence_id != current_sequence || slot.payload.is_empty() {
            return None;
        }

        let payload = slot.payload.clone();
        slot.payload = Bytes::new();
        slot.sequence_id = usize::MAX;

        Some(payload)
    }

    fn drain(&self, start_sequence: usize, count: usize) -> Option<Vec<Bytes>> {
        let mut results = Vec::with_capacity(count);

        for i in 0..count {
            let target_seq = start_sequence + i;
            if let Some(payload) = self.dequeue(target_seq) {
                results.push(payload);
            } else {
                break;
            }
        }

        if results.is_empty() {
            None
        } else {
            Some(results)
        }
    }

    fn total_capacity(&self) -> usize {
        self.total_capacity
    }
}

struct ArenaSlot {
    pub sequence_id: usize,
    pub arena_offset: usize,
    pub payload_len: usize,
}

struct Arena {
    arena: Mutex<Vec<u8>>,
    arena_capacity: usize,
    slots: Vec<Mutex<ArenaSlot>>,
    slots_capacity: usize,
    arena_write_ptr: AtomicUsize,
}

impl Arena {
    pub fn new(total_slots: usize, bytes_per_slot: usize) -> Self {
        let total_arena_bytes = total_slots * bytes_per_slot;
        let mut slots = Vec::with_capacity(total_slots);
        for _ in 0..total_slots {
            slots.push(Mutex::new(ArenaSlot {
                sequence_id: usize::MAX,
                arena_offset: 0,
                payload_len: 0,
            }));
        }

        Self {
            arena: Mutex::new(vec![0u8; total_arena_bytes]),
            arena_capacity: total_arena_bytes,
            slots,
            slots_capacity: total_slots,
            arena_write_ptr: AtomicUsize::new(0),
        }
    }
}
impl StoragePipeline for Arena {
    fn enqueue(&self, payload: Bytes, current_sequence: usize) -> Result<(), &'static str> {
        let packet_len = payload.len();
        if packet_len > self.arena_capacity {
            return Err("Packet size is larger than the entire allocated arena memory slab!");
        }

        let mut offset = self.arena_write_ptr.load(Ordering::Relaxed);

        if offset + packet_len > self.arena_capacity {
            offset = 0;
        }

        let mut arena_guard = self.arena.lock().unwrap();
        arena_guard[offset..(offset + packet_len)].copy_from_slice(&payload);
        drop(arena_guard);

        let target_slot = current_sequence % self.slots_capacity;
        let mut slot = self.slots[target_slot].lock().unwrap();
        slot.sequence_id = current_sequence;
        slot.arena_offset = offset;
        slot.payload_len = packet_len;
        drop(slot);

        self.arena_write_ptr
            .store(offset + packet_len, Ordering::Release);
        Ok(())
    }

    fn dequeue(&self, current_sequence: usize) -> Option<Bytes> {
        let target_slot = current_sequence % self.slots_capacity;
        let mut slot = self.slots[target_slot].lock().unwrap();

        if slot.sequence_id != current_sequence || slot.payload_len == 0 {
            return None;
        }

        let arena_guard = self.arena.lock().unwrap();
        let slice = &arena_guard[slot.arena_offset..(slot.arena_offset + slot.payload_len)];
        let extracted_bytes = Bytes::copy_from_slice(slice);
        drop(arena_guard);

        slot.sequence_id = usize::MAX;
        slot.payload_len = 0;

        Some(extracted_bytes)
    }

    fn drain(&self, start_sequence: usize, count: usize) -> Option<Vec<Bytes>> {
        let mut results = Vec::with_capacity(count);

        for i in 0..count {
            let target_seq = start_sequence + i;
            if let Some(payload) = self.dequeue(target_seq) {
                results.push(payload);
            } else {
                break;
            }
        }

        if results.is_empty() {
            None
        } else {
            Some(results)
        }
    }

    fn total_capacity(&self) -> usize {
        self.slots_capacity
    }
}
