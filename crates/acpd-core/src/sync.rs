//! Application-layer Sync Protocol primitives for `acpd-core`:
//! - Bounded per-session [`DeltaRingBuffer`] supporting `fromSeq` catch-up replay and snapshot fallback
//! - Bounded [`IdempotencyWindow`] preventing duplicate prompt execution on weak-network retries

use std::collections::{HashSet, VecDeque};

use crate::hub::SessionDelta;

const DEFAULT_DELTA_RING_CAPACITY: usize = 256;
const DEFAULT_IDEMPOTENCY_CAPACITY: usize = 512;

/// Decision produced when a subscriber requests catch-up starting after `from_seq`.
#[derive(Debug, PartialEq)]
pub enum ReplayDecision {
    /// Subscriber already has the latest sequence number.
    UpToDate,
    /// Contiguous missed deltas (`from_seq + 1 ..= latest_seq`) available in the ring buffer.
    Deltas(Vec<SessionDelta>),
    /// Requested `from_seq` is outside retained history (or invalid); send a full `session.snapshot`.
    NeedSnapshot,
}

/// Bounded in-memory ring buffer retaining recent [`SessionDelta`] batches for a single session.
#[derive(Debug)]
pub struct DeltaRingBuffer {
    capacity: usize,
    entries: VecDeque<SessionDelta>,
    latest_seq: u64,
}

impl Default for DeltaRingBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_DELTA_RING_CAPACITY)
    }
}

impl DeltaRingBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: VecDeque::new(),
            latest_seq: 0,
        }
    }

    pub fn latest_seq(&self) -> u64 {
        self.latest_seq
    }

    /// Appends a newly emitted [`SessionDelta`], evicting the oldest entry when full.
    pub fn push(&mut self, delta: SessionDelta) {
        if delta.seq > self.latest_seq {
            self.latest_seq = delta.seq;
        }
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(delta);
    }

    /// Computes how to synchronize a client whose last applied sequence number is `from_seq`.
    pub fn replay_since(&self, from_seq: u64) -> ReplayDecision {
        if from_seq > self.latest_seq {
            return ReplayDecision::NeedSnapshot;
        }
        if from_seq == self.latest_seq {
            return ReplayDecision::UpToDate;
        }
        let Some(first) = self.entries.front() else {
            return ReplayDecision::NeedSnapshot;
        };
        // Need contiguous sequence starting at `from_seq + 1`.
        if from_seq + 1 < first.seq {
            return ReplayDecision::NeedSnapshot;
        }
        let missed: Vec<SessionDelta> = self
            .entries
            .iter()
            .filter(|d| d.seq > from_seq)
            .cloned()
            .collect();
        if missed.first().is_some_and(|d| d.seq == from_seq + 1) {
            ReplayDecision::Deltas(missed)
        } else {
            ReplayDecision::NeedSnapshot
        }
    }
}

/// Bounded FIFO deduplication window for `clientMessageId` / `Envelope.id` idempotency.
#[derive(Debug)]
pub struct IdempotencyWindow {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl Default for IdempotencyWindow {
    fn default() -> Self {
        Self::new(DEFAULT_IDEMPOTENCY_CAPACITY)
    }
}

impl IdempotencyWindow {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    /// Records `key` if unseen. Returns `true` for a fresh key and `false` for a duplicate.
    pub fn check_and_record(&mut self, key: &str) -> bool {
        let trimmed = key.trim();
        if trimmed.is_empty() {
            return true;
        }
        if self.seen.contains(trimmed) {
            return false;
        }
        if self.order.len() >= self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
        let owned = trimmed.to_string();
        self.seen.insert(owned.clone());
        self.order.push_back(owned);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(seq: u64) -> SessionDelta {
        SessionDelta {
            session_id: "s1".to_string(),
            seq,
            coalesce_window_ms: 16,
            ops: Vec::new(),
        }
    }

    #[test]
    fn ring_buffer_replays_contiguous_tail_and_falls_back_on_eviction() {
        let mut ring = DeltaRingBuffer::new(3);
        ring.push(delta(1));
        ring.push(delta(2));
        ring.push(delta(3));

        assert_eq!(ring.replay_since(3), ReplayDecision::UpToDate);
        match ring.replay_since(1) {
            ReplayDecision::Deltas(list) => {
                let seqs: Vec<u64> = list.iter().map(|d| d.seq).collect();
                assert_eq!(seqs, vec![2, 3]);
            }
            other => panic!("expected Deltas, got {other:?}"),
        }

        // Evict seq 1 -> now holds [2, 3, 4]. Asking fromSeq=0 cannot be satisfied contiguously.
        ring.push(delta(4));
        assert_eq!(ring.replay_since(0), ReplayDecision::NeedSnapshot);
        match ring.replay_since(1) {
            ReplayDecision::Deltas(list) => {
                let seqs: Vec<u64> = list.iter().map(|d| d.seq).collect();
                assert_eq!(seqs, vec![2, 3, 4]);
            }
            other => panic!("expected Deltas, got {other:?}"),
        }
        // Future/invalid fromSeq forces snapshot resync.
        assert_eq!(ring.replay_since(99), ReplayDecision::NeedSnapshot);
    }

    #[test]
    fn idempotency_window_deduplicates_and_evicts_oldest() {
        let mut win = IdempotencyWindow::new(2);
        assert!(win.check_and_record("msg-a"));
        assert!(!win.check_and_record("msg-a"));
        assert!(win.check_and_record("msg-b"));
        assert!(win.check_and_record("msg-c"));
        // msg-a evicted after window size 2
        assert!(win.check_and_record("msg-a"));
    }
}
