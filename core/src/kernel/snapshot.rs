//! スナップショット取得・復元・正準化・StrategyArena 入出力（Issue #67 分割）。

use crate::canonical::{
    CanonicalInputs, CanonicalMode, CanonicalScratch, write_canonical_sections,
};
use crate::event::EventHeader;
use crate::hash::sha256;
use crate::ports::{EnvironmentPort, EventFeedPort, SnapshotPort, Strategy, TraceSink};
use crate::prng::Prng;
use crate::snapshot::{
    SNAPSHOT_HEADER_SIZE, feed_token_at, parse_and_validate, read_event_header,
    write_snapshot_header,
};
use crate::status::*;
use crate::util::copy_bytes;

use super::{Failure, HandleState, Inner};

/// スナップショットセクション内の固定長レコードを1件復号する。
fn decode_snapshot_record(
    section: &[u8],
    offset: usize,
    record_size: usize,
) -> Option<(EventHeader, &[u8])> {
    let end = offset.checked_add(record_size)?;
    let rec = section.get(offset..end)?;
    let header = read_event_header(rec).ok()?;
    let payload = rec.get(EventHeader::SIZE..record_size)?;
    Some((header, payload))
}

/// スナップショットリスト先頭の8バイト長（u64 LE）を読み出す。
fn decode_section_count(section: &[u8]) -> Option<usize> {
    let bytes: [u8; 8] = section.get(0..8)?.try_into().ok()?;
    usize::try_from(u64::from_le_bytes(bytes)).ok()
}

impl<F, E, S, T> Inner<F, E, S, T>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
    T: TraceSink,
{
    pub(super) fn build_canonical(
        &mut self,
        mode: CanonicalMode,
        offset: usize,
    ) -> Result<usize, Failure> {
        let Inner {
            config,
            now_ns,
            processed_event_count,
            next_action_sequence_id,
            rng,
            feeds,
            exec,
            merge,
            queue,
            history,
            arena,
            canonical_buf,
            action_sort_scratch,
            feed_token_scratch,
            exec_state_scratch,
            ..
        } = self;
        let Some(buf) = canonical_buf.get_mut(offset..) else {
            return Err((ERR_PANIC, 0));
        };
        let inputs = CanonicalInputs {
            config,
            now_ns: *now_ns,
            processed_event_count: *processed_event_count,
            next_action_sequence_id: *next_action_sequence_id,
            rng,
            arena,
            merge,
            queue,
            history,
            feeds,
            exec,
        };
        let mut scratch = CanonicalScratch {
            buf,
            action_sort: action_sort_scratch,
            feed_token: feed_token_scratch,
            exec_state: exec_state_scratch,
        };
        write_canonical_sections(&inputs, mode, &mut scratch)
    }

    pub(super) fn capture(&mut self, port: &mut impl SnapshotPort) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Running => return ERR_REENTRANT,
            HandleState::Ready | HandleState::Finished => {}
        }
        let body_len =
            match self.build_canonical(CanonicalMode::SnapshotCapture, SNAPSHOT_HEADER_SIZE) {
                Ok(len) => len,
                Err((code, _)) => return code,
            };
        let body_end = SNAPSHOT_HEADER_SIZE + body_len;
        let Some(body) = self.canonical_buf.get(SNAPSHOT_HEADER_SIZE..body_end) else {
            return ERR_PANIC;
        };
        let body_sha = sha256(body);
        if !write_snapshot_header(&mut self.canonical_buf, body_len, &body_sha) {
            return ERR_PANIC;
        }
        let Some(blob) = self.canonical_buf.get(..body_end) else {
            return ERR_PANIC;
        };
        match port.store(blob, self.now_ns, self.processed_event_count) {
            Ok(()) => OK,
            Err(_) => ERR_SNAPSHOT_IO,
        }
    }

    pub(super) fn restore(&mut self, blob: &[u8]) -> i32 {
        if self.state == HandleState::Running {
            return ERR_REENTRANT;
        }
        let Ok(stream_count) = u32::try_from(self.feeds.len()) else {
            return ERR_PANIC;
        };
        // 検証フェーズ（状態を変更しない）。
        let parsed = match parse_and_validate(blob, &self.config, stream_count) {
            Ok(p) => p,
            Err(code) => return code,
        };
        if self.arena.len() != parsed.state_arena.len() {
            return ERR_SNAPSHOT_MISMATCH;
        }
        for (feed_idx, feed) in self.feeds.iter().enumerate() {
            let Ok(token) = feed_token_at(parsed.feed_states, feed_idx) else {
                return ERR_SNAPSHOT_INVALID;
            };
            if feed.validate_position(token).is_err() {
                return ERR_SNAPSHOT_MISMATCH;
            }
        }
        if self.exec.validate_state(parsed.exec_state).is_err() {
            return ERR_SNAPSHOT_MISMATCH;
        }

        // 適用フェーズ（以後の失敗はロールバック不能のため Poisoned に遷移する）。
        for (feed_idx, feed) in self.feeds.iter_mut().enumerate() {
            let Ok(token) = feed_token_at(parsed.feed_states, feed_idx) else {
                self.state = HandleState::Poisoned;
                return ERR_PORT_FAILURE;
            };
            if feed.seek(token).is_err() {
                self.state = HandleState::Poisoned;
                return ERR_PORT_FAILURE;
            }
        }
        if self.exec.restore_state(parsed.exec_state).is_err() {
            self.state = HandleState::Poisoned;
            return ERR_PORT_FAILURE;
        }

        self.now_ns = parsed.now_ns;
        self.processed_event_count = parsed.processed_event_count;
        self.next_action_sequence_id = parsed.next_action_sequence_id;
        self.last_event_flags = 0;
        self.rng = Prng::from_state(parsed.prng_state);
        self.arena.copy_from_slice(parsed.state_arena);

        let payload_len = usize::try_from(self.config.payload_record_size).unwrap_or(0);
        let record_size = EventHeader::SIZE + payload_len;

        if !self.apply_restore_sections(
            parsed.merge_heads,
            parsed.action_queue,
            parsed.history_ring,
            record_size,
        ) {
            self.state = HandleState::Poisoned;
            return ERR_PANIC;
        }

        self.state = HandleState::Ready;
        OK
    }

    /// 検証済みセクションから `MERGE_HEADS`・`ACTION_QUEUE`・`HISTORY_RING` を適用する。
    fn apply_restore_sections(
        &mut self,
        merge_heads: &[u8],
        action_queue: &[u8],
        history_ring: &[u8],
        record_size: usize,
    ) -> bool {
        self.merge.clear();
        let mut pos = 0usize;
        for feed_idx in 0..self.feeds.len() {
            let present = merge_heads.get(pos).copied().unwrap_or(0);
            pos += 8;
            if present == 1 {
                let Some((header, payload)) = decode_snapshot_record(merge_heads, pos, record_size)
                else {
                    return false;
                };
                let Some((dst_header, dst_payload)) = self.merge.slot_mut(feed_idx) else {
                    return false;
                };
                *dst_header = header;
                copy_bytes(dst_payload, payload);
                self.merge.set_initial_present(feed_idx, true);
                pos += record_size;
            } else {
                self.merge.set_initial_present(feed_idx, false);
            }
        }

        self.queue.clear();
        let Some(action_count) = decode_section_count(action_queue) else {
            return false;
        };
        for i in 0..action_count {
            let Some((header, payload)) =
                decode_snapshot_record(action_queue, 8 + i * record_size, record_size)
            else {
                return false;
            };
            if !self.queue.push_with(header, |dst| copy_bytes(dst, payload)) {
                return false;
            }
        }

        self.history.clear();
        let Some(history_count) = decode_section_count(history_ring) else {
            return false;
        };
        for i in 0..history_count {
            let Some((header, payload)) =
                decode_snapshot_record(history_ring, 8 + i * record_size, record_size)
            else {
                return false;
            };
            self.history.push(header, payload);
        }
        true
    }

    /// `StrategyArena` の内側の範囲を、`arena` 全体の添字の範囲にする。範囲外なら `None`。
    fn arena_range(&self, offset: u64, len: usize) -> Option<core::ops::Range<usize>> {
        if !offset.is_multiple_of(8) {
            return None;
        }
        let end = offset.checked_add(u64::try_from(len).ok()?)?;
        if end > self.config.strategy_arena_size {
            return None;
        }
        let base = self.config.strategy_arena_offset;
        let start = usize::try_from(base.checked_add(offset)?).ok()?;
        let end = usize::try_from(base.checked_add(end)?).ok()?;
        Some(start..end)
    }

    pub(super) fn init_strategy_arena(&mut self, offset: u64, bytes: &[u8]) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Ready if self.processed_event_count == 0 => {}
            _ => return ERR_INVALID_ARGUMENT,
        }
        let Some(range) = self.arena_range(offset, bytes.len()) else {
            return ERR_INVALID_ARGUMENT;
        };
        match self.arena.get_mut(range) {
            Some(target) => {
                target.copy_from_slice(bytes);
                OK
            }
            None => ERR_INVALID_ARGUMENT,
        }
    }

    pub(super) fn read_strategy_arena(&self, offset: u64, out: &mut [u8]) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Ready | HandleState::Finished => {}
            HandleState::Running => return ERR_REENTRANT,
        }
        let Some(range) = self.arena_range(offset, out.len()) else {
            return ERR_INVALID_ARGUMENT;
        };
        match self.arena.get(range) {
            Some(source) => {
                out.copy_from_slice(source);
                OK
            }
            None => ERR_INVALID_ARGUMENT,
        }
    }
}
