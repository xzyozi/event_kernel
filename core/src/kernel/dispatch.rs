//! イベント配送・補充・バッチフラッシュ・トレース記録（Issue #67 分割）。

use crate::canonical::CanonicalMode;
use crate::event::{
    ACTION_STREAM_ID, EventHeader, EventRecord, event_type, should_notify_strategy,
};
use crate::hash::xxh3_64;
use crate::history::HistoryView;
use crate::ports::{EnvironmentPort, EventFeedPort, Strategy, TraceSink};
use crate::status::*;
use crate::trace::{TRACE_FLAG_HASH_PRESENT, TraceRecord};
use crate::util::copy_bytes;

use super::{Context, Failure, Inner, intake, port_failure};

impl<F, E, S, T> Inner<F, E, S, T>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
    T: TraceSink,
{
    #[inline(always)]
    pub(super) fn peek_next_source(&self) -> Result<Option<(Option<usize>, EventHeader)>, Failure> {
        let chosen_feed = match (self.merge.peek(), self.queue.peek_header()) {
            (None, None) => return Ok(None),
            (Some((feed_idx, _)), None) => Some(feed_idx),
            (None, Some(_)) => None,
            (Some((feed_idx, feed_head)), Some(queued)) => {
                if feed_head.order_key() <= queued.order_key() {
                    Some(feed_idx)
                } else {
                    None
                }
            }
        };
        let header = match chosen_feed {
            Some(feed_idx) => match self.merge.head_entry(feed_idx) {
                Some((_, header, _)) => header,
                None => return Err((ERR_PANIC, 0)),
            },
            None => *self.queue.peek_header().ok_or((ERR_PANIC, 0))?,
        };
        Ok(Some((chosen_feed, header)))
    }

    #[inline(always)]
    pub(super) fn emit_trace_record(
        &mut self,
        header: EventHeader,
        hash_present: bool,
    ) -> Result<(), Failure> {
        if !self.config.trace_enabled {
            return Ok(());
        }
        let state_hash = if hash_present {
            let len = self.build_canonical(CanonicalMode::StepHash, 0)?;
            let Some(bytes) = self.canonical_buf.get(..len) else {
                return Err((ERR_PANIC, 0));
            };
            xxh3_64(bytes)
        } else {
            0
        };
        let record = TraceRecord {
            timestamp_ns: header.timestamp_ns,
            sequence_id: header.sequence_id,
            stream_id: header.stream_id,
            event_type: header.event_type,
            event_flags: header.flags,
            state_hash,
            trace_flags: if hash_present {
                TRACE_FLAG_HASH_PRESENT
            } else {
                0
            },
            reserved: [0; 6],
        };
        self.trace.write(&record).map_err(port_failure)
    }

    pub(super) fn flush_batch(
        &mut self,
        batch_len: usize,
        payload_len: usize,
    ) -> Result<(), Failure> {
        let total_payload_bytes = batch_len.saturating_mul(payload_len);
        let offset = usize::try_from(self.config.strategy_arena_offset).unwrap_or(usize::MAX);
        let size = usize::try_from(self.config.strategy_arena_size).unwrap_or(0);
        let strategy_arena = self
            .arena
            .get_mut(offset..offset.saturating_add(size))
            .unwrap_or_default();
        let headers = self.batch_headers.get(..batch_len).ok_or((ERR_PANIC, 0))?;
        let payloads = self
            .batch_payloads
            .get(..total_payload_bytes)
            .ok_or((ERR_PANIC, 0))?;
        let mut context = Context {
            now_ns: self.now_ns,
            processed_event_count: self.processed_event_count,
            history: HistoryView::new(&self.history),
            strategy_arena,
            rng: &mut self.rng,
            queue: &mut self.queue,
            next_action_sequence_id: &mut self.next_action_sequence_id,
        };
        let status = self
            .strategy
            .on_events(&mut context, headers, payloads, payload_len);
        if status != 0 {
            return Err((
                ERR_STRATEGY_FAILURE,
                i32::try_from(status).unwrap_or(i32::MAX),
            ));
        }
        if self.config.trace_enabled {
            for idx in 0..batch_len {
                let Some(&(hdr, hp)) = self.batch_traces.get(idx) else {
                    return Err((ERR_PANIC, 0));
                };
                self.emit_trace_record(hdr, hp)?;
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(super) fn dispatch_port_and_history(
        &mut self,
        chosen_feed: Option<usize>,
        header: EventHeader,
    ) -> Result<(), Failure> {
        let Inner {
            now_ns,
            next_action_sequence_id,
            rng,
            exec,
            merge,
            current_payload,
            result_header,
            result_payload,
            queue,
            history,
            ..
        } = self;
        let now_ns = *now_ns;
        let payload: &[u8] = match chosen_feed {
            Some(feed_idx) => merge.head_payload(feed_idx),
            None => current_payload,
        };
        let event = EventRecord { header, payload };
        let kind = header.event_type;
        let observation = event_type::is_observation(kind);

        // 手順5: `EnvironmentPort` の呼び出しと、結果の検査。
        if observation || kind == event_type::ACTION_ARRIVAL {
            if observation {
                exec.on_observation(event, HistoryView::new(history), rng)
                    .map_err(port_failure)?;
            } else {
                exec.on_arrival(event, rng).map_err(port_failure)?;
            }
            loop {
                *result_header = EventHeader::default();
                result_payload.fill(0);
                if !exec
                    .poll_result(result_header, result_payload)
                    .map_err(port_failure)?
                {
                    break;
                }
                let result_kind = result_header.event_type;
                if !event_type::is_response(result_kind) {
                    return Err((ERR_PORT_FAILURE, 0));
                }
                if result_header.timestamp_ns < now_ns {
                    return Err((ERR_CAUSALITY_VIOLATION, 0));
                }
                result_header.stream_id = ACTION_STREAM_ID;
                result_header.sequence_id = *next_action_sequence_id;
                result_header.payload_idx = 0;
                let source: &[u8] = result_payload;
                if !queue.push_with(*result_header, |stored| copy_bytes(stored, source)) {
                    return Err((ERR_RESULT_OVERFLOW, 0));
                }
                *next_action_sequence_id += 1;
            }
        }

        // 手順6: 観測イベントだけを履歴へ追加する。
        if observation {
            history.push(header, payload);
        }
        Ok(())
    }

    /// 手順5〜7: `ExecutionPort`、履歴、戦略への配送。
    #[inline(always)]
    pub(super) fn dispatch(
        &mut self,
        chosen_feed: Option<usize>,
        header: EventHeader,
    ) -> Result<(), Failure> {
        self.dispatch_port_and_history(chosen_feed, header)?;

        // 手順7: 戦略への通知。`ActionArrival` および非購読種別は通知しない（#44）。
        if should_notify_strategy(self.config.strategy_event_mask, header.event_type) {
            let Inner {
                config,
                now_ns,
                processed_event_count,
                next_action_sequence_id,
                rng,
                strategy,
                merge,
                current_payload,
                queue,
                history,
                arena,
                ..
            } = self;
            let payload: &[u8] = match chosen_feed {
                Some(feed_idx) => merge.head_payload(feed_idx),
                None => current_payload,
            };
            let event = EventRecord { header, payload };
            let offset = usize::try_from(config.strategy_arena_offset).unwrap_or(usize::MAX);
            let size = usize::try_from(config.strategy_arena_size).unwrap_or(0);
            let strategy_arena = arena
                .get_mut(offset..offset.saturating_add(size))
                .unwrap_or_default();
            let mut context = Context {
                now_ns: *now_ns,
                processed_event_count: processed_event_count.saturating_add(1),
                history: HistoryView::new(history),
                strategy_arena,
                rng,
                queue,
                next_action_sequence_id,
            };
            let status = strategy.on_event(&mut context, event);
            if status != 0 {
                return Err((
                    ERR_STRATEGY_FAILURE,
                    i32::try_from(status).unwrap_or(i32::MAX),
                ));
            }
        }
        Ok(())
    }

    /// 手順8: 選んだ外部フィードの先頭を補充し、今のイベントと比べて検証する。
    #[inline(always)]
    pub(super) fn refill(&mut self, feed_idx: usize, current: EventHeader) -> Result<(), Failure> {
        let Some(feed) = self.feeds.get_mut(feed_idx) else {
            return Err((ERR_PANIC, 0));
        };
        let expected_stream_id = u32::try_from(feed_idx).map_err(|_| (ERR_PANIC, 0))?;
        let Some((header, payload)) = self.merge.slot_mut(feed_idx) else {
            return Err((ERR_PANIC, 0));
        };
        let is_present = intake(feed, expected_stream_id, header, payload)?;
        let next = *header;
        self.merge.update_root_after_refill(is_present);
        if !is_present {
            return Ok(());
        }
        if next.timestamp_ns < current.timestamp_ns {
            return Err((ERR_CAUSALITY_VIOLATION, 0));
        }
        if next.timestamp_ns == current.timestamp_ns && next.sequence_id <= current.sequence_id {
            return Err((ERR_SEQUENCE_VIOLATION, 0));
        }
        Ok(())
    }
}
