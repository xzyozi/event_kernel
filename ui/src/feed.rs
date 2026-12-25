//! 複数の画面入力を 1 つの `EventFeedPort` へ統合するチャネル付きフィード（G-6）。

use std::sync::mpsc::{self, Receiver, SendError, Sender};

use ek_core::{EventFeedPort, EventHeader, FeedPosition, PortError};

use crate::clock::MonotonicClock;
use crate::events::{
    UI_PAYLOAD_SIZE, UiActionPayload, UiParameterUpdatePayload, UiTextInputPayload,
    UiViewportSyncPayload, ui_event_type,
};
use crate::host_table::UiHostTable;

/// チャネル経由で受け取る生の画面入力イベント。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UiRawInput {
    /// 入力発生時の実時刻（ナノ秒）。`UiFeedAdapter` 側で単調非減少化される。
    pub raw_timestamp_ns: i64,
    /// データ源（画面パネル・ウィジェット種別等）の識別子。
    pub stream_id: u32,
    /// イベント種別（`6..=15` 等）。
    pub event_type: u16,
    /// フラグ（`ek_core::flags`）。
    pub flags: u16,
    /// 固定長ペイロード（32 バイト）。
    pub payload: [u8; UI_PAYLOAD_SIZE],
}

/// 複数の画面コンポーネントへ複製して配布できる入力送信端（G-6）。
#[derive(Clone, Debug)]
pub struct UiFeedSender {
    tx: Sender<UiRawInput>,
}

impl UiFeedSender {
    /// 生の [`UiRawInput`] を統合フィードへ送信する。
    pub fn send_raw(&self, input: UiRawInput) -> Result<(), SendError<UiRawInput>> {
        self.tx.send(input)
    }

    /// 画面操作イベント（`UI_ACTION`）を送信する。
    pub fn send_action(
        &self,
        raw_timestamp_ns: i64,
        stream_id: u32,
        flags: u16,
        payload: UiActionPayload,
    ) -> Result<(), SendError<UiRawInput>> {
        let mut buf = [0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.send_raw(UiRawInput {
            raw_timestamp_ns,
            stream_id,
            event_type: ui_event_type::UI_ACTION,
            flags,
            payload: buf,
        })
    }

    /// パラメータ更新イベント（`UI_PARAMETER_UPDATE`）を送信する。
    pub fn send_parameter_update(
        &self,
        raw_timestamp_ns: i64,
        stream_id: u32,
        flags: u16,
        payload: UiParameterUpdatePayload,
    ) -> Result<(), SendError<UiRawInput>> {
        let mut buf = [0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.send_raw(UiRawInput {
            raw_timestamp_ns,
            stream_id,
            event_type: ui_event_type::UI_PARAMETER_UPDATE,
            flags,
            payload: buf,
        })
    }

    /// 表示範囲・同期要求イベント（`UI_VIEWPORT_SYNC`）を送信する。
    pub fn send_viewport_sync(
        &self,
        raw_timestamp_ns: i64,
        stream_id: u32,
        flags: u16,
        payload: UiViewportSyncPayload,
    ) -> Result<(), SendError<UiRawInput>> {
        let mut buf = [0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.send_raw(UiRawInput {
            raw_timestamp_ns,
            stream_id,
            event_type: ui_event_type::UI_VIEWPORT_SYNC,
            flags,
            payload: buf,
        })
    }

    /// 長文テキストを [`UiHostTable`] へ登録し、番号だけを載せた `UI_TEXT_INPUT` を送信する（G-4）。
    pub fn send_text_input(
        &self,
        raw_timestamp_ns: i64,
        stream_id: u32,
        widget_id: u64,
        kind: u32,
        text: impl Into<String>,
        host_table: &UiHostTable,
    ) -> Result<(), SendError<UiRawInput>> {
        let handle = host_table.insert_text(text);
        let payload = UiTextInputPayload {
            widget_id,
            data_handle: handle,
            kind,
            flags: 0,
            reserved: 0,
        };
        let mut buf = [0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.send_raw(UiRawInput {
            raw_timestamp_ns,
            stream_id,
            event_type: ui_event_type::UI_TEXT_INPUT,
            flags: 0,
            payload: buf,
        })
    }
}

#[derive(Clone, Debug)]
struct UiQueuedEvent {
    header: EventHeader,
    payload: [u8; UI_PAYLOAD_SIZE],
}

/// 複数の画面入力を 1 本の時刻順ストリームへ統合する [`EventFeedPort`] 実装（G-2, G-6）。
///
/// `Q-1 = A`（一括実行）方針に従い、待機（`recv_timeout`）や心拍生成は行わず、
/// チャネルに溜まった入力を `drain` して `MonotonicClock` で時刻順を保ったまま `core` へ供給する。
pub struct UiFeedAdapter {
    rx: Receiver<UiRawInput>,
    clock: MonotonicClock,
    events: Vec<UiQueuedEvent>,
    cursor: usize,
    next_sequence_id: u64,
    stream_id: u32,
}

impl UiFeedAdapter {
    /// チャネル受信端から `UiFeedAdapter` を作成する（既定の `stream_id` は `0`）。
    pub fn new(rx: Receiver<UiRawInput>) -> Self {
        Self {
            rx,
            clock: MonotonicClock::new(),
            events: Vec::new(),
            cursor: 0,
            next_sequence_id: 0,
            stream_id: 0,
        }
    }

    /// `core` の複数フィード登録時に割り当てられた `stream_id` を指定する。
    pub const fn with_stream_id(mut self, stream_id: u32) -> Self {
        self.stream_id = stream_id;
        self
    }

    /// チャネルに届いている未処理の入力をすべて取り込み、時刻順へ整列する。
    ///
    /// 取り込んだ件数を返す。
    pub fn drain(&mut self) -> usize {
        let mut count = 0usize;
        while let Ok(raw) = self.rx.try_recv() {
            let timestamp_ns = self.clock.stamp(raw.raw_timestamp_ns);
            let seq = self.next_sequence_id;
            self.next_sequence_id = self.next_sequence_id.saturating_add(1);
            let idx = self.events.len() as u64;
            self.events.push(UiQueuedEvent {
                header: EventHeader {
                    timestamp_ns,
                    sequence_id: seq,
                    stream_id: self.stream_id,
                    event_type: raw.event_type,
                    flags: raw.flags,
                    payload_idx: idx,
                },
                payload: raw.payload,
            });
            count = count.saturating_add(1);
        }
        count
    }

    /// これまでに蓄積したイベント数と現在カーソル位置を返す。
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// 未読イベントが残っていないか（現在位置が末尾か）を返す。
    pub fn is_empty(&self) -> bool {
        self.cursor >= self.events.len()
    }

    /// `MonotonicClock` が時刻逆行をクランプした回数を返す。
    pub const fn backward_clamp_count(&self) -> u64 {
        self.clock.backward_clamp_count()
    }
}

impl EventFeedPort for UiFeedAdapter {
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError> {
        if self.cursor >= self.events.len() {
            self.drain();
        }
        Ok(self
            .events
            .get(self.cursor)
            .map(|ev| ev.header.timestamp_ns))
    }

    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError> {
        if self.cursor >= self.events.len() {
            self.drain();
        }
        let Some(ev) = self.events.get(self.cursor) else {
            return Err(PortError(1));
        };
        *header = ev.header;
        let copy_len = payload.len().min(UI_PAYLOAD_SIZE);
        if let Some(dst) = payload.get_mut(..copy_len)
            && let Some(src) = ev.payload.get(..copy_len)
        {
            dst.copy_from_slice(src);
        }
        if let Some(rest) = payload.get_mut(copy_len..) {
            rest.fill(0);
        }
        self.cursor = self.cursor.saturating_add(1);
        Ok(())
    }

    fn position(&self, out: &mut [u8]) -> Result<FeedPosition, PortError> {
        let Some(dst) = out.get_mut(..8) else {
            return Err(PortError(2));
        };
        dst.copy_from_slice(&(self.cursor as u64).to_le_bytes());
        Ok(FeedPosition {
            seekable: true,
            len: 8,
        })
    }

    fn validate_position(&self, token: &[u8]) -> Result<(), PortError> {
        let bytes: [u8; 8] = token
            .get(..8)
            .and_then(|s| s.try_into().ok())
            .ok_or(PortError(3))?;
        let pos = usize::try_from(u64::from_le_bytes(bytes)).map_err(|_| PortError(3))?;
        if pos > self.events.len() {
            return Err(PortError(3));
        }
        Ok(())
    }

    fn seek(&mut self, token: &[u8]) -> Result<(), PortError> {
        self.validate_position(token)?;
        let bytes: [u8; 8] = token
            .get(..8)
            .and_then(|s| s.try_into().ok())
            .ok_or(PortError(3))?;
        self.cursor = usize::try_from(u64::from_le_bytes(bytes)).map_err(|_| PortError(3))?;
        Ok(())
    }
}

/// 画面入力用の送信端・統合フィード対を生成する。
pub fn ui_feed_channel() -> (UiFeedSender, UiFeedAdapter) {
    let (tx, rx) = mpsc::channel();
    (UiFeedSender { tx }, UiFeedAdapter::new(rx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_multiple_senders_and_preserves_monotonic_time() {
        let (tx1, mut feed) = ui_feed_channel();
        let tx2 = tx1.clone();
        let host_table = UiHostTable::new();

        tx1.send_action(
            2_000,
            1,
            0,
            UiActionPayload {
                widget_id: 10,
                action_code: 1,
                flags: 0,
                value_i64: 5,
                data_handle: crate::HostDataHandle::NONE,
            },
        )
        .expect("send_action");
        tx2.send_text_input(1_500, 2, 20, 1, "hello ui", &host_table)
            .expect("send_text_input");

        assert_eq!(feed.drain(), 2);
        assert_eq!(feed.backward_clamp_count(), 1);
        assert_eq!(feed.peek_next_timestamp(), Ok(Some(2_000)));

        let mut hdr = EventHeader::default();
        let mut buf = [0u8; UI_PAYLOAD_SIZE];
        feed.pop_next(&mut hdr, &mut buf).expect("pop 1");
        assert_eq!(hdr.timestamp_ns, 2_000);
        assert_eq!(hdr.stream_id, 0);
        assert_eq!(hdr.sequence_id, 0);
        assert_eq!(hdr.event_type, ui_event_type::UI_ACTION);

        feed.pop_next(&mut hdr, &mut buf).expect("pop 2");
        assert_eq!(hdr.timestamp_ns, 2_000);
        assert_eq!(hdr.stream_id, 0);
        assert_eq!(hdr.sequence_id, 1);
        assert_eq!(hdr.event_type, ui_event_type::UI_TEXT_INPUT);
        let decoded = UiTextInputPayload::decode_from(&buf).expect("decode text");
        assert_eq!(
            host_table.get_text(decoded.data_handle).as_deref(),
            Some("hello ui")
        );
        assert_eq!(feed.peek_next_timestamp(), Ok(None));
    }
}
