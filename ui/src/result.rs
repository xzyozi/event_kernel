//! 結果をチャネルで画面側へ返し（G-5）、表として取り出す口（G-7）。

use std::collections::VecDeque;
use std::sync::mpsc::{self, Receiver, RecvError, SendError, Sender, TryRecvError};

use ek_core::{EnvironmentPort, EventHeader, EventRecord, HistoryView, PortError, Prng};

use crate::events::{UI_PAYLOAD_SIZE, UiDecodedPayload, ui_event_type};
use crate::host_table::{HostDataHandle, UiHostTable};

/// 画面側へ返却される結果イベント（G-5）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UiResultEvent {
    /// 応答イベントのヘッダ（`event_type` は `17..=31`）。
    pub header: EventHeader,
    /// 応答イベントのペイロードバイト列。
    pub payload: Vec<u8>,
}

/// 結果チャネルの送信端。
#[derive(Clone, Debug)]
pub struct UiResultSender {
    tx: Sender<UiResultEvent>,
}

impl UiResultSender {
    /// 結果イベントを画面側チャネルへ送信する。
    pub fn send(&self, event: UiResultEvent) -> Result<(), SendError<UiResultEvent>> {
        self.tx.send(event)
    }
}

/// 結果チャネルの受信端（画面側が保持する）。
#[derive(Debug)]
pub struct UiResultReceiver {
    rx: Receiver<UiResultEvent>,
}

impl UiResultReceiver {
    /// 次の結果イベントをブロッキング受信する。
    pub fn recv(&self) -> Result<UiResultEvent, RecvError> {
        self.rx.recv()
    }

    /// 次の結果イベントをノンブロッキング受信する。
    pub fn try_recv(&self) -> Result<UiResultEvent, TryRecvError> {
        self.rx.try_recv()
    }

    /// 到着済みの結果イベントをすべて取り出す。
    pub fn drain_all(&self) -> Vec<UiResultEvent> {
        let mut out = Vec::new();
        while let Ok(ev) = self.rx.try_recv() {
            out.push(ev);
        }
        out
    }

    /// 到着済みの結果イベントを表形式（[`UiResultRow`] の配列）へ変換して取り出す（G-7）。
    pub fn drain_table(&self, host_table: &UiHostTable) -> Vec<UiResultRow> {
        let events = self.drain_all();
        extract_result_rows(&events, host_table)
    }
}

/// 結果返却用の送信端・受信端チャネルを生成する（G-5）。
pub fn ui_result_channel() -> (UiResultSender, UiResultReceiver) {
    let (tx, rx) = mpsc::channel();
    (UiResultSender { tx }, UiResultReceiver { rx })
}

/// [`UiEnvironmentHandler`] が応答イベントを積むための出力口。
#[derive(Debug, Default)]
pub struct UiResponseQueue {
    pending: VecDeque<UiResultEvent>,
}

impl UiResponseQueue {
    /// 空のキューを作成する。
    pub fn new() -> Self {
        Self::default()
    }

    /// 任意の応答イベント（`event_type` は `17..=31`）を積む。
    pub fn push_raw(&mut self, header: EventHeader, payload: Vec<u8>) -> Result<(), PortError> {
        if !ek_core::event_type::is_response(header.event_type) {
            return Err(PortError(10));
        }
        self.pending.push_back(UiResultEvent { header, payload });
        Ok(())
    }

    /// `UI_STATE_DIFF`（`19`）応答を積む。
    pub fn push_state_diff(
        &mut self,
        timestamp_ns: i64,
        stream_id: u32,
        sequence_id: u64,
        payload: crate::events::UiStateDiffPayload,
    ) -> Result<(), PortError> {
        let mut buf = vec![0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.push_raw(
            EventHeader {
                timestamp_ns,
                sequence_id,
                stream_id,
                event_type: ui_event_type::UI_STATE_DIFF,
                flags: 0,
                payload_idx: 0,
            },
            buf,
        )
    }

    /// `UI_NOTIFICATION`（`20`）応答を積む。
    pub fn push_notification(
        &mut self,
        timestamp_ns: i64,
        stream_id: u32,
        sequence_id: u64,
        payload: crate::events::UiNotificationPayload,
    ) -> Result<(), PortError> {
        let mut buf = vec![0u8; UI_PAYLOAD_SIZE];
        let _ = payload.encode_into(&mut buf);
        self.push_raw(
            EventHeader {
                timestamp_ns,
                sequence_id,
                stream_id,
                event_type: ui_event_type::UI_NOTIFICATION,
                flags: 0,
                payload_idx: 0,
            },
            buf,
        )
    }
}

/// 画面向け [`EnvironmentPort`] で利用者が実装する処理ハンドラ。
pub trait UiEnvironmentHandler {
    /// `ActionArrival` 配送時に呼ばれる。
    fn on_arrival(
        &mut self,
        _event: EventRecord<'_>,
        _rng: &mut Prng,
        _out: &mut UiResponseQueue,
    ) -> Result<(), PortError> {
        Ok(())
    }

    /// 観測イベント配送時に呼ばれる。
    fn on_observation(
        &mut self,
        _event: EventRecord<'_>,
        _history: HistoryView<'_>,
        _rng: &mut Prng,
        _out: &mut UiResponseQueue,
    ) -> Result<(), PortError> {
        Ok(())
    }
}

/// 応答を `core`（`poll_result`）へ返しつつ、同一イベントを結果チャネルへ送る [`EnvironmentPort`] アダプタ（G-5）。
pub struct UiEnvironmentAdapter<H> {
    handler: H,
    queue: UiResponseQueue,
    result_tx: UiResultSender,
}

impl<H> UiEnvironmentAdapter<H> {
    /// ハンドラと結果送信端を指定してアダプタを作成する。
    pub fn new(handler: H, result_tx: UiResultSender) -> Self {
        Self {
            handler,
            queue: UiResponseQueue::new(),
            result_tx,
        }
    }

    /// 内部ハンドラへの参照を返す。
    pub fn handler(&self) -> &H {
        &self.handler
    }

    /// 内部ハンドラへの可変参照を返す。
    pub fn handler_mut(&mut self) -> &mut H {
        &mut self.handler
    }
}

impl<H: UiEnvironmentHandler> EnvironmentPort for UiEnvironmentAdapter<H> {
    fn on_arrival(&mut self, event: EventRecord<'_>, rng: &mut Prng) -> Result<(), PortError> {
        self.handler.on_arrival(event, rng, &mut self.queue)
    }

    fn on_observation(
        &mut self,
        event: EventRecord<'_>,
        history: HistoryView<'_>,
        rng: &mut Prng,
    ) -> Result<(), PortError> {
        self.handler
            .on_observation(event, history, rng, &mut self.queue)
    }

    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        payload: &mut [u8],
    ) -> Result<bool, PortError> {
        let Some(ev) = self.queue.pending.pop_front() else {
            return Ok(false);
        };
        if !ek_core::event_type::is_response(ev.header.event_type) {
            return Err(PortError(10));
        }

        *header = ev.header;
        let copy_len = payload.len().min(ev.payload.len());
        if let Some(dst) = payload.get_mut(..copy_len)
            && let Some(src) = ev.payload.get(..copy_len)
        {
            dst.copy_from_slice(src);
        }
        if let Some(rest) = payload.get_mut(copy_len..) {
            rest.fill(0);
        }

        // チャネルの受信側が既に閉じている場合でも core の決定論実行は止めない。
        let _ = self.result_tx.send(ev);
        Ok(true)
    }
}

/// 画面表示向けにデコード・表展開された 1 行分の結果データ（G-7）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UiResultRow {
    pub timestamp_ns: i64,
    pub sequence_id: u64,
    pub stream_id: u32,
    pub event_type: u16,
    pub kind: &'static str,
    pub target_id: u64,
    pub code: u32,
    pub value_i64: i64,
    pub data_handle: HostDataHandle,
    pub text: Option<String>,
}

/// 結果イベント列をデコードし、`UiHostTable` から文字列を解決した表（`Vec<UiResultRow>`）を返す（G-7）。
pub fn extract_result_rows(events: &[UiResultEvent], host_table: &UiHostTable) -> Vec<UiResultRow> {
    events
        .iter()
        .map(|ev| {
            let decoded = UiDecodedPayload::decode(ev.header.event_type, &ev.payload);
            match decoded {
                Some(UiDecodedPayload::StateDiff(diff)) => UiResultRow {
                    timestamp_ns: ev.header.timestamp_ns,
                    sequence_id: ev.header.sequence_id,
                    stream_id: ev.header.stream_id,
                    event_type: ev.header.event_type,
                    kind: "UI_STATE_DIFF",
                    target_id: diff.target_id,
                    code: u32::try_from(diff.revision).unwrap_or(u32::MAX),
                    value_i64: diff.value_i64,
                    data_handle: diff.data_handle,
                    text: host_table.get_text(diff.data_handle),
                },
                Some(UiDecodedPayload::Notification(note)) => UiResultRow {
                    timestamp_ns: ev.header.timestamp_ns,
                    sequence_id: ev.header.sequence_id,
                    stream_id: ev.header.stream_id,
                    event_type: ev.header.event_type,
                    kind: "UI_NOTIFICATION",
                    target_id: note.target_id,
                    code: note.code,
                    value_i64: note.value_i64,
                    data_handle: note.data_handle,
                    text: host_table.get_text(note.data_handle),
                },
                _ => UiResultRow {
                    timestamp_ns: ev.header.timestamp_ns,
                    sequence_id: ev.header.sequence_id,
                    stream_id: ev.header.stream_id,
                    event_type: ev.header.event_type,
                    kind: "RESPONSE_OTHER",
                    target_id: 0,
                    code: 0,
                    value_i64: 0,
                    data_handle: HostDataHandle::NONE,
                    text: None,
                },
            }
        })
        .collect()
}
