//! ポートと戦略の呼び出し契約（EK-DD-001 2.7節、2.8節）。

use alloc::boxed::Box;

use crate::event::{EventHeader, EventRecord};
use crate::history::HistoryView;
use crate::kernel::Context;
use crate::prng::Prng;
use crate::trace::{TraceHeader, TraceRecord};

/// ポートの失敗。値は、ポートが定義する詳細コードで、`StepResult.detail` に入る。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PortError(pub i32);

/// 外部フィードの読み取り位置（EK-DS-001 2.2節 `FEED_STATE_ENTRY`）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeedPosition {
    /// 位置を戻せるデータ源なら true。false の場合、`token_len` は0として扱う。
    pub seekable: bool,
    /// `out` へ書き込んだ位置トークンのバイト数。
    pub len: usize,
}

/// 外部フィード（F-008）。`seek` はスナップショット復元時に追加予定。
pub trait EventFeedPort {
    /// 次のイベントの時刻を返す。`None` は終端。
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError>;

    /// 次のイベントを取り出し、ヘッダとペイロードを `core` のバッファへコピーする。
    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError>;

    /// 現在の読み取り位置を `out` へ書き込む。位置を戻せないデータ源は `seekable: false` を返す。
    fn position(&self, _out: &mut [u8]) -> Result<FeedPosition, PortError> {
        Ok(FeedPosition {
            seekable: false,
            len: 0,
        })
    }

    /// `restore` の検証フェーズ: 位置トークンが有効かを検査する。状態を変更しない。
    fn validate_position(&self, _token: &[u8]) -> Result<(), PortError> {
        Ok(())
    }

    /// `restore` の適用フェーズ: 保存した位置トークンの位置へ戻す（全上書き）。
    fn seek(&mut self, _token: &[u8]) -> Result<(), PortError> {
        Err(PortError(0))
    }
}

impl<F: EventFeedPort + ?Sized> EventFeedPort for Box<F> {
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError> {
        (**self).peek_next_timestamp()
    }

    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError> {
        (**self).pop_next(header, payload)
    }

    fn position(&self, out: &mut [u8]) -> Result<FeedPosition, PortError> {
        (**self).position(out)
    }

    fn validate_position(&self, token: &[u8]) -> Result<(), PortError> {
        (**self).validate_position(token)
    }

    fn seek(&mut self, token: &[u8]) -> Result<(), PortError> {
        (**self).seek(token)
    }
}

/// 外部環境（F-009、約定・シミュレーション等の応答生成ポート）。
pub trait EnvironmentPort {
    /// `ActionArrival` を配送するときに呼ばれる。
    fn on_arrival(&mut self, event: EventRecord<'_>, rng: &mut Prng) -> Result<(), PortError>;

    /// 観測イベントを配送するときに、履歴への追加と戦略への通知より前に呼ばれる。
    /// `history` は、今のイベントを含まない。
    fn on_observation(
        &mut self,
        event: EventRecord<'_>,
        history: HistoryView<'_>,
        rng: &mut Prng,
    ) -> Result<(), PortError>;

    /// 積まれた結果を、生成した順に1件ずつ返す。結果がなければ `Ok(false)`。
    /// 結果の `event_type` は応答（17〜31）でなければならない（範囲外は `ERR_PORT_FAILURE`）。
    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        payload: &mut [u8],
    ) -> Result<bool, PortError>;

    /// 内部状態を決定的なバイト列として `out` へ書き込む。書き込んだバイト数を返す。
    fn capture_state(&self, _out: &mut [u8]) -> Result<usize, PortError> {
        Ok(0)
    }

    /// `restore` の検証フェーズ: バイト列が復元できるかを検査する。状態を変更しない。
    fn validate_state(&self, _state: &[u8]) -> Result<(), PortError> {
        Ok(())
    }

    /// `restore` の適用フェーズ: 内部状態をバイト列だけから全上書きする。
    fn restore_state(&mut self, _state: &[u8]) -> Result<(), PortError> {
        Ok(())
    }
}

/// スナップショット保存先（EK-DD-001 2.7節）。
/// `load` は `core` からは呼ばず、境界層（ホスト）が呼ぶ。
pub trait SnapshotPort {
    /// スナップショットのバイト列を保存する。同じ名前の既存ファイルを上書きしない（EK-DS-001 3.1節）。
    fn store(
        &mut self,
        blob: &[u8],
        logical_time_ns: i64,
        event_count: u64,
    ) -> Result<(), PortError>;
}

/// トレース出力先（EK-DD-001 2.7節、EK-DS-001 3.1節）。
pub trait TraceSink {
    /// `TraceSink` が登録されているかどうか。`NoTraceSink` と `None` は false。
    fn is_present(&self) -> bool {
        true
    }

    /// 初期化時（`trace_enabled` が true のとき）に `TRACE_HEADER` を書き込む。
    fn write_header(&mut self, header: &TraceHeader) -> Result<(), PortError>;

    /// ステップ完了後に `TRACE_RECORD` を1件出力する。
    fn write(&mut self, record: &TraceRecord) -> Result<(), PortError>;
}

/// `TraceSink` を登録しない `Kernel::create` 用のプレースホルダ。
#[derive(Clone, Copy, Debug, Default)]
pub struct NoTraceSink;

impl TraceSink for NoTraceSink {
    fn is_present(&self) -> bool {
        false
    }

    fn write_header(&mut self, _header: &TraceHeader) -> Result<(), PortError> {
        Err(PortError(0))
    }

    fn write(&mut self, _record: &TraceRecord) -> Result<(), PortError> {
        Err(PortError(0))
    }
}

impl<T: TraceSink> TraceSink for Option<T> {
    fn is_present(&self) -> bool {
        self.as_ref().is_some_and(TraceSink::is_present)
    }

    fn write_header(&mut self, header: &TraceHeader) -> Result<(), PortError> {
        match self {
            Some(inner) => inner.write_header(header),
            None => Err(PortError(0)),
        }
    }

    fn write(&mut self, record: &TraceRecord) -> Result<(), PortError> {
        match self {
            Some(inner) => inner.write(record),
            None => Err(PortError(0)),
        }
    }
}

/// 戦略の戻り値。0は正常、1以上は戦略が定義する異常（EK-DD-001 2.8節）。
pub type StrategyStatus = u32;

/// 戦略（F-010）。
pub trait Strategy {
    /// 観測イベント（市場イベント）と応答イベント（`OrderAck`、`Fill` を含む）のたびに呼ばれる。
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus;

    /// 通常実行のバッチ経路（`strategy_batch_size >= 2`、#43）で呼ばれる。
    /// 既定実装は先頭から順に `on_event` へ委譲する。
    fn on_events(
        &mut self,
        context: &mut Context<'_>,
        headers: &[EventHeader],
        payloads: &[u8],
        payload_stride: usize,
    ) -> StrategyStatus {
        for (i, &header) in headers.iter().enumerate() {
            let start = i.saturating_mul(payload_stride);
            let end = start.saturating_add(payload_stride);
            let payload = payloads.get(start..end).unwrap_or(&[]);
            let status = self.on_event(context, EventRecord { header, payload });
            if status != 0 {
                return status;
            }
        }
        0
    }
}
