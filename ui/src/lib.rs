//! Deterministic Event Kernel 向け画面（UI）連携クレート（Issue #88）。
//!
//! `core` を変更せず（`#80` D-1）、ヘキサゴナルアーキテクチャの外側として以下を提供する。
//!
//! - [`clock`][]: 実時刻を取り込みつつ逆行を抑止する単調増加時計（G-2）
//! - [`events`][]: UI 側で定義する観測（`6..=15`）・応答（`19..=31`）イベント種別と固定長ペイロード（G-3、`#82` Q-2）
//! - [`host_table`][]: 可変長文字列・バイナリを保持し、イベントへ `u64` ハンドルのみ載せるホスト層データ表（G-4）
//! - [`feed`][]: 複数の画面入力を 1 つの `EventFeedPort` へ統合するチャネル付きフィード（G-6）
//! - [`result`][]: 結果をチャネルで画面側へ返し（G-5）、表形式（`UiResultRow`）で取り出す口（G-7）

#![forbid(unsafe_code)]

pub mod clock;
pub mod events;
pub mod feed;
pub mod host_table;
pub mod result;

pub use clock::MonotonicClock;
pub use events::{
    UI_PAYLOAD_SIZE, UiActionPayload, UiDecodedPayload, UiNotificationPayload,
    UiParameterUpdatePayload, UiStateDiffPayload, UiTextInputPayload, UiViewportSyncPayload,
    ui_event_type,
};
pub use feed::{UiFeedAdapter, UiFeedSender, UiRawInput, ui_feed_channel};
pub use host_table::{HostDataEntry, HostDataHandle, UiHostTable};
pub use result::{
    UiEnvironmentAdapter, UiResultEvent, UiResultReceiver, UiResultRow, UiResultSender,
    extract_result_rows, ui_result_channel,
};
