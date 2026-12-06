//! Deterministic Event Kernel 向け金融ドメインクレート（Issue #58）。
//!
//! - `payload`: `EK-DS-001` 2.4節の標準金融ペイロードのゼロアロケーション符号化・復号
//! - `execution`: 決定論シミュレーション約定アダプタ（`SimExecutionAdapter`）
//! - `wrapper`: 静的ディスパッチを維持した金融向けラッパ（`FinanceConfig`・`MarketKernel`）

#![forbid(unsafe_code)]

pub mod execution;
pub mod payload;
pub mod strategy;
pub mod wrapper;

pub use execution::{SimExecutionAdapter, write_standard_fill_payload};
pub use payload::{
    Bar, BookLevel, BookUpdateView, Fill, Indicator, OrderAck, Tick, Timer, write_book_update,
};
pub use strategy::SmaCrossStrategy;
pub use wrapper::{FinanceConfig, MarketKernel};
