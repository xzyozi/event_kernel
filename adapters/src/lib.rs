//! Deterministic Event Kernel 向け汎用外部アダプタ群（EK-BD-001 2.1節、EK-DS-001 3.1節）。
//!
//! - `environment`: 何もしない環境ポート（応答を使わない用途向け）
//! - `feed`: インメモリ SoA / CSV / バイナリ / Apache Parquet（`parquet` feature）フィード（seekable 契約準拠）
//! - `persistence`: スナップショット原子書き込み・復旧検証（DS 3.1 / 4.3節）およびトレースログ読み書き

#![forbid(unsafe_code)]

pub mod environment;
pub mod feed;
pub mod persistence;

pub use environment::NullEnvironment;
pub use feed::{BinarySoaFeed, CsvFeed, EventInputRecord, VecFeedAdapter};
#[cfg(feature = "parquet")]
pub use feed::{ParquetFeed, write_parquet_events};
pub use persistence::{
    DiskSnapshotStore, DiskTraceSink, MemorySnapshotStore, SnapshotKey, TraceLog, TraceLogReader,
    validate_run_id,
};
