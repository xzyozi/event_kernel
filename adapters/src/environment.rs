//! 何もしない環境ポート（`ExecutionPort` 実装）。

use ek_core::{EventHeader, EventRecord, ExecutionPort, HistoryView, PortError, Prng};

/// アクションを受け付けても応答を返さず、観測イベントにも反応しない環境。
///
/// 約定のような応答を使わない用途（例: センサー値の時系列を読んで集計するだけ）で、
/// `ExecutionPort` を自前で実装せずに `Kernel::create` へ渡すために使う。
/// 内部状態を持たないので、スナップショットの `EXEC_STATE` は空になる。
/// 乱数も消費しない。
#[derive(Clone, Copy, Debug, Default)]
pub struct NullEnvironment;

impl ExecutionPort for NullEnvironment {
    fn on_arrival(&mut self, _event: EventRecord<'_>, _rng: &mut Prng) -> Result<(), PortError> {
        Ok(())
    }

    fn on_market_event(
        &mut self,
        _event: EventRecord<'_>,
        _history: HistoryView<'_>,
        _rng: &mut Prng,
    ) -> Result<(), PortError> {
        Ok(())
    }

    fn poll_result(
        &mut self,
        _header: &mut EventHeader,
        _payload: &mut [u8],
    ) -> Result<bool, PortError> {
        Ok(false)
    }
}
