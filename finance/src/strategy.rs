//! 金融ドメイン向けネイティブ Rust 戦略実装（ゼロアロケーション・ホットパス）。

use ek_core::{
    Action, Context, ERR_INVALID_ARGUMENT, EventRecord, Strategy, StrategyStatus, event_type,
};

use crate::payload::{Bar, Tick};

/// 固定小数点価格による移動平均クロス（SMA Crossover）戦略。
///
/// 構築時にリングバッファを確保するため、`on_event` ホットパスでのヒープ確保は発生しない。
#[derive(Clone, Debug)]
pub struct SmaCrossStrategy {
    instrument_id: u32,
    short_window: usize,
    long_window: usize,
    order_qty: i64,
    latency_ns: i64,
    action_kind: u16,
    ring: Vec<i64>,
    head: usize,
    count: usize,
    short_sum: i128,
    long_sum: i128,
    position_side: i8,
}

impl SmaCrossStrategy {
    /// パラメータを検証して `SmaCrossStrategy` を構築する。
    pub fn new(
        instrument_id: u32,
        short_window: usize,
        long_window: usize,
        order_qty: i64,
        latency_ns: i64,
        action_kind: u16,
    ) -> Result<Self, i32> {
        if short_window == 0 || long_window <= short_window || order_qty <= 0 || latency_ns < 0 {
            return Err(ERR_INVALID_ARGUMENT);
        }
        Ok(Self {
            instrument_id,
            short_window,
            long_window,
            order_qty,
            latency_ns,
            action_kind,
            ring: vec![0; long_window],
            head: 0,
            count: 0,
            short_sum: 0,
            long_sum: 0,
            position_side: 0,
        })
    }

    /// 現在のポジション方向（`-1`, `0`, `1`）を返す。
    #[inline]
    pub fn position_side(&self) -> i8 {
        self.position_side
    }

    #[inline]
    fn extract_price(&self, event: EventRecord<'_>) -> Option<i64> {
        match event.header.event_type {
            event_type::TICK => {
                let tick = Tick::decode(event.payload)?;
                (tick.instrument_id == self.instrument_id).then_some(tick.price)
            }
            event_type::BAR => {
                let bar = Bar::decode(event.payload)?;
                (bar.instrument_id == self.instrument_id).then_some(bar.close)
            }
            _ => None,
        }
    }
}

impl Strategy for SmaCrossStrategy {
    #[inline]
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        let Some(price) = self.extract_price(event) else {
            return 0;
        };

        let len = self.long_window;
        if self.count == len {
            let oldest_long = self.ring[self.head];
            self.long_sum -= i128::from(oldest_long);
        } else {
            self.count += 1;
        }

        if self.count > self.short_window {
            let drop_idx = (self.head + len - self.short_window) % len;
            self.short_sum -= i128::from(self.ring[drop_idx]);
        }

        self.ring[self.head] = price;
        self.head = (self.head + 1) % len;
        self.short_sum += i128::from(price);
        self.long_sum += i128::from(price);

        if self.count < len {
            return 0;
        }

        // 浮動小数点を使わず整数交差乗算で short_ma と long_ma を厳密比較する
        let lhs = self.short_sum * (self.long_window as i128);
        let rhs = self.long_sum * (self.short_window as i128);

        let target_side = if lhs > rhs && self.position_side <= 0 {
            1i8
        } else if lhs < rhs && self.position_side >= 0 {
            -1i8
        } else {
            return 0;
        };

        let mut payload = [0u8; 24];
        payload[0..4].copy_from_slice(&self.instrument_id.to_le_bytes());
        payload[4] = target_side as u8;
        payload[8..16].copy_from_slice(&price.to_le_bytes());
        payload[16..24].copy_from_slice(&self.order_qty.to_le_bytes());

        let action = Action {
            action_kind: self.action_kind,
            latency_ns: self.latency_ns,
            payload: &payload,
        };
        if context.submit_action(&action) == 0 {
            self.position_side = target_side;
        }
        0
    }
}
