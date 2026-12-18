//! 実時刻を取り込み、時刻順（単調非減少）を保つ時計（G-2）。

use std::time::{SystemTime, UNIX_EPOCH};

/// 実時刻の逆行（NTP 補正や並列入力の前後等）を吸収し、
/// `core` に渡す論理時刻 `timestamp_ns` を単調非減少に保つ時計。
#[derive(Clone, Debug, Default)]
pub struct MonotonicClock {
    last_timestamp_ns: Option<i64>,
    backward_clamp_count: u64,
}

impl MonotonicClock {
    /// 新しい `MonotonicClock` を作成する。
    pub const fn new() -> Self {
        Self {
            last_timestamp_ns: None,
            backward_clamp_count: 0,
        }
    }

    /// 初期基準時刻を指定して作成する。
    pub const fn with_initial_ns(initial_ns: i64) -> Self {
        Self {
            last_timestamp_ns: Some(initial_ns),
            backward_clamp_count: 0,
        }
    }

    /// 任意の実時刻（ナノ秒）を単調非減少なタイムスタンプへ変換する。
    ///
    /// `raw_time_ns` が直前の時刻より小さい場合は直前の時刻へクランプし、
    /// `backward_clamp_count` を 1 増やす。
    pub fn stamp(&mut self, raw_time_ns: i64) -> i64 {
        match self.last_timestamp_ns {
            Some(prev) if raw_time_ns < prev => {
                self.backward_clamp_count = self.backward_clamp_count.saturating_add(1);
                prev
            }
            _ => {
                self.last_timestamp_ns = Some(raw_time_ns);
                raw_time_ns
            }
        }
    }

    /// OS の `SystemTime::now()` を取得し、`stamp` で単調非減少化して返す。
    pub fn now_ns(&mut self) -> i64 {
        let raw_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        self.stamp(raw_ns)
    }

    /// 直前に払い出したタイムスタンプを返す。
    pub const fn last_timestamp_ns(&self) -> Option<i64> {
        self.last_timestamp_ns
    }

    /// 時刻逆行をクランプした回数を返す。
    pub const fn backward_clamp_count(&self) -> u64 {
        self.backward_clamp_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamps_backward_time_jumps() {
        let mut clock = MonotonicClock::new();
        assert_eq!(clock.stamp(1_000), 1_000);
        assert_eq!(clock.stamp(1_500), 1_500);
        assert_eq!(clock.stamp(1_200), 1_500);
        assert_eq!(clock.stamp(900), 1_500);
        assert_eq!(clock.stamp(2_000), 2_000);
        assert_eq!(clock.backward_clamp_count(), 2);
        assert_eq!(clock.last_timestamp_ns(), Some(2_000));
    }
}
