//! 金融ドメイン向け Rust 上位ラッパ（静的ディスパッチ維持）。

use ek_core::{
    ERR_INVALID_ARGUMENT, EnvironmentPort, EventFeedPort, HandleState, Kernel, KernelConfig,
    NoTraceSink, RunLimit, SnapshotPort, StepResult, Strategy, TraceSink,
};

/// 金融シミュレーション設定（汎用 `KernelConfig` に固定小数点スケール指数を付加）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FinanceConfig {
    /// 汎用カーネル設定。
    pub kernel: KernelConfig,
    /// 価格の小数点の位置（0以下、`NFR-04`）。
    pub price_scale_exp: i32,
    /// 数量の小数点の位置（0以下、`NFR-04`）。
    pub qty_scale_exp: i32,
}

impl FinanceConfig {
    /// スケール制約（`<= 0`）を検証し、カーネル設定を取り出す。
    #[inline]
    pub fn validate(&self) -> Result<KernelConfig, i32> {
        if self.price_scale_exp > 0 || self.qty_scale_exp > 0 {
            return Err(ERR_INVALID_ARGUMENT);
        }
        Ok(self.kernel)
    }
}

/// 金融ドメイン向けの薄い静的ディスパッチ・ファサード。
///
/// 内部で `ek_core::Kernel<F, E, S, T>` を具象型のまま保持するため、
/// `Box<dyn ...>` による間接呼び出しオーバーヘッドは発生しない。
pub struct MarketKernel<F, E, S, T = NoTraceSink> {
    inner: Kernel<F, E, S, T>,
    price_scale_exp: i32,
    qty_scale_exp: i32,
}

impl<F, E, S> MarketKernel<F, E, S, NoTraceSink>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
{
    /// 単一フィード・トレース出力なしの金融カーネルを作成する。
    #[inline]
    pub fn create(config: FinanceConfig, feed: F, exec: E, strategy: S) -> Result<Self, i32> {
        let kernel_cfg = config.validate()?;
        Ok(Self {
            inner: Kernel::create(kernel_cfg, feed, exec, strategy)?,
            price_scale_exp: config.price_scale_exp,
            qty_scale_exp: config.qty_scale_exp,
        })
    }

    /// 複数フィード・トレース出力なしの金融カーネルを作成する。
    #[inline]
    pub fn create_multi(
        config: FinanceConfig,
        feeds: Vec<F>,
        exec: E,
        strategy: S,
    ) -> Result<Self, i32> {
        let kernel_cfg = config.validate()?;
        Ok(Self {
            inner: Kernel::create_multi(kernel_cfg, feeds, exec, strategy)?,
            price_scale_exp: config.price_scale_exp,
            qty_scale_exp: config.qty_scale_exp,
        })
    }
}

impl<F, E, S, T> MarketKernel<F, E, S, T>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
    T: TraceSink,
{
    /// 単一フィード・`TraceSink` 付きの金融カーネルを作成する。
    #[inline]
    pub fn create_with_trace(
        config: FinanceConfig,
        feed: F,
        exec: E,
        strategy: S,
        trace: T,
    ) -> Result<Self, i32> {
        let kernel_cfg = config.validate()?;
        Ok(Self {
            inner: Kernel::create_with_trace(kernel_cfg, feed, exec, strategy, trace)?,
            price_scale_exp: config.price_scale_exp,
            qty_scale_exp: config.qty_scale_exp,
        })
    }

    /// 複数フィード・`TraceSink` 付きの金融カーネルを作成する。
    #[inline]
    pub fn create_multi_with_trace(
        config: FinanceConfig,
        feeds: Vec<F>,
        exec: E,
        strategy: S,
        trace: T,
    ) -> Result<Self, i32> {
        let kernel_cfg = config.validate()?;
        Ok(Self {
            inner: Kernel::create_multi_with_trace(kernel_cfg, feeds, exec, strategy, trace)?,
            price_scale_exp: config.price_scale_exp,
            qty_scale_exp: config.qty_scale_exp,
        })
    }

    #[inline]
    pub fn price_scale_exp(&self) -> i32 {
        self.price_scale_exp
    }

    #[inline]
    pub fn qty_scale_exp(&self) -> i32 {
        self.qty_scale_exp
    }

    #[inline]
    pub fn state(&self) -> HandleState {
        self.inner.state()
    }

    #[inline]
    pub fn step(&self) -> StepResult {
        self.inner.step()
    }

    #[inline]
    pub fn run(&self, limit: RunLimit) -> StepResult {
        self.inner.run(limit)
    }

    #[inline]
    pub fn capture(&self, port: &mut impl SnapshotPort) -> i32 {
        self.inner.capture(port)
    }

    #[inline]
    pub fn restore(&self, blob: &[u8]) -> i32 {
        self.inner.restore(blob)
    }

    #[inline]
    pub fn state_digest(&self) -> Result<[u8; 32], i32> {
        self.inner.state_digest()
    }

    #[inline]
    pub fn init_strategy_arena(&self, offset: u64, bytes: &[u8]) -> i32 {
        self.inner.init_strategy_arena(offset, bytes)
    }

    #[inline]
    pub fn read_strategy_arena(&self, offset: u64, out: &mut [u8]) -> i32 {
        self.inner.read_strategy_arena(offset, out)
    }

    #[inline]
    pub fn kernel(&self) -> &Kernel<F, E, S, T> {
        &self.inner
    }

    #[inline]
    pub fn into_inner(self) -> Kernel<F, E, S, T> {
        self.inner
    }
}
