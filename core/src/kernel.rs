//! カーネルのハンドルと、ステップの手順（EK-DD-001 2.2節、3.1節、3.2節）。

use alloc::vec;
use alloc::vec::Vec;
use core::cell::RefCell;

use crate::canonical::{
    CanonicalInputs, CanonicalMode, CanonicalScratch, write_canonical_sections,
};
use crate::config::KernelConfig;
use crate::event::{
    ACTION_PAYLOAD_OFFSET, ACTION_STREAM_ID, EventHeader, EventRecord, event_type, flags,
    should_notify_strategy,
};
use crate::hash::{sha256, xxh3_64};
use crate::history::{HistoryRing, HistoryView};
use crate::merge::MergeQueue;
use crate::ports::{
    EnvironmentPort, EventFeedPort, NoTraceSink, PortError, SnapshotPort, Strategy, TraceSink,
};
use crate::prng::Prng;
use crate::queue::ActionQueue;
use crate::snapshot::{
    SNAPSHOT_HEADER_SIZE, feed_token_at, parse_and_validate, read_event_header,
    write_snapshot_header,
};
use crate::status::*;
use crate::trace::{TRACE_FLAG_HASH_PRESENT, TraceHeader, TraceRecord};
use crate::util::copy_bytes;

/// 最初のイベントを処理するまでの論理時刻（`i64` の最小値）。
pub const CLOCK_UNSET_NS: i64 = i64::MIN;

/// ハンドルの状態（EK-DD-001 3.2節）。`Running` は、ステップの実行中に外から観測したときだけ返る。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandleState {
    /// 操作を受け付ける。
    Ready,
    /// ステップの実行中（戦略のコールバック中）。
    Running,
    /// 入力が尽きた。
    Finished,
    /// 致命的エラーの後。
    Poisoned,
}

/// `step` と `run` の結果（EK-DD-001 2.4節）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepResult {
    /// 終了コード。
    pub status: i32,
    /// 戦略またはポートが返した詳細コード。ない場合は0。
    pub detail: i32,
    /// 処理済みイベントの累計。
    pub processed_event_count: u64,
    /// 現在の論理時刻。
    pub now_ns: i64,
}

/// `run` の停止条件（EK-DD-001 2.3節 F-003）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunLimit {
    /// 処理するイベント数の上限。0は無制限。
    pub max_events: u64,
}

/// 戦略が提出するアクション（EK-DD-001 2.3節 F-004）。
#[derive(Clone, Copy, Debug)]
pub struct Action<'a> {
    /// 戦略と `ExecutionPort` の間で決める値。`core` は解釈しない。
    pub action_kind: u16,
    /// 到達までの遅延。1以上。
    pub latency_ns: i64,
    /// `ExecutionPort` が解釈するバイト列。`payload_record_size - 8` バイト以下。不足分は0で埋める。
    pub payload: &'a [u8],
}

/// 戦略へ渡す `Context`（EK-DD-001 2.3節 F-010）。コールバック中だけ有効。
pub struct Context<'a> {
    now_ns: i64,
    processed_event_count: u64,
    history: HistoryView<'a>,
    strategy_arena: &'a mut [u8],
    rng: &'a mut Prng,
    queue: &'a mut ActionQueue,
    next_action_sequence_id: &'a mut u64,
}

impl Context<'_> {
    /// 現在の論理時刻。
    pub fn now_ns(&self) -> i64 {
        self.now_ns
    }

    /// 評価時点の累計処理イベント数（現在処理中のイベントを含む）。
    pub fn processed_event_count(&self) -> u64 {
        self.processed_event_count
    }

    /// 履歴ウィンドウ。市場イベントの通知では、今のイベントを含む。
    pub fn history(&self) -> HistoryView<'_> {
        self.history
    }

    /// `StrategyArena` の書き込み可能ビュー。
    pub fn strategy_arena(&mut self) -> &mut [u8] {
        self.strategy_arena
    }

    /// 決定論 PRNG。戦略は、これ以外の乱数源を使わない（EK-DD-001 2.6節）。
    pub fn rng(&mut self) -> &mut Prng {
        self.rng
    }

    /// アクションを提出する（F-004）。失敗しても、状態を変更しない。
    pub fn submit_action(&mut self, action: &Action<'_>) -> i32 {
        if action.latency_ns < 1 {
            return ERR_INVALID_ARGUMENT;
        }
        let Some(timestamp_ns) = self.now_ns.checked_add(action.latency_ns) else {
            return ERR_INVALID_ARGUMENT;
        };
        let capacity = self
            .queue
            .record_size()
            .saturating_sub(ACTION_PAYLOAD_OFFSET);
        if action.payload.len() > capacity {
            return ERR_INVALID_ARGUMENT;
        }
        if self.queue.is_full() {
            return ERR_QUEUE_FULL;
        }
        let header = EventHeader {
            timestamp_ns,
            sequence_id: *self.next_action_sequence_id,
            stream_id: ACTION_STREAM_ID,
            event_type: event_type::ACTION_ARRIVAL,
            flags: 0,
            payload_idx: 0,
        };
        let kind = action.action_kind.to_le_bytes();
        let pushed = self.queue.push_with(header, |payload| {
            payload.fill(0);
            if let Some(head) = payload.get_mut(..kind.len()) {
                head.copy_from_slice(&kind);
            }
            if let Some(body) = payload.get_mut(ACTION_PAYLOAD_OFFSET..) {
                copy_bytes(body, action.payload);
            }
        });
        if !pushed {
            return ERR_QUEUE_FULL;
        }
        *self.next_action_sequence_id += 1;
        OK
    }
}

/// カーネルのハンドル（BD の C-009）。本体を `RefCell` で包み、再入を検出する（EK-DD-001 3.2節）。
pub struct Kernel<F, E, S, T = NoTraceSink> {
    inner: RefCell<Inner<F, E, S, T>>,
}

struct Inner<F, E, S, T> {
    config: KernelConfig,
    state: HandleState,
    now_ns: i64,
    processed_event_count: u64,
    next_action_sequence_id: u64,
    rng: Prng,
    last_event_flags: u16,
    feeds: Vec<F>,
    exec: E,
    strategy: S,
    trace: T,
    merge: MergeQueue,
    current_header: EventHeader,
    current_payload: Vec<u8>,
    result_header: EventHeader,
    result_payload: Vec<u8>,
    queue: ActionQueue,
    history: HistoryRing,
    arena: Vec<u8>,
    canonical_buf: Vec<u8>,
    action_sort_scratch: Vec<usize>,
    feed_token_scratch: Vec<u8>,
    exec_state_scratch: Vec<u8>,
    batch_headers: Vec<EventHeader>,
    batch_payloads: Vec<u8>,
    batch_traces: Vec<(EventHeader, bool)>,
}

/// ステップの中の失敗。`(終了コード, 詳細コード)`。
type Failure = (i32, i32);

fn port_failure(error: PortError) -> Failure {
    (ERR_PORT_FAILURE, error.0)
}

impl<F, E, S> Kernel<F, E, S, NoTraceSink>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
{
    /// 単一外部フィード・トレース出力なしのカーネルを作成する（F-001）。
    /// `config.trace_enabled` が true の場合は `ERR_INVALID_ARGUMENT` を返す。
    pub fn create(config: KernelConfig, feed: F, exec: E, strategy: S) -> Result<Self, i32> {
        Kernel::create_multi_with_trace(config, vec![feed], exec, strategy, NoTraceSink)
    }

    /// 複数外部フィード・トレース出力なしのカーネルを作成する（F-001）。
    pub fn create_multi(
        config: KernelConfig,
        feeds: Vec<F>,
        exec: E,
        strategy: S,
    ) -> Result<Self, i32> {
        Kernel::create_multi_with_trace(config, feeds, exec, strategy, NoTraceSink)
    }
}

impl<F, E, S, T> Kernel<F, E, S, T>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
    T: TraceSink,
{
    /// 単一外部フィード・`TraceSink` 付きのカーネルを作成する（F-001）。
    pub fn create_with_trace(
        config: KernelConfig,
        feed: F,
        exec: E,
        strategy: S,
        trace: T,
    ) -> Result<Self, i32> {
        Self::create_multi_with_trace(config, vec![feed], exec, strategy, trace)
    }

    /// 複数外部フィード・`TraceSink` 付きのカーネルを作成する（F-001）。
    /// 登録順が `stream_id`（`0..stream_count - 1`）になる。確保は、この関数に限る。
    pub fn create_multi_with_trace(
        config: KernelConfig,
        mut feeds: Vec<F>,
        exec: E,
        strategy: S,
        mut trace: T,
    ) -> Result<Self, i32> {
        let stream_count = u32::try_from(feeds.len()).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        config.validate(stream_count, trace.is_present())?;

        let stream_count_usize = feeds.len();
        let payload_len =
            usize::try_from(config.payload_record_size).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let queue_len =
            usize::try_from(config.action_queue_capacity).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let history_len =
            usize::try_from(config.history_ring_len).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let arena_len = usize::try_from(config.arena_size).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let snapshot_len = config
            .max_snapshot_bytes(stream_count)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(ERR_CAPACITY_EXCEEDED)?;
        let feed_token_len =
            usize::try_from(config.feed_token_max_bytes).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let exec_state_len =
            usize::try_from(config.env_state_max_bytes).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let batch_len =
            usize::try_from(config.strategy_batch_size).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
        let batch_payload_bytes = batch_len
            .checked_mul(payload_len)
            .ok_or(ERR_CAPACITY_EXCEEDED)?;

        let mut merge =
            MergeQueue::new(stream_count_usize, payload_len).ok_or(ERR_CAPACITY_EXCEEDED)?;
        let queue = ActionQueue::new(queue_len, payload_len).ok_or(ERR_CAPACITY_EXCEEDED)?;
        let history = HistoryRing::new(history_len, payload_len).ok_or(ERR_CAPACITY_EXCEEDED)?;

        for (feed_idx, feed) in feeds.iter_mut().enumerate() {
            let expected_stream_id = u32::try_from(feed_idx).map_err(|_| ERR_CAPACITY_EXCEEDED)?;
            let Some((header, payload)) = merge.slot_mut(feed_idx) else {
                return Err(ERR_PANIC);
            };
            let present =
                intake(feed, expected_stream_id, header, payload).map_err(|(code, _)| code)?;
            merge.set_initial_present(feed_idx, present);
        }

        if config.trace_enabled {
            trace
                .write_header(&TraceHeader::new(config.hash_interval))
                .map_err(|_| ERR_PORT_FAILURE)?;
        }

        Ok(Self {
            inner: RefCell::new(Inner {
                config,
                state: HandleState::Ready,
                now_ns: CLOCK_UNSET_NS,
                processed_event_count: 0,
                next_action_sequence_id: 0,
                rng: Prng::from_seed(config.prng_seed),
                last_event_flags: 0,
                feeds,
                exec,
                strategy,
                trace,
                merge,
                current_header: EventHeader::default(),
                current_payload: vec![0; payload_len],
                result_header: EventHeader::default(),
                result_payload: vec![0; payload_len],
                queue,
                history,
                arena: vec![0; arena_len],
                canonical_buf: vec![0; snapshot_len],
                action_sort_scratch: vec![0; queue_len],
                feed_token_scratch: vec![0; feed_token_len],
                exec_state_scratch: vec![0; exec_state_len],
                batch_headers: vec![EventHeader::default(); batch_len],
                batch_payloads: vec![0; batch_payload_bytes],
                batch_traces: vec![(EventHeader::default(), false); batch_len],
            }),
        })
    }

    /// 次の1イベントを処理する（F-002）。
    pub fn step(&self) -> StepResult {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => inner.step(),
            Err(_) => reentrant(),
        }
    }

    /// 停止条件が成立するまで `step`（またはバッチ単位実行）を繰り返す（F-003）。
    pub fn run(&self, limit: RunLimit) -> StepResult {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => inner.run(limit),
            Err(_) => reentrant(),
        }
    }

    /// 最大 1 バッチ分（または `max_events` まで）のイベントを進める（#43 境界向け）。
    /// `strategy_batch_size == 1` のときは 1 イベント処理と等価。
    pub fn run_one_batch(&self, max_events: u64) -> StepResult {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => inner.run_one_batch(max_events),
            Err(_) => reentrant(),
        }
    }

    /// これまでに処理したイベント数を返す。ステップ実行中は `ERR_REENTRANT`。
    pub fn processed_event_count(&self) -> Result<u64, i32> {
        let inner = self.inner.try_borrow().map_err(|_| ERR_REENTRANT)?;
        Ok(inner.processed_event_count)
    }

    /// 戦略領域へ初期値を書き込む（F-011）。最初のステップより前に限る。
    ///
    /// `offset` は `StrategyArena` の先頭からの位置で、8の倍数。失敗しても状態を変更しない。
    pub fn init_strategy_arena(&self, offset: u64, bytes: &[u8]) -> i32 {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => inner.init_strategy_arena(offset, bytes),
            Err(_) => ERR_REENTRANT,
        }
    }

    /// 戦略領域の内容を、呼び出し側のバッファへコピーする（F-012）。`out.len()` バイトを読む。
    pub fn read_strategy_arena(&self, offset: u64, out: &mut [u8]) -> i32 {
        match self.inner.try_borrow() {
            Ok(inner) => inner.read_strategy_arena(offset, out),
            Err(_) => ERR_REENTRANT,
        }
    }

    /// 現在の状態をスナップショット（EK-DS-001 2.2/2.3節）として `SnapshotPort` へ保存する（F-005）。
    ///
    /// どの失敗でもカーネルの状態を変更しない。
    pub fn capture(&self, port: &mut impl SnapshotPort) -> i32 {
        let Ok(mut inner) = self.inner.try_borrow_mut() else {
            return ERR_REENTRANT;
        };
        inner.capture(port)
    }

    /// スナップショットのバイト列から状態を復元する（F-006、EK-DD-001 3.3節）。
    ///
    /// 検証フェーズの失敗では状態を変更せず、適用フェーズの失敗では `Poisoned` に遷移する。
    /// `Poisoned` からの復元が成功した場合は `Ready` に戻る。
    pub fn restore(&self, blob: &[u8]) -> i32 {
        let Ok(mut inner) = self.inner.try_borrow_mut() else {
            return ERR_REENTRANT;
        };
        inner.restore(blob)
    }

    /// 保存を伴わずに、現在の全セクション正準バイト列（EK-DS-001 2.5節）の SHA-256 を計算する。
    /// `seekable` でないフィードがあっても計算できる。
    pub fn state_digest(&self) -> Result<[u8; 32], i32> {
        let mut inner = self.inner.try_borrow_mut().map_err(|_| ERR_REENTRANT)?;
        if inner.state == HandleState::Poisoned {
            return Err(ERR_POISONED);
        }
        let len = inner
            .build_canonical(CanonicalMode::FullDigest, 0)
            .map_err(|(code, _)| code)?;
        let bytes = inner.canonical_buf.get(..len).ok_or(ERR_PANIC)?;
        Ok(sha256(bytes))
    }

    /// 現在の正準セクション列を `out` へコピーし、書き込んだバイト数を返す。
    /// `include_config_and_history` が false の場合、ステップハッシュ対象（セクション 2,3,4,5,6,8,9）を書く。
    pub fn write_canonical_state(
        &self,
        include_config_and_history: bool,
        out: &mut [u8],
    ) -> Result<usize, i32> {
        let mut inner = self.inner.try_borrow_mut().map_err(|_| ERR_REENTRANT)?;
        if inner.state == HandleState::Poisoned {
            return Err(ERR_POISONED);
        }
        let mode = if include_config_and_history {
            CanonicalMode::FullDigest
        } else {
            CanonicalMode::StepHash
        };
        let len = inner.build_canonical(mode, 0).map_err(|(code, _)| code)?;
        let Some(src) = inner.canonical_buf.get(..len) else {
            return Err(ERR_PANIC);
        };
        let Some(dst) = out.get_mut(..len) else {
            return Err(ERR_INVALID_ARGUMENT);
        };
        dst.copy_from_slice(src);
        Ok(len)
    }

    /// ハンドルの状態。ステップの実行中に呼ばれた場合は `Running`。
    pub fn state(&self) -> HandleState {
        self.inner
            .try_borrow()
            .map_or(HandleState::Running, |inner| inner.state)
    }

    /// 境界層でパニックを捕捉した場合などに、ハンドルを `Poisoned` 状態へ遷移させる（ADR-003 5.1-9）。
    ///
    /// コールバック実行中（再入状態）に呼ばれた場合は `ERR_REENTRANT` を返し状態を変更しない。
    pub fn poison(&self) -> i32 {
        let Ok(mut inner) = self.inner.try_borrow_mut() else {
            return ERR_REENTRANT;
        };
        inner.state = HandleState::Poisoned;
        OK
    }

    /// 先頭フィード、約定ポート、戦略を読み取る。ステップの実行中は `ERR_REENTRANT`。
    pub fn inspect<R>(&self, read: impl FnOnce(&F, &E, &S) -> R) -> Result<R, i32> {
        let inner = self.inner.try_borrow().map_err(|_| ERR_REENTRANT)?;
        let Some(first_feed) = inner.feeds.first() else {
            return Err(ERR_PANIC);
        };
        Ok(read(first_feed, &inner.exec, &inner.strategy))
    }

    /// 全外部フィード、約定ポート、戦略を読み取る。ステップの実行中は `ERR_REENTRANT`。
    pub fn inspect_feeds<R>(&self, read: impl FnOnce(&[F], &E, &S) -> R) -> Result<R, i32> {
        let inner = self.inner.try_borrow().map_err(|_| ERR_REENTRANT)?;
        Ok(read(&inner.feeds, &inner.exec, &inner.strategy))
    }

    /// トレース出力先を読み取る。ステップの実行中は `ERR_REENTRANT`。
    pub fn inspect_trace<R>(&self, read: impl FnOnce(&T) -> R) -> Result<R, i32> {
        let inner = self.inner.try_borrow().map_err(|_| ERR_REENTRANT)?;
        Ok(read(&inner.trace))
    }

    /// 設定。ステップの実行中は `ERR_REENTRANT`。
    pub fn config(&self) -> Result<KernelConfig, i32> {
        let inner = self.inner.try_borrow().map_err(|_| ERR_REENTRANT)?;
        Ok(inner.config)
    }

    /// ハンドルを破棄し、先頭フィード・約定ポート・戦略を返す（F-007）。
    pub fn destroy(self) -> (F, E, S) {
        let mut inner = self.inner.into_inner();
        let first = inner.feeds.swap_remove(0);
        (first, inner.exec, inner.strategy)
    }

    /// ハンドルを破棄し、全フィード・約定ポート・戦略を返す（F-007）。
    pub fn destroy_multi(self) -> (Vec<F>, E, S) {
        let inner = self.inner.into_inner();
        (inner.feeds, inner.exec, inner.strategy)
    }

    /// ハンドルを破棄し、先頭フィード・約定ポート・戦略・トレース出力先を返す（F-007）。
    pub fn destroy_with_trace(self) -> (F, E, S, T) {
        let mut inner = self.inner.into_inner();
        let first = inner.feeds.swap_remove(0);
        (first, inner.exec, inner.strategy, inner.trace)
    }

    /// ハンドルを破棄し、全フィード・約定ポート・戦略・トレース出力先を返す（F-007）。
    pub fn destroy_multi_with_trace(self) -> (Vec<F>, E, S, T) {
        let inner = self.inner.into_inner();
        (inner.feeds, inner.exec, inner.strategy, inner.trace)
    }
}

fn reentrant() -> StepResult {
    StepResult {
        status: ERR_REENTRANT,
        detail: 0,
        processed_event_count: 0,
        now_ns: 0,
    }
}

/// 外部フィードから次のイベントを取り込む。`Ok(false)` は終端。
fn intake<F: EventFeedPort>(
    feed: &mut F,
    expected_stream_id: u32,
    header: &mut EventHeader,
    payload: &mut [u8],
) -> Result<bool, Failure> {
    let Some(timestamp_ns) = feed.peek_next_timestamp().map_err(port_failure)? else {
        return Ok(false);
    };
    payload.fill(0);
    feed.pop_next(header, payload).map_err(port_failure)?;
    // DD に定めのない検査（縦切り計画 H4 の記録を参照）。
    if header.timestamp_ns != timestamp_ns
        || header.stream_id != expected_stream_id
        || !event_type::is_observation(header.event_type)
    {
        return Err((ERR_PORT_FAILURE, 0));
    }
    header.payload_idx = 0;
    Ok(true)
}

/// スナップショットセクション内の1イベント（ヘッダ+ペイロード）を読み出す。
fn decode_snapshot_record(
    section: &[u8],
    offset: usize,
    record_size: usize,
) -> Option<(EventHeader, &[u8])> {
    let end = offset.checked_add(record_size)?;
    let rec = section.get(offset..end)?;
    let header = read_event_header(rec).ok()?;
    let payload = rec.get(EventHeader::SIZE..record_size)?;
    Some((header, payload))
}

/// スナップショットリスト先頭の8バイト長（u64 LE）を読み出す。
fn decode_section_count(section: &[u8]) -> Option<usize> {
    let bytes: [u8; 8] = section.get(0..8)?.try_into().ok()?;
    usize::try_from(u64::from_le_bytes(bytes)).ok()
}

impl<F, E, S, T> Inner<F, E, S, T>
where
    F: EventFeedPort,
    E: EnvironmentPort,
    S: Strategy,
    T: TraceSink,
{
    fn result(&self, status: i32, detail: i32) -> StepResult {
        StepResult {
            status,
            detail,
            processed_event_count: self.processed_event_count,
            now_ns: self.now_ns,
        }
    }

    fn build_canonical(&mut self, mode: CanonicalMode, offset: usize) -> Result<usize, Failure> {
        let Inner {
            config,
            now_ns,
            processed_event_count,
            next_action_sequence_id,
            rng,
            feeds,
            exec,
            merge,
            queue,
            history,
            arena,
            canonical_buf,
            action_sort_scratch,
            feed_token_scratch,
            exec_state_scratch,
            ..
        } = self;
        let Some(buf) = canonical_buf.get_mut(offset..) else {
            return Err((ERR_PANIC, 0));
        };
        let inputs = CanonicalInputs {
            config,
            now_ns: *now_ns,
            processed_event_count: *processed_event_count,
            next_action_sequence_id: *next_action_sequence_id,
            rng,
            arena,
            merge,
            queue,
            history,
            feeds,
            exec,
        };
        let mut scratch = CanonicalScratch {
            buf,
            action_sort: action_sort_scratch,
            feed_token: feed_token_scratch,
            exec_state: exec_state_scratch,
        };
        write_canonical_sections(&inputs, mode, &mut scratch)
    }

    fn capture(&mut self, port: &mut impl SnapshotPort) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Running => return ERR_REENTRANT,
            HandleState::Ready | HandleState::Finished => {}
        }
        let body_len =
            match self.build_canonical(CanonicalMode::SnapshotCapture, SNAPSHOT_HEADER_SIZE) {
                Ok(len) => len,
                Err((code, _)) => return code,
            };
        let body_end = SNAPSHOT_HEADER_SIZE + body_len;
        let Some(body) = self.canonical_buf.get(SNAPSHOT_HEADER_SIZE..body_end) else {
            return ERR_PANIC;
        };
        let body_sha = sha256(body);
        if !write_snapshot_header(&mut self.canonical_buf, body_len, &body_sha) {
            return ERR_PANIC;
        }
        let Some(blob) = self.canonical_buf.get(..body_end) else {
            return ERR_PANIC;
        };
        match port.store(blob, self.now_ns, self.processed_event_count) {
            Ok(()) => OK,
            Err(_) => ERR_SNAPSHOT_IO,
        }
    }

    fn restore(&mut self, blob: &[u8]) -> i32 {
        if self.state == HandleState::Running {
            return ERR_REENTRANT;
        }
        let Ok(stream_count) = u32::try_from(self.feeds.len()) else {
            return ERR_PANIC;
        };
        // 検証フェーズ（状態を変更しない）。
        let parsed = match parse_and_validate(blob, &self.config, stream_count) {
            Ok(p) => p,
            Err(code) => return code,
        };
        if self.arena.len() != parsed.state_arena.len() {
            return ERR_SNAPSHOT_MISMATCH;
        }
        for (feed_idx, feed) in self.feeds.iter().enumerate() {
            let Ok(token) = feed_token_at(parsed.feed_states, feed_idx) else {
                return ERR_SNAPSHOT_INVALID;
            };
            if feed.validate_position(token).is_err() {
                return ERR_SNAPSHOT_MISMATCH;
            }
        }
        if self.exec.validate_state(parsed.exec_state).is_err() {
            return ERR_SNAPSHOT_MISMATCH;
        }

        // 適用フェーズ（以後の失敗はロールバック不能のため Poisoned に遷移する）。
        for (feed_idx, feed) in self.feeds.iter_mut().enumerate() {
            let Ok(token) = feed_token_at(parsed.feed_states, feed_idx) else {
                self.state = HandleState::Poisoned;
                return ERR_PORT_FAILURE;
            };
            if feed.seek(token).is_err() {
                self.state = HandleState::Poisoned;
                return ERR_PORT_FAILURE;
            }
        }
        if self.exec.restore_state(parsed.exec_state).is_err() {
            self.state = HandleState::Poisoned;
            return ERR_PORT_FAILURE;
        }

        self.now_ns = parsed.now_ns;
        self.processed_event_count = parsed.processed_event_count;
        self.next_action_sequence_id = parsed.next_action_sequence_id;
        self.last_event_flags = 0;
        self.rng = Prng::from_state(parsed.prng_state);
        self.arena.copy_from_slice(parsed.state_arena);

        let payload_len = usize::try_from(self.config.payload_record_size).unwrap_or(0);
        let record_size = EventHeader::SIZE + payload_len;

        if !self.apply_restore_sections(
            parsed.merge_heads,
            parsed.action_queue,
            parsed.history_ring,
            record_size,
        ) {
            self.state = HandleState::Poisoned;
            return ERR_PANIC;
        }

        self.state = HandleState::Ready;
        OK
    }

    /// 検証済みセクションから `MERGE_HEADS`・`ACTION_QUEUE`・`HISTORY_RING` を適用する。
    fn apply_restore_sections(
        &mut self,
        merge_heads: &[u8],
        action_queue: &[u8],
        history_ring: &[u8],
        record_size: usize,
    ) -> bool {
        self.merge.clear();
        let mut pos = 0usize;
        for feed_idx in 0..self.feeds.len() {
            let present = merge_heads.get(pos).copied().unwrap_or(0);
            pos += 8;
            if present == 1 {
                let Some((header, payload)) = decode_snapshot_record(merge_heads, pos, record_size)
                else {
                    return false;
                };
                let Some((dst_header, dst_payload)) = self.merge.slot_mut(feed_idx) else {
                    return false;
                };
                *dst_header = header;
                copy_bytes(dst_payload, payload);
                self.merge.set_initial_present(feed_idx, true);
                pos += record_size;
            } else {
                self.merge.set_initial_present(feed_idx, false);
            }
        }

        self.queue.clear();
        let Some(action_count) = decode_section_count(action_queue) else {
            return false;
        };
        for i in 0..action_count {
            let Some((header, payload)) =
                decode_snapshot_record(action_queue, 8 + i * record_size, record_size)
            else {
                return false;
            };
            if !self.queue.push_with(header, |dst| copy_bytes(dst, payload)) {
                return false;
            }
        }

        self.history.clear();
        let Some(history_count) = decode_section_count(history_ring) else {
            return false;
        };
        for i in 0..history_count {
            let Some((header, payload)) =
                decode_snapshot_record(history_ring, 8 + i * record_size, record_size)
            else {
                return false;
            };
            self.history.push(header, payload);
        }
        true
    }

    /// `StrategyArena` の内側の範囲を、`arena` 全体の添字の範囲にする。範囲外なら `None`。
    fn arena_range(&self, offset: u64, len: usize) -> Option<core::ops::Range<usize>> {
        if !offset.is_multiple_of(8) {
            return None;
        }
        let end = offset.checked_add(u64::try_from(len).ok()?)?;
        if end > self.config.strategy_arena_size {
            return None;
        }
        let base = self.config.strategy_arena_offset;
        let start = usize::try_from(base.checked_add(offset)?).ok()?;
        let end = usize::try_from(base.checked_add(end)?).ok()?;
        Some(start..end)
    }

    fn init_strategy_arena(&mut self, offset: u64, bytes: &[u8]) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Ready if self.processed_event_count == 0 => {}
            _ => return ERR_INVALID_ARGUMENT,
        }
        let Some(range) = self.arena_range(offset, bytes.len()) else {
            return ERR_INVALID_ARGUMENT;
        };
        match self.arena.get_mut(range) {
            Some(target) => {
                target.copy_from_slice(bytes);
                OK
            }
            None => ERR_INVALID_ARGUMENT,
        }
    }

    fn read_strategy_arena(&self, offset: u64, out: &mut [u8]) -> i32 {
        match self.state {
            HandleState::Poisoned => return ERR_POISONED,
            HandleState::Ready | HandleState::Finished => {}
            HandleState::Running => return ERR_REENTRANT,
        }
        let Some(range) = self.arena_range(offset, out.len()) else {
            return ERR_INVALID_ARGUMENT;
        };
        match self.arena.get(range) {
            Some(source) => {
                out.copy_from_slice(source);
                OK
            }
            None => ERR_INVALID_ARGUMENT,
        }
    }

    fn poison(&mut self, (status, detail): Failure) -> StepResult {
        self.state = HandleState::Poisoned;
        self.result(status, detail)
    }

    fn peek_next_source(&self) -> Result<Option<(Option<usize>, EventHeader)>, Failure> {
        let chosen_feed = match (self.merge.peek(), self.queue.peek_header()) {
            (None, None) => return Ok(None),
            (Some((feed_idx, _)), None) => Some(feed_idx),
            (None, Some(_)) => None,
            (Some((feed_idx, feed_head)), Some(queued)) => {
                if feed_head.order_key() <= queued.order_key() {
                    Some(feed_idx)
                } else {
                    None
                }
            }
        };
        let header = match chosen_feed {
            Some(feed_idx) => match self.merge.head_entry(feed_idx) {
                Some((_, header, _)) => header,
                None => return Err((ERR_PANIC, 0)),
            },
            None => *self.queue.peek_header().ok_or((ERR_PANIC, 0))?,
        };
        Ok(Some((chosen_feed, header)))
    }

    fn emit_trace_record(
        &mut self,
        header: EventHeader,
        hash_present: bool,
    ) -> Result<(), Failure> {
        if !self.config.trace_enabled {
            return Ok(());
        }
        let state_hash = if hash_present {
            let len = self.build_canonical(CanonicalMode::StepHash, 0)?;
            let Some(bytes) = self.canonical_buf.get(..len) else {
                return Err((ERR_PANIC, 0));
            };
            xxh3_64(bytes)
        } else {
            0
        };
        let record = TraceRecord {
            timestamp_ns: header.timestamp_ns,
            sequence_id: header.sequence_id,
            stream_id: header.stream_id,
            event_type: header.event_type,
            event_flags: header.flags,
            state_hash,
            trace_flags: if hash_present {
                TRACE_FLAG_HASH_PRESENT
            } else {
                0
            },
            reserved: [0; 6],
        };
        self.trace.write(&record).map_err(port_failure)
    }

    fn run(&mut self, limit: RunLimit) -> StepResult {
        let mut processed: u64 = 0;
        loop {
            let remaining = if limit.max_events == 0 {
                0
            } else {
                let rem = limit.max_events.saturating_sub(processed);
                if rem == 0 {
                    return self.result(RUN_LIMIT_REACHED, 0);
                }
                rem
            };
            let before = self.processed_event_count;
            let result = self.run_one_batch(remaining);
            processed = processed.saturating_add(self.processed_event_count.saturating_sub(before));
            if result.status != OK {
                return result;
            }
            if limit.max_events != 0 && processed >= limit.max_events {
                return self.result(RUN_LIMIT_REACHED, 0);
            }
        }
    }

    /// 1 バッチ分（`strategy_batch_size == 1` 時は 1 イベント）を処理する。
    fn run_one_batch(&mut self, max_events: u64) -> StepResult {
        if self.config.strategy_batch_size <= 1 {
            let res = self.step();
            if res.status == OK && (self.last_event_flags & flags::SNAPSHOT_TRIGGER != 0) {
                return self.result(RUN_SNAPSHOT_REQUESTED, 0);
            }
            return res;
        }
        match self.state {
            HandleState::Poisoned => return self.result(ERR_POISONED, 0),
            HandleState::Finished => return self.result(STEP_FINISHED, 0),
            HandleState::Ready | HandleState::Running => {}
        }

        let batch_cap = usize::try_from(self.config.strategy_batch_size).unwrap_or(1);
        let payload_len = usize::try_from(self.config.payload_record_size).unwrap_or(64);
        let mask = self.config.strategy_event_mask;
        let hash_interval = self.config.hash_interval;
        let trace_enabled = self.config.trace_enabled;

        let mut batch_len: usize = 0;
        let mut events_in_turn: u64 = 0;

        loop {
            if max_events != 0 && events_in_turn >= max_events {
                if batch_len > 0
                    && let Err(failure) = self.flush_batch(batch_len, payload_len)
                {
                    return self.poison(failure);
                }
                return self.result(RUN_LIMIT_REACHED, 0);
            }

            let next = match self.peek_next_source() {
                Ok(n) => n,
                Err(failure) => return self.poison(failure),
            };
            let Some((chosen_feed, header)) = next else {
                if batch_len > 0 {
                    if let Err(failure) = self.flush_batch(batch_len, payload_len) {
                        return self.poison(failure);
                    }
                    return self.result(OK, 0);
                }
                self.state = HandleState::Finished;
                return self.result(STEP_FINISHED, 0);
            };

            let kind = header.event_type;
            let subscribed = should_notify_strategy(mask, kind);
            if batch_len > 0 && (kind == event_type::ACTION_ARRIVAL || !subscribed) {
                if let Err(failure) = self.flush_batch(batch_len, payload_len) {
                    return self.poison(failure);
                }
                return self.result(OK, 0);
            }

            // 対象イベントをキューから取り出し、時刻・ポート・履歴を処理する。
            if chosen_feed.is_none()
                && !self
                    .queue
                    .pop_into(&mut self.current_header, &mut self.current_payload)
            {
                return self.poison((ERR_PANIC, 0));
            }
            if header.timestamp_ns < self.now_ns {
                return self.poison((ERR_CAUSALITY_VIOLATION, 0));
            }
            self.now_ns = header.timestamp_ns;
            self.last_event_flags = header.flags;

            // バッチ用バッファへ先にペイロードを退避する（手順5/8前に安全に保持）。
            if subscribed {
                let start = batch_len.saturating_mul(payload_len);
                let end = start.saturating_add(payload_len);
                let src: &[u8] = match chosen_feed {
                    Some(feed_idx) => self.merge.head_payload(feed_idx),
                    None => &self.current_payload,
                };
                if let (Some(h_slot), Some(p_dst)) = (
                    self.batch_headers.get_mut(batch_len),
                    self.batch_payloads.get_mut(start..end),
                ) {
                    *h_slot = header;
                    copy_bytes(p_dst, src);
                } else {
                    return self.poison((ERR_PANIC, 0));
                }
            }

            if let Err(failure) = self.dispatch_port_and_history(chosen_feed, header) {
                return self.poison(failure);
            }
            self.processed_event_count += 1;
            events_in_turn += 1;

            if let Some(feed_idx) = chosen_feed
                && let Err(failure) = self.refill(feed_idx, header)
            {
                return self.poison(failure);
            }

            let hash_present = trace_enabled
                && hash_interval != 0
                && self.processed_event_count.is_multiple_of(hash_interval);

            if !subscribed {
                if let Err(failure) = self.emit_trace_record(header, hash_present) {
                    return self.poison(failure);
                }
                if (header.flags & flags::SNAPSHOT_TRIGGER) != 0 {
                    return self.result(RUN_SNAPSHOT_REQUESTED, 0);
                }
                continue;
            }

            if let Some(t_slot) = self.batch_traces.get_mut(batch_len) {
                *t_slot = (header, hash_present);
            } else {
                return self.poison((ERR_PANIC, 0));
            }
            batch_len += 1;

            let hit_trigger = (header.flags & flags::SNAPSHOT_TRIGGER) != 0;
            let hit_eos = (header.flags & flags::END_OF_STREAM) != 0;
            let hit_limit = max_events != 0 && events_in_turn >= max_events;
            if batch_len >= batch_cap || hit_trigger || hit_eos || hit_limit || hash_present {
                if let Err(failure) = self.flush_batch(batch_len, payload_len) {
                    return self.poison(failure);
                }
                if hit_trigger {
                    return self.result(RUN_SNAPSHOT_REQUESTED, 0);
                }
                if hit_limit {
                    return self.result(RUN_LIMIT_REACHED, 0);
                }
                return self.result(OK, 0);
            }
        }
    }

    fn flush_batch(&mut self, batch_len: usize, payload_len: usize) -> Result<(), Failure> {
        let total_payload_bytes = batch_len.saturating_mul(payload_len);
        let offset = usize::try_from(self.config.strategy_arena_offset).unwrap_or(usize::MAX);
        let size = usize::try_from(self.config.strategy_arena_size).unwrap_or(0);
        let strategy_arena = self
            .arena
            .get_mut(offset..offset.saturating_add(size))
            .unwrap_or_default();
        let headers = self.batch_headers.get(..batch_len).ok_or((ERR_PANIC, 0))?;
        let payloads = self
            .batch_payloads
            .get(..total_payload_bytes)
            .ok_or((ERR_PANIC, 0))?;
        let mut context = Context {
            now_ns: self.now_ns,
            processed_event_count: self.processed_event_count,
            history: HistoryView::new(&self.history),
            strategy_arena,
            rng: &mut self.rng,
            queue: &mut self.queue,
            next_action_sequence_id: &mut self.next_action_sequence_id,
        };
        let status = self
            .strategy
            .on_events(&mut context, headers, payloads, payload_len);
        if status != 0 {
            return Err((
                ERR_STRATEGY_FAILURE,
                i32::try_from(status).unwrap_or(i32::MAX),
            ));
        }
        if self.config.trace_enabled {
            for idx in 0..batch_len {
                let Some(&(hdr, hp)) = self.batch_traces.get(idx) else {
                    return Err((ERR_PANIC, 0));
                };
                self.emit_trace_record(hdr, hp)?;
            }
        }
        Ok(())
    }

    /// 手順表（EK-DD-001 3.1節）の手順1〜10。
    fn step(&mut self) -> StepResult {
        // 手順1: 状態の検査。
        match self.state {
            HandleState::Poisoned => return self.result(ERR_POISONED, 0),
            HandleState::Finished => return self.result(STEP_FINISHED, 0),
            HandleState::Ready | HandleState::Running => {}
        }
        // 手順2: 最小のイベントを選ぶ。
        let next = match self.peek_next_source() {
            Ok(n) => n,
            Err(failure) => return self.poison(failure),
        };
        let Some((chosen_feed, header)) = next else {
            self.state = HandleState::Finished;
            return self.result(STEP_FINISHED, 0);
        };
        if chosen_feed.is_none()
            && !self
                .queue
                .pop_into(&mut self.current_header, &mut self.current_payload)
        {
            return self.poison((ERR_PANIC, 0));
        }
        // 手順3: 時刻の検証（防御的）。
        if header.timestamp_ns < self.now_ns {
            return self.poison((ERR_CAUSALITY_VIOLATION, 0));
        }
        // 手順4: 時刻を進める。
        self.now_ns = header.timestamp_ns;
        self.last_event_flags = header.flags;
        // 手順5〜7。
        if let Err(failure) = self.dispatch(chosen_feed, header) {
            return self.poison(failure);
        }
        self.processed_event_count += 1;
        // 手順8: 選んだ外部フィードの先頭を補充し、直前イベントと比較検証する。
        if let Some(feed_idx) = chosen_feed
            && let Err(failure) = self.refill(feed_idx, header)
        {
            return self.poison(failure);
        }
        // 手順9: トレースと状態ハッシュ（EK-DD-001 3.1節）。
        let hash_present = self.config.trace_enabled
            && self.config.hash_interval != 0
            && self
                .processed_event_count
                .is_multiple_of(self.config.hash_interval);
        if let Err(failure) = self.emit_trace_record(header, hash_present) {
            return self.poison(failure);
        }
        // 手順10。
        self.result(OK, 0)
    }

    /// 手順5〜6: `ExecutionPort` の呼び出しと履歴ウィンドウへの追加。
    fn dispatch_port_and_history(
        &mut self,
        chosen_feed: Option<usize>,
        header: EventHeader,
    ) -> Result<(), Failure> {
        let Inner {
            now_ns,
            next_action_sequence_id,
            rng,
            exec,
            merge,
            current_payload,
            result_header,
            result_payload,
            queue,
            history,
            ..
        } = self;
        let now_ns = *now_ns;
        let payload: &[u8] = match chosen_feed {
            Some(feed_idx) => merge.head_payload(feed_idx),
            None => current_payload,
        };
        let event = EventRecord { header, payload };
        let kind = header.event_type;
        let observation = event_type::is_observation(kind);

        // 手順5: `EnvironmentPort` の呼び出しと、結果の検査。
        if observation || kind == event_type::ACTION_ARRIVAL {
            if observation {
                exec.on_observation(event, HistoryView::new(history), rng)
                    .map_err(port_failure)?;
            } else {
                exec.on_arrival(event, rng).map_err(port_failure)?;
            }
            loop {
                *result_header = EventHeader::default();
                result_payload.fill(0);
                if !exec
                    .poll_result(result_header, result_payload)
                    .map_err(port_failure)?
                {
                    break;
                }
                let result_kind = result_header.event_type;
                if !event_type::is_response(result_kind) {
                    return Err((ERR_PORT_FAILURE, 0));
                }
                if result_header.timestamp_ns < now_ns {
                    return Err((ERR_CAUSALITY_VIOLATION, 0));
                }
                result_header.stream_id = ACTION_STREAM_ID;
                result_header.sequence_id = *next_action_sequence_id;
                result_header.payload_idx = 0;
                let source: &[u8] = result_payload;
                if !queue.push_with(*result_header, |stored| copy_bytes(stored, source)) {
                    return Err((ERR_RESULT_OVERFLOW, 0));
                }
                *next_action_sequence_id += 1;
            }
        }

        // 手順6: 観測イベントだけを履歴へ追加する。
        if observation {
            history.push(header, payload);
        }
        Ok(())
    }

    /// 手順5〜7: `ExecutionPort`、履歴、戦略への配送。
    fn dispatch(&mut self, chosen_feed: Option<usize>, header: EventHeader) -> Result<(), Failure> {
        self.dispatch_port_and_history(chosen_feed, header)?;

        // 手順7: 戦略への通知。`ActionArrival` および非購読種別は通知しない（#44）。
        if should_notify_strategy(self.config.strategy_event_mask, header.event_type) {
            let Inner {
                config,
                now_ns,
                processed_event_count,
                next_action_sequence_id,
                rng,
                strategy,
                merge,
                current_payload,
                queue,
                history,
                arena,
                ..
            } = self;
            let payload: &[u8] = match chosen_feed {
                Some(feed_idx) => merge.head_payload(feed_idx),
                None => current_payload,
            };
            let event = EventRecord { header, payload };
            let offset = usize::try_from(config.strategy_arena_offset).unwrap_or(usize::MAX);
            let size = usize::try_from(config.strategy_arena_size).unwrap_or(0);
            let strategy_arena = arena
                .get_mut(offset..offset.saturating_add(size))
                .unwrap_or_default();
            let mut context = Context {
                now_ns: *now_ns,
                processed_event_count: processed_event_count.saturating_add(1),
                history: HistoryView::new(history),
                strategy_arena,
                rng,
                queue,
                next_action_sequence_id,
            };
            let status = strategy.on_event(&mut context, event);
            if status != 0 {
                return Err((
                    ERR_STRATEGY_FAILURE,
                    i32::try_from(status).unwrap_or(i32::MAX),
                ));
            }
        }
        Ok(())
    }

    /// 手順8: 選んだ外部フィードの先頭を補充し、今のイベントと比べて検証する。
    fn refill(&mut self, feed_idx: usize, current: EventHeader) -> Result<(), Failure> {
        let Some(feed) = self.feeds.get_mut(feed_idx) else {
            return Err((ERR_PANIC, 0));
        };
        let expected_stream_id = u32::try_from(feed_idx).map_err(|_| (ERR_PANIC, 0))?;
        let Some((header, payload)) = self.merge.slot_mut(feed_idx) else {
            return Err((ERR_PANIC, 0));
        };
        let is_present = intake(feed, expected_stream_id, header, payload)?;
        let next = *header;
        self.merge.update_root_after_refill(is_present);
        if !is_present {
            return Ok(());
        }
        if next.timestamp_ns < current.timestamp_ns {
            return Err((ERR_CAUSALITY_VIOLATION, 0));
        }
        if next.timestamp_ns == current.timestamp_ns && next.sequence_id <= current.sequence_id {
            return Err((ERR_SEQUENCE_VIOLATION, 0));
        }
        Ok(())
    }
}
