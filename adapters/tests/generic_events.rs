//! 金融以外の用途（観測イベントだけを戦略へ渡す）で、既製のフィードと `NullEnvironment` を使う（TC-028）。
//!
//! 例として、種別 7（表に名前のない観測）のセンサー値を戦略領域へ足し込む。
//! 約定のような応答は使わず、`ExecutionPort` は自前で実装しない。

use ek_adapters::{EventInputRecord, MemorySnapshotStore, NullEnvironment, VecFeedAdapter};
use ek_core::{
    Context, DEFAULT_STRATEGY_EVENT_MASK, EventHeader, EventRecord, Kernel, KernelConfig,
    RUN_LIMIT_REACHED, RunLimit, STEP_FINISHED, Strategy, StrategyStatus,
};

/// 表に名前のない観測の種別（EK-DS-001 2.4節の 6〜15 の範囲）。
const SENSOR_KIND: u16 = 7;

/// 読み取り値（`i64`）を戦略領域の先頭 8 バイトへ足し込む。状態は戦略領域だけに持つ。
struct SumStrategy;

impl Strategy for SumStrategy {
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        let reading = i64::from_le_bytes(event.payload[..8].try_into().unwrap());
        let arena = context.strategy_arena();
        let previous = i64::from_le_bytes(arena[..8].try_into().unwrap());
        let total = previous.wrapping_add(reading);
        arena[..8].copy_from_slice(&total.to_le_bytes());
        0
    }
}

type SensorKernel = Kernel<VecFeedAdapter, NullEnvironment, SumStrategy>;

fn sensor_records(readings: &[i64]) -> Vec<EventInputRecord> {
    readings
        .iter()
        .enumerate()
        .map(|(i, &value)| {
            let mut payload = vec![0u8; 32];
            payload[..8].copy_from_slice(&value.to_le_bytes());
            EventInputRecord {
                header: EventHeader {
                    timestamp_ns: (i as i64 + 1) * 100,
                    sequence_id: i as u64,
                    stream_id: 0,
                    event_type: SENSOR_KIND,
                    flags: 0,
                    payload_idx: 0,
                },
                payload,
            }
        })
        .collect()
}

/// 価格・数量のスケールは使わないので 0 にする。
fn config() -> KernelConfig {
    KernelConfig {
        history_ring_len: 16,
        arena_size: 4096,
        strategy_arena_offset: 0,
        strategy_arena_size: 256,
        action_queue_capacity: 64,
        payload_record_size: 32,
        price_scale_exp: 0,
        qty_scale_exp: 0,
        prng_seed: 1,
        exec_state_max_bytes: 1024,
        feed_token_max_bytes: 64,
        hash_interval: 0,
        trace_enabled: false,
        max_total_bytes: 1 << 24,
        strategy_event_mask: DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size: 1,
    }
}

fn create_kernel(readings: &[i64]) -> SensorKernel {
    let feed = VecFeedAdapter::new(sensor_records(readings));
    Kernel::create(config(), feed, NullEnvironment, SumStrategy).expect("create")
}

fn read_total(kernel: &SensorKernel) -> i64 {
    let mut bytes = [0u8; 8];
    assert_eq!(kernel.read_strategy_arena(0, &mut bytes), 0);
    i64::from_le_bytes(bytes)
}

#[test]
fn non_financial_series_runs_with_the_null_environment() {
    let kernel = create_kernel(&[5, -3, 10, 7]);
    assert_eq!(kernel.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(read_total(&kernel), 19);
}

#[test]
fn same_input_gives_the_same_state_digest() {
    let first = create_kernel(&[5, -3, 10, 7]);
    let second = create_kernel(&[5, -3, 10, 7]);
    let other = create_kernel(&[5, -3, 10, 8]);
    assert_eq!(first.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(second.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(other.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(first.state_digest(), second.state_digest());
    assert_ne!(first.state_digest(), other.state_digest());
}

#[test]
fn capture_and_restore_work_without_any_environment_state() {
    let kernel = create_kernel(&[5, -3, 10, 7]);
    let stopped = kernel.run(RunLimit { max_events: 2 });
    assert_eq!(stopped.status, RUN_LIMIT_REACHED);
    // 5 と -3 を足した 2。
    assert_eq!(read_total(&kernel), 2);
    let checkpoint = kernel.state_digest().unwrap();

    let mut store = MemorySnapshotStore::new("sensor-run-1").unwrap();
    assert_eq!(kernel.capture(&mut store), 0);
    let blob = store
        .load(stopped.now_ns, stopped.processed_event_count)
        .unwrap();

    assert_eq!(kernel.run(RunLimit::default()).status, STEP_FINISHED);
    let finished = kernel.state_digest().unwrap();
    assert_eq!(read_total(&kernel), 19);

    assert_eq!(kernel.restore(&blob), 0);
    assert_eq!(kernel.state_digest().unwrap(), checkpoint);
    assert_eq!(read_total(&kernel), 2);

    assert_eq!(kernel.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(kernel.state_digest().unwrap(), finished);
    assert_eq!(read_total(&kernel), 19);
}
