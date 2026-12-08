//! `step` のスループットのベンチマーク雛形（縦切り計画 H1、QG-008）。
//!
//! 要件定義書 8章に近い入力: 1イベント = `EventHeader`（32バイト）+ ペイロード64バイトの SoA を、
//! あらかじめメモリ上に展開する。戦略は移動平均、閾値判定、100イベントに1回のアクション発行。
//! 縦切りの範囲外のため、10,000イベントに1回の状態ハッシュは含まない。外部フィードは1本で、
//! 2ストリームを統合した列として扱う。
//!
//! 実行例（vCPU 1 に固定）: `taskset -c 1 cargo bench -p event-kernel-core --bench step_throughput`
//! 環境変数: `EK_BENCH_EVENTS`（既定 10,000,000）、`EK_BENCH_RUNS`（既定 5、3以上）。

// 計測のための壁時計。カーネルの実装（src/）には使わない（要件定義書 6章1項は core の実装が対象）。
#![allow(clippy::disallowed_types)]

use std::hint::black_box;
use std::time::Instant;

use ek_core::*;

const PAYLOAD: usize = 64;
const MA_LEN: usize = 32;

struct SliceFeed<'a> {
    headers: &'a [EventHeader],
    payloads: &'a [u8],
    next: usize,
}

impl EventFeedPort for SliceFeed<'_> {
    #[inline]
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError> {
        Ok(self.headers.get(self.next).map(|h| h.timestamp_ns))
    }

    #[inline]
    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError> {
        let h = self.headers.get(self.next).ok_or(PortError(1))?;
        let offset = self.next * PAYLOAD;
        let src = self
            .payloads
            .get(offset..offset + PAYLOAD)
            .ok_or(PortError(2))?;
        *header = *h;
        payload.copy_from_slice(src);
        self.next += 1;
        Ok(())
    }
}

/// 到達したアクションを、次の市場イベントの価格で約定させる。
#[derive(Default)]
struct NextEventFill {
    pending: u32,
    fills_to_emit: u32,
    fill_time: i64,
    fills: u64,
}

impl EnvironmentPort for NextEventFill {
    #[inline]
    fn on_arrival(&mut self, _event: EventRecord<'_>, _rng: &mut Prng) -> Result<(), PortError> {
        self.pending += 1;
        Ok(())
    }

    #[inline]
    fn on_observation(
        &mut self,
        event: EventRecord<'_>,
        _h: HistoryView<'_>,
        _rng: &mut Prng,
    ) -> Result<(), PortError> {
        if self.pending > 0 {
            self.fills_to_emit = self.pending;
            self.pending = 0;
            self.fill_time = event.header.timestamp_ns;
        }
        Ok(())
    }

    #[inline]
    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        _payload: &mut [u8],
    ) -> Result<bool, PortError> {
        if self.fills_to_emit == 0 {
            return Ok(false);
        }
        self.fills_to_emit -= 1;
        self.fills += 1;
        header.timestamp_ns = self.fill_time;
        header.event_type = event_type::FILL;
        Ok(true)
    }
}

/// 移動平均、閾値判定、100イベントに1回のアクション発行。
struct BenchStrategy {
    window: [i64; MA_LEN],
    pos: usize,
    sum: i64,
    market_events: u64,
    signals: u64,
    fills: u64,
}

impl Strategy for BenchStrategy {
    #[inline]
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        if event.header.event_type == event_type::FILL {
            self.fills += 1;
            return 0;
        }
        let mut price = [0u8; 8];
        if let Some(bytes) = event.payload.get(..8) {
            price.copy_from_slice(bytes);
        }
        let price = i64::from_le_bytes(price);
        if let Some(slot) = self.window.get_mut(self.pos) {
            self.sum += price - *slot;
            *slot = price;
        }
        self.pos = (self.pos + 1) % MA_LEN;
        if price * (MA_LEN as i64) > self.sum {
            self.signals += 1;
        }
        self.market_events += 1;
        if self.market_events.is_multiple_of(100) {
            let action = Action {
                action_kind: 1,
                latency_ns: 1,
                payload: &[],
            };
            let _ = context.submit_action(&action);
        }
        0
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

struct CountingTraceSink {
    count: u64,
    last_hash: u64,
}

impl TraceSink for CountingTraceSink {
    #[inline]
    fn write_header(&mut self, _header: &TraceHeader) -> Result<(), PortError> {
        Ok(())
    }

    #[inline]
    fn write(&mut self, record: &TraceRecord) -> Result<(), PortError> {
        self.count += 1;
        if record.trace_flags & TRACE_FLAG_HASH_PRESENT != 0 {
            self.last_hash = record.state_hash;
        }
        Ok(())
    }
}

struct BenchCaseResult {
    label: &'static str,
    events: usize,
    runs: usize,
    median_events_per_sec: f64,
    nfr_03_met: bool,
    last_hash: u64,
}

fn run_bench_streams(
    label: &'static str,
    events: usize,
    runs: usize,
    streams: &[(&[EventHeader], &[u8])],
    hash_interval: u64,
    trace_enabled: bool,
) -> BenchCaseResult {
    let config = KernelConfig {
        history_ring_len: 64,
        arena_size: 4096,
        strategy_arena_offset: 0,
        strategy_arena_size: 4096,
        action_queue_capacity: 1024,
        payload_record_size: PAYLOAD as u32,
        prng_seed: 1,
        env_state_max_bytes: 64,
        feed_token_max_bytes: 16,
        hash_interval,
        trace_enabled,
        max_total_bytes: 1 << 24,
        strategy_event_mask: DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size: 1,
    };

    let mut rates = Vec::with_capacity(runs);
    let mut final_hash = 0u64;
    for run in 0..runs {
        let feeds: Vec<SliceFeed<'_>> = streams
            .iter()
            .map(|&(headers, payloads)| SliceFeed {
                headers,
                payloads,
                next: 0,
            })
            .collect();
        let strategy = BenchStrategy {
            window: [0; MA_LEN],
            pos: 0,
            sum: 0,
            market_events: 0,
            signals: 0,
            fills: 0,
        };
        let sink = CountingTraceSink {
            count: 0,
            last_hash: 0,
        };
        let kernel = Kernel::create_multi_with_trace(
            config,
            feeds,
            NextEventFill::default(),
            strategy,
            sink,
        )
        .unwrap_or_else(|code| panic!("create failed: {code}"));
        let start = Instant::now();
        let result = kernel.run(RunLimit::default());
        let elapsed = start.elapsed();
        assert_eq!(result.status, STEP_FINISHED, "run failed: {result:?}");
        let (_, exec, strategy, trace) = kernel.destroy_multi_with_trace();
        let rate = result.processed_event_count as f64 / elapsed.as_secs_f64();
        println!(
            "[{label}] run {run}: processed={} market={} fills={} signals={} trace_count={} last_hash={:#018x} elapsed={:.3}s rate={:.0} events/s",
            result.processed_event_count,
            strategy.market_events,
            exec.fills,
            black_box(strategy.signals),
            trace.count,
            black_box(trace.last_hash),
            elapsed.as_secs_f64(),
            rate
        );
        rates.push(rate);
        final_hash = trace.last_hash;
    }
    rates.sort_by(f64::total_cmp);
    let median = rates[rates.len() / 2];
    let nfr_03_met = median >= 1e7;
    println!("[{label}] median: {median:.0} events/s (runs={runs}, input={events} market events)");
    println!(
        "[{label}] NFR-03 (>= 10,000,000 events/s): {}",
        if nfr_03_met { "met" } else { "not met" }
    );
    BenchCaseResult {
        label,
        events,
        runs,
        median_events_per_sec: median,
        nfr_03_met,
        last_hash: final_hash,
    }
}

fn main() {
    let events = env_usize("EK_BENCH_EVENTS", 10_000_000);
    let runs = env_usize("EK_BENCH_RUNS", 5).max(3);

    // 入力の展開（計測に含めない）。時刻は2ナノ秒刻みで、価格は決定的な疑似乱数。
    let mut headers = Vec::with_capacity(events);
    let mut payloads = vec![0u8; events * PAYLOAD];
    let half = events / 2;
    let mut headers_a = Vec::with_capacity(half);
    let mut payloads_a = vec![0u8; half * PAYLOAD];
    let mut headers_b = Vec::with_capacity(events - half);
    let mut payloads_b = vec![0u8; (events - half) * PAYLOAD];
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for i in 0..events {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let price = 10_000 + (x % 200) as i64;
        let price_bytes = price.to_le_bytes();
        headers.push(EventHeader {
            timestamp_ns: (i as i64) * 2,
            sequence_id: i as u64,
            stream_id: 0,
            event_type: event_type::TICK,
            flags: 0,
            payload_idx: i as u64,
        });
        payloads[i * PAYLOAD..i * PAYLOAD + 8].copy_from_slice(&price_bytes);

        // 2ストリーム構成（要件定義書 8章: 計1,000万イベント。同時刻タイブレークも含む）。
        let ts = ((i / 2) as i64) * 2;
        if i % 2 == 0 && headers_a.len() < half {
            let idx = headers_a.len();
            headers_a.push(EventHeader {
                timestamp_ns: ts,
                sequence_id: idx as u64,
                stream_id: 0,
                event_type: event_type::TICK,
                flags: 0,
                payload_idx: idx as u64,
            });
            payloads_a[idx * PAYLOAD..idx * PAYLOAD + 8].copy_from_slice(&price_bytes);
        } else {
            let idx = headers_b.len();
            headers_b.push(EventHeader {
                timestamp_ns: ts,
                sequence_id: idx as u64,
                stream_id: 1,
                event_type: event_type::TICK,
                flags: 0,
                payload_idx: idx as u64,
            });
            payloads_b[idx * PAYLOAD..idx * PAYLOAD + 8].copy_from_slice(&price_bytes);
        }
    }

    let single = [(&headers[..], &payloads[..])];
    let dual = [
        (&headers_a[..], &payloads_a[..]),
        (&headers_b[..], &payloads_b[..]),
    ];
    let results = [
        run_bench_streams("baseline", events, runs, &single, 0, false),
        run_bench_streams("trace+xxh3(10k)", events, runs, &single, 10_000, true),
        run_bench_streams(
            "2-stream+trace+xxh3(10k)",
            events,
            runs,
            &dual,
            10_000,
            true,
        ),
    ];

    if let Ok(json_path) = std::env::var("EK_BENCH_JSON")
        && !json_path.is_empty()
    {
        if let Some(parent) = std::path::Path::new(&json_path).parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let mut json =
            String::from("{\n  \"threshold_events_per_sec\": 10000000,\n  \"cases\": [\n");
        for (idx, r) in results.iter().enumerate() {
            let comma = if idx + 1 < results.len() { "," } else { "" };
            json.push_str(&format!(
                "    {{\"label\": \"{}\", \"events\": {}, \"runs\": {}, \"median_events_per_sec\": {:.2}, \"nfr_03_met\": {}, \"last_hash\": \"{:#018x}\"}}{}\n",
                r.label, r.events, r.runs, r.median_events_per_sec, r.nfr_03_met, r.last_hash, comma
            ));
        }
        json.push_str("  ]\n}\n");
        std::fs::write(&json_path, json)
            .unwrap_or_else(|err| panic!("failed to write EK_BENCH_JSON ({json_path}): {err}"));
    }
}
