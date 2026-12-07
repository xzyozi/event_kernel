use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use ek_adapters::{
    BinarySoaFeed, CsvFeed, DiskSnapshotStore, DiskTraceSink, EventInputRecord, ParquetFeed,
    TraceLogReader, write_parquet_events,
};
use ek_core::{
    Action, Context, DEFAULT_STRATEGY_EVENT_MASK, ERR_INVALID_ARGUMENT, ERR_PORT_FAILURE,
    EnvironmentPort, EventFeedPort, EventHeader, EventRecord, KernelConfig, PortError, Prng,
    RUN_SNAPSHOT_REQUESTED, RunLimit, STEP_FINISHED, Strategy, StrategyStatus, event_type,
    event_type_bit, flags,
};
use ek_finance::{
    Bar, BookLevel, BookUpdateView, Fill, FinanceConfig, Indicator, MarketKernel, OrderAck,
    SimExecutionAdapter, Tick, Timer, write_book_update,
};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "ek_finance_test_{prefix}_{}_{}",
            std::process::id(),
            id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        Self { path: dir }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn finance_config(trace_enabled: bool) -> FinanceConfig {
    FinanceConfig {
        kernel: KernelConfig {
            history_ring_len: 16,
            arena_size: 4096,
            strategy_arena_offset: 0,
            strategy_arena_size: 256,
            action_queue_capacity: 64,
            payload_record_size: 64,
            prng_seed: 12345,
            env_state_max_bytes: 1024,
            feed_token_max_bytes: 64,
            hash_interval: 1,
            trace_enabled,
            max_total_bytes: 1 << 24,
            strategy_event_mask: DEFAULT_STRATEGY_EVENT_MASK,
            strategy_batch_size: 1,
        },
        price_scale_exp: -2,
        qty_scale_exp: 0,
    }
}

fn records_to_csv(records: &[EventInputRecord]) -> String {
    let mut csv_text =
        String::from("timestamp_ns,sequence_id,stream_id,event_type,flags,payload_hex\n");
    for rec in records {
        let hex: String = rec.payload.iter().map(|b| format!("{b:02x}")).collect();
        csv_text.push_str(&format!(
            "{},{},{},{},{},{hex}\n",
            rec.header.timestamp_ns,
            rec.header.sequence_id,
            rec.header.stream_id,
            rec.header.event_type,
            rec.header.flags,
        ));
    }
    csv_text
}

#[test]
fn standard_payload_codecs_roundtrip_without_allocation() {
    let mut buf = [0u8; 64];

    let tick = Tick {
        instrument_id: 7,
        side: -1,
        price: 15_250,
        qty: 5,
    };
    assert!(tick.encode_into(&mut buf));
    assert_eq!(Tick::decode(&buf), Some(tick));

    let bar = Bar {
        instrument_id: 7,
        open: 100,
        high: 120,
        low: 90,
        close: 110,
        volume: 500,
    };
    assert!(bar.encode_into(&mut buf));
    assert_eq!(Bar::decode(&buf), Some(bar));

    let levels = [
        (
            true,
            BookLevel {
                price: 101,
                qty: 10,
            },
        ),
        (false, BookLevel { price: 99, qty: 20 }),
        (
            true,
            BookLevel {
                price: 102,
                qty: 30,
            },
        ),
    ];
    assert!(write_book_update(&mut buf, 7, true, &levels));
    let view = BookUpdateView::parse(&buf).expect("parse book update");
    assert_eq!(view.instrument_id(), 7);
    assert_eq!(view.level_count(), 3);
    assert!(view.is_snapshot());
    assert_eq!(view.level(0), Some((true, levels[0].1)));
    assert_eq!(view.level(1), Some((false, levels[1].1)));
    assert_eq!(view.level(2), Some((true, levels[2].1)));
    assert_eq!(view.level(3), None);
    // 64B では 4 段は収容不可。
    assert!(!write_book_update(
        &mut buf,
        7,
        false,
        &[(false, BookLevel::default()); 4]
    ));

    let ind = Indicator {
        instrument_id: 7,
        indicator_id: 3,
        value: 420_000,
        value_scale_exp: -4,
        period: 14,
    };
    assert!(ind.encode_into(&mut buf));
    assert_eq!(Indicator::decode(&buf), Some(ind));

    let timer = Timer {
        timer_id: 99,
        user_data: 777,
    };
    assert!(timer.encode_into(&mut buf));
    assert_eq!(Timer::decode(&buf), Some(timer));

    let ack = OrderAck {
        action_id: 42,
        instrument_id: 7,
        ack_status: 0,
        reason_code: 0,
    };
    assert!(ack.encode_into(&mut buf));
    assert_eq!(OrderAck::decode(&buf), Some(ack));

    let fill = Fill {
        action_id: 42,
        instrument_id: 7,
        side: 1,
        fill_price: 12_345,
        fill_qty: 2,
        fee: 5,
    };
    assert!(fill.encode_into(&mut buf));
    assert_eq!(Fill::decode(&buf), Some(fill));

    // side == 0 は互換規則により 1 へ正規化。
    let mut compat_fill = fill;
    compat_fill.side = 0;
    assert!(compat_fill.encode_into(&mut buf));
    assert_eq!(Fill::decode(&buf).unwrap().side, 1);
}

#[test]
fn sim_execution_produces_ds_fill_and_rejects_corrupt_state() {
    let mut exec = SimExecutionAdapter::new(5, 12_345, 7);
    let mut rng = Prng::from_seed(99);
    let arrival_pl = [0u8; 64];
    let arrival_hdr = EventHeader {
        timestamp_ns: 1_000,
        sequence_id: 42,
        stream_id: ek_core::ACTION_STREAM_ID,
        event_type: event_type::ACTION_ARRIVAL,
        flags: 0,
        payload_idx: 0,
    };
    exec.on_arrival(
        EventRecord {
            header: arrival_hdr,
            payload: &arrival_pl,
        },
        &mut rng,
    )
    .expect("on_arrival");

    let mut fill_hdr = EventHeader::default();
    let mut fill_pl = [0xFFu8; 64];
    assert!(exec.poll_result(&mut fill_hdr, &mut fill_pl).expect("poll"));
    assert_eq!(fill_hdr.event_type, event_type::FILL);
    assert_eq!(fill_hdr.timestamp_ns, 1_005);
    assert_eq!(
        Fill::decode(&fill_pl),
        Some(Fill {
            action_id: 42,
            instrument_id: 0,
            side: 1,
            fill_price: 12_345,
            fill_qty: 7,
            fee: 0,
        })
    );

    let mut corrupt = Vec::with_capacity(32);
    corrupt.extend_from_slice(b"EKEX");
    corrupt.extend_from_slice(&u32::MAX.to_le_bytes());
    corrupt.extend_from_slice(&[0u8; 24]);
    assert_eq!(
        exec.validate_state(&corrupt),
        Err(PortError(ERR_PORT_FAILURE))
    );
}

struct HybridFinanceStrategy {
    fills_decoded: u32,
}

impl HybridFinanceStrategy {
    fn handle(&mut self, ctx: &mut Context<'_>, ev: EventRecord<'_>) -> StrategyStatus {
        let mut tick_count = u32::from_le_bytes(ctx.strategy_arena()[8..12].try_into().unwrap());
        let mut fill_count = u32::from_le_bytes(ctx.strategy_arena()[12..16].try_into().unwrap());

        if ev.header.event_type == event_type::TICK {
            let tick = Tick::decode(ev.payload).expect("valid tick");
            assert_eq!(tick.instrument_id, 1);
            tick_count += 1;
            let _ = ctx.rng().next_u64();
            let rc = ctx.submit_action(&Action {
                action_kind: 1,
                latency_ns: 5,
                payload: &ev.header.timestamp_ns.to_le_bytes(),
            });
            if rc != 0 {
                return rc.unsigned_abs();
            }
        } else if ev.header.event_type == event_type::FILL {
            let fill = Fill::decode(ev.payload).expect("valid fill");
            assert_eq!((fill.side, fill.fill_price, fill.fill_qty), (1, 25_000, 2));
            fill_count += 1;
            self.fills_decoded += 1;
            ctx.strategy_arena()[16..24].copy_from_slice(&fill.fill_price.to_le_bytes());
        } else {
            panic!("unexpected event_type: {}", ev.header.event_type);
        }

        let arena = ctx.strategy_arena();
        arena[8..12].copy_from_slice(&tick_count.to_le_bytes());
        arena[12..16].copy_from_slice(&fill_count.to_le_bytes());
        0
    }
}

impl Strategy for HybridFinanceStrategy {
    fn on_event(&mut self, ctx: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        self.handle(ctx, event)
    }

    fn on_events(
        &mut self,
        ctx: &mut Context<'_>,
        headers: &[EventHeader],
        payloads: &[u8],
        payload_stride: usize,
    ) -> StrategyStatus {
        for (idx, &header) in headers.iter().enumerate() {
            let start = idx * payload_stride;
            let rc = self.handle(
                ctx,
                EventRecord {
                    header,
                    payload: &payloads[start..start + payload_stride],
                },
            );
            if rc != 0 {
                return rc;
            }
        }
        0
    }
}

#[test]
fn market_kernel_e2e_multifeed_snapshot_v3_and_scale_validation() {
    let mut bad_cfg = finance_config(false);
    bad_cfg.price_scale_exp = 1;
    assert_eq!(bad_cfg.validate().err(), Some(ERR_INVALID_ARGUMENT));
    bad_cfg.price_scale_exp = -2;
    bad_cfg.qty_scale_exp = 1;
    assert_eq!(bad_cfg.validate().err(), Some(ERR_INVALID_ARGUMENT));

    let temp = TempDirGuard::new("market-e2e");
    let mut tick_pl = [0u8; 64];
    Tick {
        instrument_id: 1,
        side: 1,
        price: 25_000,
        qty: 2,
    }
    .encode_into(&mut tick_pl);
    let mut bar_pl = [0u8; 64];
    Bar {
        instrument_id: 1,
        open: 100,
        high: 120,
        low: 90,
        close: 110,
        volume: 500,
    }
    .encode_into(&mut bar_pl);

    let make_rec =
        |ts: i64, seq: u64, stream_id: u32, et: u16, fl: u16, pl: [u8; 64]| EventInputRecord {
            header: EventHeader {
                timestamp_ns: ts,
                sequence_id: seq,
                stream_id,
                event_type: et,
                flags: fl,
                payload_idx: 0,
            },
            payload: pl.to_vec(),
        };

    let pq_recs = vec![
        make_rec(100, 1, 0, event_type::TICK, 0, tick_pl),
        make_rec(200, 2, 0, event_type::BAR, 0, bar_pl),
        make_rec(
            300,
            3,
            0,
            event_type::BOOK_UPDATE,
            flags::SNAPSHOT_TRIGGER,
            [0u8; 64],
        ),
    ];
    let bin_recs = vec![
        make_rec(150, 1, 1, event_type::TICK, 0, tick_pl),
        make_rec(200, 2, 1, event_type::TICK, 0, tick_pl),
    ];
    let csv_recs = vec![make_rec(400, 1, 2, event_type::TICK, 0, tick_pl)];

    let pq_path = temp.path.join("s0.parquet");
    let bin_path = temp.path.join("s1.ekbin");
    let csv_path = temp.path.join("s2.csv");
    write_parquet_events(&pq_path, &pq_recs).unwrap();
    BinarySoaFeed::write_file(&bin_path, &bin_recs, 64).unwrap();
    fs::write(&csv_path, records_to_csv(&csv_recs)).unwrap();

    let mut cfg = finance_config(true);
    cfg.kernel.strategy_event_mask =
        event_type_bit(event_type::TICK) | event_type_bit(event_type::FILL);
    cfg.kernel.strategy_batch_size = 3;

    let open_feeds = || -> Vec<Box<dyn EventFeedPort>> {
        vec![
            Box::new(ParquetFeed::from_path(&pq_path).unwrap()),
            Box::new(BinarySoaFeed::from_path(&bin_path).unwrap()),
            Box::new(CsvFeed::from_path(&csv_path).unwrap()),
        ]
    };

    let mut snap_store = DiskSnapshotStore::open(&temp.path, "fin-snap").unwrap();
    let trace_sink = DiskTraceSink::create(&temp.path, "fin-trace-1").unwrap();
    let mk = MarketKernel::create_multi_with_trace(
        cfg,
        open_feeds(),
        SimExecutionAdapter::new(5, 25_000, 2),
        HybridFinanceStrategy { fills_decoded: 0 },
        trace_sink,
    )
    .unwrap();
    assert_eq!((mk.price_scale_exp(), mk.qty_scale_exp()), (-2, 0));
    assert_eq!(mk.init_strategy_arena(0, b"FIN-E2E!"), 0);

    let mid = mk.run(RunLimit::default());
    assert_eq!(mid.status, RUN_SNAPSHOT_REQUESTED);
    assert_eq!(mk.capture(&mut snap_store), 0);

    let end1 = mk.run(RunLimit::default());
    assert_eq!(end1.status, STEP_FINISHED);
    let expected_digest = mk.state_digest().unwrap();
    let mut expected_arena = [0u8; 32];
    assert_eq!(mk.read_strategy_arena(0, &mut expected_arena), 0);
    assert_eq!(&expected_arena[0..8], b"FIN-E2E!");
    assert_eq!(
        u32::from_le_bytes(expected_arena[8..12].try_into().unwrap()),
        4
    );
    assert_eq!(
        u32::from_le_bytes(expected_arena[12..16].try_into().unwrap()),
        4
    );

    let (_, _, _, mut trace1_done) = mk.into_inner().destroy_with_trace();
    trace1_done.sync().unwrap();
    let trace_len = TraceLogReader::read_file(trace1_done.path())
        .unwrap()
        .records
        .len();
    assert_eq!(
        trace_len,
        usize::try_from(end1.processed_event_count).unwrap()
    );

    let blob = snap_store
        .load(mid.now_ns, mid.processed_event_count)
        .unwrap();
    let mk2 = MarketKernel::create_multi_with_trace(
        cfg,
        open_feeds(),
        SimExecutionAdapter::new(5, 25_000, 2),
        HybridFinanceStrategy { fills_decoded: 0 },
        DiskTraceSink::create(&temp.path, "fin-trace-2").unwrap(),
    )
    .unwrap();
    assert_eq!(mk2.restore(&blob), 0);
    let _ = mk2.step();
    let end2 = mk2.run(RunLimit::default());
    assert_eq!(end2.status, STEP_FINISHED);
    assert_eq!(mk2.state_digest().unwrap(), expected_digest);
    let mut restored_arena = [0u8; 32];
    assert_eq!(mk2.read_strategy_arena(0, &mut restored_arena), 0);
    assert_eq!(restored_arena, expected_arena);
}

#[test]
fn sma_cross_strategy_detects_golden_and_dead_cross_without_heap_alloc() {
    use ek_adapters::VecFeedAdapter;
    use ek_core::ERR_INVALID_ARGUMENT;
    use ek_finance::SmaCrossStrategy;

    assert_eq!(
        SmaCrossStrategy::new(0, 0, 5, 1, 5, 1).unwrap_err(),
        ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        SmaCrossStrategy::new(0, 5, 5, 1, 5, 1).unwrap_err(),
        ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        SmaCrossStrategy::new(0, 2, 4, 0, 5, 1).unwrap_err(),
        ERR_INVALID_ARGUMENT
    );

    // 価格推移: [100, 100, 100, 100] -> 上昇 [120, 140] (Golden Cross) -> 下降 [80, 60] (Dead Cross)
    let prices = [100i64, 100, 100, 100, 120, 140, 80, 60];
    let recs: Vec<EventInputRecord> = prices
        .iter()
        .enumerate()
        .map(|(i, &p)| {
            let mut payload = [0u8; 64];
            assert!(
                Tick {
                    instrument_id: 7,
                    side: 1,
                    price: p,
                    qty: 10,
                }
                .encode_into(&mut payload)
            );
            EventInputRecord {
                header: EventHeader {
                    timestamp_ns: ((i as i64) + 1) * 100,
                    sequence_id: (i as u64) + 1,
                    stream_id: 0,
                    event_type: event_type::TICK,
                    flags: 0,
                    payload_idx: 0,
                },
                payload: payload.to_vec(),
            }
        })
        .collect();

    let mut cfg = finance_config(false);
    cfg.kernel.strategy_event_mask = 1u32 << event_type::TICK;

    let mk = MarketKernel::create(
        cfg,
        VecFeedAdapter::new(recs),
        SimExecutionAdapter::new(5, 10_000, 1),
        SmaCrossStrategy::new(7, 2, 4, 3, 5, 1).unwrap(),
    )
    .unwrap();

    let res = mk.run(RunLimit::default());
    assert_eq!(res.status, STEP_FINISHED);
    // 8 ticks + 2 crosses (golden + dead) * (ActionArrival + Fill) = 12 events
    assert_eq!(res.processed_event_count, 12);
}
