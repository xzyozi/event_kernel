use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use ek_adapters::{
    BinarySoaFeed, CsvFeed, DiskSnapshotStore, DiskTraceSink, EventInputRecord,
    MemorySnapshotStore, ParquetFeed, SimExecutionAdapter, TraceLogReader, VecFeedAdapter,
    validate_run_id, write_parquet_events,
};
use ek_core::{
    Action, Context, ERR_INVALID_ARGUMENT, ERR_PORT_FAILURE, ERR_SNAPSHOT_INVALID, ERR_SNAPSHOT_IO,
    EventFeedPort, EventHeader, EventRecord, ExecutionPort, Kernel, KernelConfig, PortError,
    RUN_SNAPSHOT_REQUESTED, RunLimit, STEP_FINISHED, SnapshotPort, Strategy, StrategyStatus,
    TraceHeader, TraceRecord, event_type, flags,
};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "ek_adapters_test_{prefix}_{}_{}",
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

struct OrderEveryTickStrategy;

impl Strategy for OrderEveryTickStrategy {
    fn on_event(&mut self, ctx: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        if event.header.event_type == event_type::TICK {
            let rnd = ctx.rng().next_u64();
            let arena = ctx.strategy_arena();
            if arena.len() >= 8 {
                arena[..8].copy_from_slice(&rnd.to_le_bytes());
            }
            let _ = ctx.submit_action(&Action {
                action_kind: 1,
                latency_ns: 5,
                payload: &rnd.to_le_bytes(),
            });
        }
        0
    }
}

fn sample_records() -> Vec<EventInputRecord> {
    (0..6u64)
        .map(|i| {
            let ts = (i as i64 + 1) * 100;
            let mut payload = vec![0u8; 32];
            payload[..8].copy_from_slice(&(10_000 + i as i64).to_le_bytes());
            EventInputRecord {
                header: EventHeader {
                    timestamp_ns: ts,
                    sequence_id: i + 1,
                    stream_id: 0,
                    event_type: event_type::TICK,
                    flags: if i == 2 { flags::SNAPSHOT_TRIGGER } else { 0 },
                    payload_idx: 0,
                },
                payload,
            }
        })
        .collect()
}

fn test_config(trace_enabled: bool) -> KernelConfig {
    KernelConfig {
        history_ring_len: 16,
        arena_size: 4096,
        strategy_arena_offset: 0,
        strategy_arena_size: 256,
        action_queue_capacity: 64,
        payload_record_size: 32,
        price_scale_exp: -2,
        qty_scale_exp: 0,
        prng_seed: 12345,
        exec_state_max_bytes: 1024,
        feed_token_max_bytes: 64,
        hash_interval: 1,
        trace_enabled,
        max_total_bytes: 1 << 24,
        strategy_event_mask: ek_core::DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size: 1,
    }
}

#[test]
fn tc016_disk_snapshot_atomic_write_collision_and_scoped_cleanup() {
    assert_eq!(validate_run_id(""), Err(ERR_INVALID_ARGUMENT));
    assert_eq!(validate_run_id("run_bad"), Err(ERR_INVALID_ARGUMENT));
    assert_eq!(validate_run_id("run/bad"), Err(ERR_INVALID_ARGUMENT));
    assert_eq!(validate_run_id("run-ok-01"), Ok(()));

    let temp = TempDirGuard::new("snap");
    // 同じ接頭辞だが別 run_id (`run` vs `run-2`) の .tmp 誤削除を防止すること（DS 3.1節手順5）。
    fs::write(temp.path.join(".run_100_1.eksnap.tmp"), b"stale").unwrap();
    fs::write(temp.path.join(".run-2_100_1.eksnap.tmp"), b"keep-other").unwrap();
    fs::write(temp.path.join("unrelated.txt"), b"keep-unrelated").unwrap();

    let mut store = DiskSnapshotStore::open(&temp.path, "run").expect("open store");
    assert_eq!(store.cleaned_tmp_files(), 1);
    assert!(!temp.path.join(".run_100_1.eksnap.tmp").exists());
    assert!(temp.path.join(".run-2_100_1.eksnap.tmp").exists());
    assert!(temp.path.join("unrelated.txt").exists());

    let feed = VecFeedAdapter::new(sample_records());
    let kernel = Kernel::create(
        test_config(false),
        feed,
        SimExecutionAdapter::default(),
        OrderEveryTickStrategy,
    )
    .expect("create");

    // SNAPSHOT_TRIGGER (i=2 -> ts=300) で停止し、capture 実行。
    let r1 = kernel.run(RunLimit::default());
    assert_eq!(r1.now_ns, 300);
    assert_eq!(kernel.capture(&mut store), 0);

    let snap_path = store.snapshot_path(r1.now_ns, r1.processed_event_count);
    assert!(snap_path.exists());
    assert!(
        !temp
            .path
            .join(format!(
                ".run_{}_{}.eksnap.tmp",
                r1.now_ns, r1.processed_event_count
            ))
            .exists()
    );

    let original_bytes = fs::read(&snap_path).unwrap();
    // 同一 (run_id, logical_time_ns, event_count) への再保存は失敗し既存ファイルを変えない。
    assert_eq!(kernel.capture(&mut store), ERR_SNAPSHOT_IO);
    assert_eq!(fs::read(&snap_path).unwrap(), original_bytes);

    // load() は DS 4.3節の形式検査を行う。破損時は ERR_SNAPSHOT_INVALID で拒否する。
    let loaded = store.load(r1.now_ns, r1.processed_event_count).unwrap();
    assert_eq!(loaded, original_bytes);

    let mut corrupt = original_bytes.clone();
    let last_idx = corrupt.len() - 1;
    corrupt[last_idx] ^= 0xFF;
    let bad_path = temp.path.join("corrupt.eksnap");
    fs::write(&bad_path, corrupt).unwrap();
    assert_eq!(
        DiskSnapshotStore::load_from_path(&bad_path),
        Err(ERR_SNAPSHOT_INVALID)
    );

    // インメモリストアも重複書込拒否・形式検査を行う。
    let mut mem_store = MemorySnapshotStore::new("mem-run-1").unwrap();
    assert!(
        mem_store
            .store(&original_bytes, r1.now_ns, r1.processed_event_count)
            .is_ok()
    );
    assert!(
        mem_store
            .store(&original_bytes, r1.now_ns, r1.processed_event_count)
            .is_err()
    );
    assert_eq!(
        mem_store.load(r1.now_ns, r1.processed_event_count).unwrap(),
        original_bytes
    );
}

#[test]
fn tc016_disk_trace_exclusive_create_and_partial_tail_truncation() {
    let temp = TempDirGuard::new("trace");
    let trace = DiskTraceSink::create(&temp.path, "trace-run-1").expect("create trace");
    let trace_path = trace.path().to_path_buf();

    // 同一 run_id で再作成すると上書きせず失敗する（DS 3.1節）。
    assert_eq!(
        DiskTraceSink::create(&temp.path, "trace-run-1").err(),
        Some(ERR_PORT_FAILURE)
    );

    let feed = VecFeedAdapter::new(sample_records());
    let kernel = Kernel::create_with_trace(
        test_config(true),
        feed,
        SimExecutionAdapter::default(),
        OrderEveryTickStrategy,
        trace,
    )
    .expect("create kernel with trace");
    let res_mid = kernel.run(RunLimit::default());
    assert_eq!(res_mid.status, RUN_SNAPSHOT_REQUESTED);
    let res = kernel.run(RunLimit::default());
    assert_eq!(res.status, STEP_FINISHED);
    let (_, _, _, mut trace_back) = kernel.destroy_with_trace();
    trace_back.sync().unwrap();
    drop(trace_back);

    let expected_records = usize::try_from(res.processed_event_count).unwrap();
    let parsed_full = TraceLogReader::read_file(&trace_path).unwrap();
    assert_eq!(parsed_full.records.len(), expected_records);
    assert_eq!(parsed_full.truncated_tail_bytes, 0);

    // 異常終了を模擬し末尾へ 13 バイトの不完全レコードを追記 -> 端数破棄で復元できること。
    let mut f = OpenOptions::new().append(true).open(&trace_path).unwrap();
    f.write_all(&[0xAB; 13]).unwrap();
    drop(f);

    let parsed_partial = TraceLogReader::read_file(&trace_path).unwrap();
    assert_eq!(parsed_partial.records, parsed_full.records);
    assert_eq!(parsed_partial.truncated_tail_bytes, 13);

    // DS 4.3節ヘッダ違反検査（不正 record_size）。
    let mut bad_hdr = TraceHeader::new(1).to_le_bytes();
    bad_hdr[8..12].copy_from_slice(&44u32.to_le_bytes()); // 8の倍数でない
    assert_eq!(
        TraceLogReader::from_bytes(&bad_hdr),
        Err(ERR_SNAPSHOT_INVALID)
    );
}

#[test]
fn parquet_csv_binary_feeds_and_restore_determinism() {
    let temp = TempDirGuard::new("feeds");
    let records = sample_records();

    // Parquet 生成と読込
    let pq_path = temp.path.join("events.parquet");
    write_parquet_events(&pq_path, &records).expect("write parquet");
    let pq_feed = ParquetFeed::from_path(&pq_path).expect("read parquet");

    // バイナリ SoA 生成と読込
    let bin_path = temp.path.join("events.ekev");
    BinarySoaFeed::write_file(&bin_path, &records, 32).expect("write binary");
    let bin_feed = BinarySoaFeed::from_path(&bin_path).expect("read binary");

    // CSV 生成と読込
    let mut csv_text =
        String::from("timestamp_ns,sequence_id,stream_id,event_type,flags,payload_hex\n");
    for rec in &records {
        let hex: String = rec.payload.iter().map(|b| format!("{b:02x}")).collect();
        csv_text.push_str(&format!(
            "{},{},{},{},{},{hex}\n",
            rec.header.timestamp_ns,
            rec.header.sequence_id,
            rec.header.stream_id,
            rec.header.event_type,
            rec.header.flags
        ));
    }
    let csv_path = temp.path.join("events.csv");
    fs::write(&csv_path, csv_text).unwrap();
    let csv_feed = CsvFeed::from_path(&csv_path).expect("read csv");

    // 1. ParquetFeed で途中スナップショット → 最後まで完走 → 分岐後 restore → 再完走
    let mut snap_store = DiskSnapshotStore::open(&temp.path, "pq-run").unwrap();
    let trace_pq = DiskTraceSink::create(&temp.path, "pq-trace").unwrap();
    let k_pq = Kernel::create_with_trace(
        test_config(true),
        pq_feed,
        SimExecutionAdapter::new(5, 25_000, 2),
        OrderEveryTickStrategy,
        trace_pq,
    )
    .unwrap();
    let stop_mid = k_pq.run(RunLimit::default());
    assert_eq!(stop_mid.status, RUN_SNAPSHOT_REQUESTED);
    assert_eq!(k_pq.capture(&mut snap_store), 0);
    let end_pq = k_pq.run(RunLimit::default());
    assert_eq!(end_pq.status, STEP_FINISHED);
    let digest_pq = k_pq.state_digest().unwrap();
    let (_, _, _, mut trace_pq_done) = k_pq.destroy_with_trace();
    trace_pq_done.sync().unwrap();
    let trace_pq_bytes = fs::read(trace_pq_done.path()).unwrap();

    // 新規カーネルへスナップショットから復元して完走しても同一 state_digest になること
    let snap_blob = snap_store
        .load(stop_mid.now_ns, stop_mid.processed_event_count)
        .unwrap();
    let pq_feed_restored = ParquetFeed::from_path(&pq_path).expect("read parquet restored");
    let k_pq_restored = Kernel::create_with_trace(
        test_config(true),
        pq_feed_restored,
        SimExecutionAdapter::new(5, 25_000, 2),
        OrderEveryTickStrategy,
        DiskTraceSink::create(&temp.path, "pq-restored-trace").unwrap(),
    )
    .unwrap();
    assert_eq!(k_pq_restored.restore(&snap_blob), 0);
    let end_restored = k_pq_restored.run(RunLimit::default());
    assert_eq!(end_restored.status, STEP_FINISHED);
    assert_eq!(k_pq_restored.state_digest().unwrap(), digest_pq);

    // 2. BinarySoaFeed と CsvFeed の最終状態ハッシュおよびトレースファイルが ParquetFeed と完全一致すること
    let trace_bin = DiskTraceSink::create(&temp.path, "bin-trace").unwrap();
    let k_bin = Kernel::create_with_trace(
        test_config(true),
        bin_feed,
        SimExecutionAdapter::new(5, 25_000, 2),
        OrderEveryTickStrategy,
        trace_bin,
    )
    .unwrap();
    assert_eq!(
        k_bin.run(RunLimit::default()).status,
        RUN_SNAPSHOT_REQUESTED
    );
    assert_eq!(k_bin.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(k_bin.state_digest().unwrap(), digest_pq);
    let (_, _, _, mut trace_bin_done) = k_bin.destroy_with_trace();
    trace_bin_done.sync().unwrap();
    assert_eq!(fs::read(trace_bin_done.path()).unwrap(), trace_pq_bytes);

    let trace_csv = DiskTraceSink::create(&temp.path, "csv-trace").unwrap();
    let k_csv = Kernel::create_with_trace(
        test_config(true),
        csv_feed,
        SimExecutionAdapter::new(5, 25_000, 2),
        OrderEveryTickStrategy,
        trace_csv,
    )
    .unwrap();
    assert_eq!(
        k_csv.run(RunLimit::default()).status,
        RUN_SNAPSHOT_REQUESTED
    );
    assert_eq!(k_csv.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(k_csv.state_digest().unwrap(), digest_pq);
    let (_, _, _, mut trace_csv_done) = k_csv.destroy_with_trace();
    trace_csv_done.sync().unwrap();
    assert_eq!(fs::read(trace_csv_done.path()).unwrap(), trace_pq_bytes);
}

#[test]
fn parquet_supports_high_bit_unsigned_ids_and_validates_schema() {
    let temp = TempDirGuard::new("parquet-u64-u32");
    let pq_path = temp.path.join("high_bits.parquet");
    let records = vec![EventInputRecord {
        header: EventHeader {
            timestamp_ns: 1_000,
            sequence_id: u64::MAX - 5,
            stream_id: 0xFFFF_FEFF,
            event_type: event_type::TICK,
            flags: 0,
            payload_idx: 0,
        },
        payload: vec![1, 2, 3, 4],
    }];
    write_parquet_events(&pq_path, &records).expect("write high-bit parquet");
    let mut feed = ParquetFeed::from_path(&pq_path).expect("read high-bit parquet");
    let mut hdr = EventHeader::default();
    let mut pl = [0u8; 32];
    feed.pop_next(&mut hdr, &mut pl).expect("pop");
    assert_eq!(hdr.sequence_id, u64::MAX - 5);
    assert_eq!(hdr.stream_id, 0xFFFF_FEFF);
    assert_eq!(&pl[..4], &[1, 2, 3, 4]);

    // 誤スキーマ（列不足・列名不一致）の Parquet は拒否されること
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;
    let bad_path = temp.path.join("wrong_schema.parquet");
    let bad_schema = Arc::new(
        parse_message_type("message bad_input { REQUIRED INT64 ts; REQUIRED INT64 seq; }").unwrap(),
    );
    let file = fs::File::create(&bad_path).unwrap();
    let props = Arc::new(WriterProperties::builder().build());
    let writer = SerializedFileWriter::new(file, bad_schema, props).unwrap();
    writer.close().unwrap();
    assert_eq!(
        ParquetFeed::from_path(&bad_path).unwrap_err(),
        ERR_PORT_FAILURE
    );
}

#[test]
fn hardening_rejects_corrupt_exec_state_oversized_payload_and_bad_trace() {
    // 1. decode_exec_state: 32バイト入力で count = u32::MAX を指定しても OOM せず Err を返す
    let exec = SimExecutionAdapter::default();
    let mut corrupt = Vec::with_capacity(32);
    corrupt.extend_from_slice(b"EKEX");
    corrupt.extend_from_slice(&u32::MAX.to_le_bytes());
    corrupt.extend_from_slice(&[0u8; 24]);
    assert_eq!(
        exec.validate_state(&corrupt),
        Err(PortError(ERR_PORT_FAILURE))
    );

    // 2. CSV 先頭に空行・# コメントがあってもヘッダ行をスキップできること
    let csv = CsvFeed::from_str_csv(
        "\n# leading comment\ntimestamp_ns,sequence_id,stream_id,event_type,flags,payload_hex\n100,1,0,1,0,0a0b\n",
    )
    .expect("csv with leading comment");
    let mut inner = csv.into_inner();
    assert_eq!(inner.peek_next_timestamp(), Ok(Some(100)));

    // 3. ペイロードがバッファ長や stride を超える場合は切り詰めず失敗すること
    let mut hdr = EventHeader::default();
    let mut small_buf = [0u8; 1];
    assert_eq!(
        inner.pop_next(&mut hdr, &mut small_buf),
        Err(PortError(ERR_PORT_FAILURE))
    );
    let temp = TempDirGuard::new("oversized");
    let too_big_rec = vec![EventInputRecord {
        header: hdr,
        payload: vec![1, 2, 3, 4],
    }];
    assert_eq!(
        BinarySoaFeed::write_file(temp.path.join("too_big.ekbin"), &too_big_rec, 2),
        Err(ERR_PORT_FAILURE)
    );

    // 4. DiskTraceSink / DiskSnapshotStore / MemorySnapshotStore は不正 run_id で統一して ERR_INVALID_ARGUMENT
    assert_eq!(
        MemorySnapshotStore::new("bad_id").unwrap_err(),
        ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        DiskSnapshotStore::open(&temp.path, "bad_id").unwrap_err(),
        ERR_INVALID_ARGUMENT
    );
    assert_eq!(
        DiskTraceSink::create(&temp.path, "bad_id").unwrap_err(),
        ERR_INVALID_ARGUMENT
    );

    // 5. TraceRecord: HashPresent == 0 なのに state_hash != 0 のレコードを拒否すること
    let mut raw_rec = [0u8; TraceRecord::SIZE];
    raw_rec[24..32].copy_from_slice(&42u64.to_le_bytes());
    assert!(TraceRecord::from_le_bytes(&raw_rec).is_none());
    let mut raw_log = Vec::from(TraceHeader::new(1).to_le_bytes());
    raw_log.extend_from_slice(&raw_rec);
    assert_eq!(
        TraceLogReader::from_bytes(&raw_log).unwrap_err(),
        ERR_SNAPSHOT_INVALID
    );
}

#[test]
fn sim_execution_produces_ds_fill_layout_and_feeds_preserve_standard_payloads() {
    use ek_core::Prng;

    // 1. SimExecutionAdapter が EK-DS-001 2.4節の標準 Fill レイアウトを出力すること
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
        ek_core::EventRecord {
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
    assert_eq!(u64::from_le_bytes(fill_pl[0..8].try_into().unwrap()), 42);
    assert_eq!(u32::from_le_bytes(fill_pl[8..12].try_into().unwrap()), 0);
    assert_eq!(fill_pl[12] as i8, 1);
    assert_eq!(&fill_pl[13..16], &[0u8; 3]);
    assert_eq!(
        i64::from_le_bytes(fill_pl[16..24].try_into().unwrap()),
        12_345
    );
    assert_eq!(i64::from_le_bytes(fill_pl[24..32].try_into().unwrap()), 7);
    assert_eq!(i64::from_le_bytes(fill_pl[32..40].try_into().unwrap()), 0);
    assert_eq!(&fill_pl[40..64], &[0u8; 24]);

    // 2. DS 2.4節の 64B 標準市場イベント（Tick/Bar/BookUpdate(3段)/Indicator/Timer）を
    // CsvFeed / BinarySoaFeed / ParquetFeed がビット単位で往復できること
    let mut tick_pl = [0u8; 64];
    tick_pl[0..4].copy_from_slice(&1u32.to_le_bytes());
    tick_pl[4] = (-1i8) as u8;
    tick_pl[8..16].copy_from_slice(&15_000i64.to_le_bytes());
    tick_pl[16..24].copy_from_slice(&5i64.to_le_bytes());

    let mut bar_pl = [0u8; 64];
    bar_pl[0..4].copy_from_slice(&1u32.to_le_bytes());
    bar_pl[8..16].copy_from_slice(&100i64.to_le_bytes());
    bar_pl[16..24].copy_from_slice(&120i64.to_le_bytes());
    bar_pl[24..32].copy_from_slice(&90i64.to_le_bytes());
    bar_pl[32..40].copy_from_slice(&110i64.to_le_bytes());
    bar_pl[40..48].copy_from_slice(&500i64.to_le_bytes());

    let mut book_pl = [0u8; 64];
    book_pl[0..4].copy_from_slice(&1u32.to_le_bytes());
    book_pl[4] = 3; // level_count = 3 (64B 上限)
    book_pl[5] = 1; // IsSnapshot
    book_pl[6..8].copy_from_slice(&0b101u16.to_le_bytes()); // Ask, Bid, Ask
    for i in 0..3usize {
        let base = 8 + i * 16;
        book_pl[base..base + 8].copy_from_slice(&(10_000 + i as i64).to_le_bytes());
        book_pl[base + 8..base + 16].copy_from_slice(&((i + 1) as i64 * 10).to_le_bytes());
    }

    let mut ind_pl = [0u8; 64];
    ind_pl[0..4].copy_from_slice(&1u32.to_le_bytes());
    ind_pl[4..8].copy_from_slice(&7u32.to_le_bytes());
    ind_pl[8..16].copy_from_slice(&420_000i64.to_le_bytes());
    ind_pl[16..20].copy_from_slice(&(-4i32).to_le_bytes());
    ind_pl[20..24].copy_from_slice(&14u32.to_le_bytes());

    let mut timer_pl = [0u8; 64];
    timer_pl[0..8].copy_from_slice(&99u64.to_le_bytes());
    timer_pl[8..16].copy_from_slice(&777u64.to_le_bytes());

    let market_recs: Vec<EventInputRecord> = [
        (event_type::TICK, tick_pl),
        (event_type::BAR, bar_pl),
        (event_type::BOOK_UPDATE, book_pl),
        (event_type::INDICATOR, ind_pl),
        (event_type::TIMER, timer_pl),
    ]
    .into_iter()
    .enumerate()
    .map(|(idx, (et, pl))| EventInputRecord {
        header: EventHeader {
            timestamp_ns: (idx as i64 + 1) * 100,
            sequence_id: idx as u64 + 1,
            stream_id: 0,
            event_type: et,
            flags: 0,
            payload_idx: 0,
        },
        payload: pl.to_vec(),
    })
    .collect();

    let temp = TempDirGuard::new("std-payloads");
    let pq_path = temp.path.join("std.parquet");
    let bin_path = temp.path.join("std.ekbin");
    write_parquet_events(&pq_path, &market_recs).unwrap();
    BinarySoaFeed::write_file(&bin_path, &market_recs, 64).unwrap();
    let mut csv_text =
        String::from("timestamp_ns,sequence_id,stream_id,event_type,flags,payload_hex\n");
    for rec in &market_recs {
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

    let mut feeds: [Box<dyn EventFeedPort>; 3] = [
        Box::new(ParquetFeed::from_path(&pq_path).unwrap()),
        Box::new(BinarySoaFeed::from_path(&bin_path).unwrap()),
        Box::new(CsvFeed::from_str_csv(&csv_text).unwrap()),
    ];
    for feed in &mut feeds {
        for expected in &market_recs {
            let mut hdr = EventHeader::default();
            let mut pl = [0u8; 64];
            feed.pop_next(&mut hdr, &mut pl).unwrap();
            assert_eq!(hdr, expected.header);
            assert_eq!(pl.as_slice(), expected.payload.as_slice());
        }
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

struct HybridE2eStrategy {
    single_seen: Vec<(i64, u32, u16)>,
    batch_groups: Vec<Vec<(i64, u32, u16)>>,
    fills_decoded: u32,
}

impl HybridE2eStrategy {
    fn new() -> Self {
        Self {
            single_seen: Vec::new(),
            batch_groups: Vec::new(),
            fills_decoded: 0,
        }
    }

    fn handle_record(&mut self, ctx: &mut Context<'_>, ev: EventRecord<'_>) -> StrategyStatus {
        let mut tick_count = u32::from_le_bytes(ctx.strategy_arena()[8..12].try_into().unwrap());
        let mut fill_count = u32::from_le_bytes(ctx.strategy_arena()[12..16].try_into().unwrap());

        if ev.header.event_type == event_type::TICK {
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
            fill_count += 1;
            self.fills_decoded += 1;
            // EK-DS-001 2.4 Fill 標準レイアウトを復号して整合検証する。
            let side = ev.payload[12] as i8;
            let fill_price = i64::from_le_bytes(ev.payload[16..24].try_into().unwrap());
            let fill_qty = i64::from_le_bytes(ev.payload[24..32].try_into().unwrap());
            assert_eq!(side, 1);
            assert_eq!(fill_price, 25_000);
            assert_eq!(fill_qty, 2);
            ctx.strategy_arena()[16..24].copy_from_slice(&fill_price.to_le_bytes());
        } else {
            panic!(
                "non-subscribed event reached strategy: {}",
                ev.header.event_type
            );
        }

        let arena = ctx.strategy_arena();
        arena[8..12].copy_from_slice(&tick_count.to_le_bytes());
        arena[12..16].copy_from_slice(&fill_count.to_le_bytes());
        0
    }
}

impl Strategy for HybridE2eStrategy {
    fn on_event(&mut self, ctx: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        self.single_seen.push((
            event.header.timestamp_ns,
            event.header.stream_id,
            event.header.event_type,
        ));
        self.handle_record(ctx, event)
    }

    fn on_events(
        &mut self,
        ctx: &mut Context<'_>,
        headers: &[EventHeader],
        payloads: &[u8],
        payload_stride: usize,
    ) -> StrategyStatus {
        self.batch_groups.push(
            headers
                .iter()
                .map(|h| (h.timestamp_ns, h.stream_id, h.event_type))
                .collect(),
        );
        for (idx, &header) in headers.iter().enumerate() {
            let start = idx * payload_stride;
            let payload = &payloads[start..start + payload_stride];
            let rc = self.handle_record(ctx, EventRecord { header, payload });
            if rc != 0 {
                return rc;
            }
        }
        0
    }
}

#[test]
fn e2e_multi_feed_batch_mask_sim_exec_snapshot_trace_roundtrip() {
    use ek_core::event_type_bit;

    let temp = TempDirGuard::new("e2e-full");
    let make_rec = |ts: i64, seq: u64, stream_id: u32, et: u16, fl: u16| -> EventInputRecord {
        let mut payload = vec![0u8; 64];
        payload[0..4].copy_from_slice(&1u32.to_le_bytes());
        payload[8..16].copy_from_slice(&ts.to_le_bytes());
        EventInputRecord {
            header: EventHeader {
                timestamp_ns: ts,
                sequence_id: seq,
                stream_id,
                event_type: et,
                flags: fl,
                payload_idx: 0,
            },
            payload,
        }
    };

    // 3種の異種ディスクフィード（同時刻 t=200/400・非購読種別・SnapshotTrigger 混在）
    let pq_recs = vec![
        make_rec(100, 1, 0, event_type::TICK, 0),
        make_rec(200, 2, 0, event_type::BAR, 0),
        make_rec(300, 3, 0, event_type::BOOK_UPDATE, flags::SNAPSHOT_TRIGGER),
        make_rec(400, 4, 0, event_type::TIMER, 0),
    ];
    let bin_recs = vec![
        make_rec(150, 1, 1, event_type::TICK, 0),
        make_rec(200, 2, 1, event_type::TICK, 0),
        make_rec(350, 3, 1, event_type::INDICATOR, 0),
    ];
    let csv_recs = vec![
        make_rec(200, 1, 2, event_type::TICK, 0),
        make_rec(400, 2, 2, event_type::TICK, 0),
    ];

    let pq_path = temp.path.join("s0.parquet");
    let bin_path = temp.path.join("s1.ekbin");
    let csv_path = temp.path.join("s2.csv");
    write_parquet_events(&pq_path, &pq_recs).unwrap();
    BinarySoaFeed::write_file(&bin_path, &bin_recs, 64).unwrap();
    fs::write(&csv_path, records_to_csv(&csv_recs)).unwrap();

    let mut cfg = test_config(true);
    cfg.payload_record_size = 64;
    cfg.strategy_event_mask = event_type_bit(event_type::TICK) | event_type_bit(event_type::FILL);
    cfg.strategy_batch_size = 3;

    let open_feeds = || -> Vec<Box<dyn EventFeedPort>> {
        vec![
            Box::new(ParquetFeed::from_path(&pq_path).unwrap()),
            Box::new(BinarySoaFeed::from_path(&bin_path).unwrap()),
            Box::new(CsvFeed::from_path(&csv_path).unwrap()),
        ]
    };

    let mut snap_store = DiskSnapshotStore::open(&temp.path, "e2e-snap").unwrap();
    let trace_sink = DiskTraceSink::create(&temp.path, "e2e-trace-1").unwrap();
    let kernel = Kernel::create_multi_with_trace(
        cfg,
        open_feeds(),
        SimExecutionAdapter::new(5, 25_000, 2),
        HybridE2eStrategy::new(),
        trace_sink,
    )
    .unwrap();
    assert_eq!(kernel.init_strategy_arena(0, b"ADPT-E2E"), 0);

    // 1. BOOK_UPDATE@300 (非購読・SNAPSHOT_TRIGGER) で一時停止し v2.0 スナップショット保存
    let stop_mid = kernel.run(RunLimit::default());
    assert_eq!(stop_mid.status, RUN_SNAPSHOT_REQUESTED);
    assert_eq!(stop_mid.now_ns, 300);
    assert_eq!(kernel.capture(&mut snap_store), 0);

    let end_primary = kernel.run(RunLimit::default());
    assert_eq!(end_primary.status, STEP_FINISHED);
    let expected_digest = kernel.state_digest().unwrap();
    let mut expected_arena = vec![0u8; 32];
    assert_eq!(kernel.read_strategy_arena(0, &mut expected_arena), 0);
    assert_eq!(&expected_arena[0..8], b"ADPT-E2E");
    assert_eq!(
        u32::from_le_bytes(expected_arena[8..12].try_into().unwrap()),
        5
    );
    assert_eq!(
        u32::from_le_bytes(expected_arena[12..16].try_into().unwrap()),
        5
    );
    assert_eq!(
        i64::from_le_bytes(expected_arena[16..24].try_into().unwrap()),
        25_000
    );

    let (_, _, strat_done, mut trace_done) = kernel.destroy_with_trace();
    trace_done.sync().unwrap();
    let parsed_trace = TraceLogReader::read_file(trace_done.path()).unwrap();
    assert_eq!(
        parsed_trace.records.len(),
        usize::try_from(end_primary.processed_event_count).unwrap()
    );
    // TICK/FILL のみがバッチ配送され、非購読イベントは到達していないこと
    assert!(strat_done.single_seen.is_empty());
    assert!(!strat_done.batch_groups.is_empty());
    assert_eq!(strat_done.fills_decoded, 5);

    // 2. 新規カーネルへスナップショット復元し step() + run() ハイブリッドで完走一致すること
    let blob = snap_store
        .load(stop_mid.now_ns, stop_mid.processed_event_count)
        .unwrap();
    let kernel2 = Kernel::create_multi_with_trace(
        cfg,
        open_feeds(),
        SimExecutionAdapter::new(5, 25_000, 2),
        HybridE2eStrategy::new(),
        DiskTraceSink::create(&temp.path, "e2e-trace-2").unwrap(),
    )
    .unwrap();
    assert_eq!(kernel2.restore(&blob), 0);
    let _ = kernel2.step(); // 単発 step() (非購読 INDICATOR@350 または次イベント)
    let end_restored = kernel2.run(RunLimit::default());
    assert_eq!(end_restored.status, STEP_FINISHED);
    assert_eq!(
        end_restored.processed_event_count,
        end_primary.processed_event_count
    );
    assert_eq!(kernel2.state_digest().unwrap(), expected_digest);
    let mut restored_arena = vec![0u8; 32];
    assert_eq!(kernel2.read_strategy_arena(0, &mut restored_arena), 0);
    assert_eq!(restored_arena, expected_arena);
}
