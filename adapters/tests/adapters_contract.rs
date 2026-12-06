use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use ek_adapters::{
    BinarySoaFeed, CsvFeed, DiskSnapshotStore, DiskTraceSink, EventInputRecord,
    MemorySnapshotStore, TraceLogReader, VecFeedAdapter, validate_run_id,
};
#[cfg(feature = "parquet")]
use ek_adapters::{ParquetFeed, write_parquet_events};
use ek_core::{
    Action, Context, ERR_INVALID_ARGUMENT, ERR_PORT_FAILURE, ERR_SNAPSHOT_INVALID, ERR_SNAPSHOT_IO,
    EnvironmentPort, EventFeedPort, EventHeader, EventRecord, Kernel, KernelConfig, PortError,
    Prng, RUN_SNAPSHOT_REQUESTED, RunLimit, STEP_FINISHED, SnapshotPort, Strategy, StrategyStatus,
    TraceHeader, TraceRecord, event_type, flags,
};

#[derive(Clone, Default)]
struct TestEchoEnv {
    delay_ns: i64,
    pending: VecDeque<(EventHeader, Vec<u8>)>,
}

impl TestEchoEnv {
    fn new(delay_ns: i64) -> Self {
        Self {
            delay_ns,
            pending: VecDeque::new(),
        }
    }
}

impl EnvironmentPort for TestEchoEnv {
    fn on_arrival(&mut self, event: EventRecord<'_>, rng: &mut Prng) -> Result<(), PortError> {
        let _rnd = rng.next_u64();
        let mut hdr = event.header;
        hdr.timestamp_ns = event.header.timestamp_ns.saturating_add(self.delay_ns);
        hdr.event_type = 19; // 汎用応答（17〜31）
        hdr.payload_idx = 0;
        self.pending.push_back((hdr, event.payload.to_vec()));
        Ok(())
    }

    fn on_observation(
        &mut self,
        _event: EventRecord<'_>,
        _history: ek_core::HistoryView<'_>,
        _rng: &mut Prng,
    ) -> Result<(), PortError> {
        Ok(())
    }

    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        payload: &mut [u8],
    ) -> Result<bool, PortError> {
        let Some((hdr, pl)) = self.pending.pop_front() else {
            return Ok(false);
        };
        *header = hdr;
        payload.fill(0);
        let n = payload.len().min(pl.len());
        payload[..n].copy_from_slice(&pl[..n]);
        Ok(true)
    }

    fn capture_state(&self, out: &mut [u8]) -> Result<usize, PortError> {
        if out.len() < 8 {
            return Err(PortError(ERR_PORT_FAILURE));
        }
        out[..8].copy_from_slice(&(self.pending.len() as u64).to_le_bytes());
        Ok(8)
    }

    fn validate_state(&self, state: &[u8]) -> Result<(), PortError> {
        if state.len() != 8 {
            return Err(PortError(ERR_PORT_FAILURE));
        }
        Ok(())
    }

    fn restore_state(&mut self, state: &[u8]) -> Result<(), PortError> {
        if state.len() != 8 {
            return Err(PortError(ERR_PORT_FAILURE));
        }
        self.pending.clear();
        Ok(())
    }
}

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
        prng_seed: 12345,
        env_state_max_bytes: 1024,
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
        TestEchoEnv::new(5),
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
        TestEchoEnv::new(5),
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

#[cfg(feature = "parquet")]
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
        TestEchoEnv::new(5),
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
        TestEchoEnv::new(5),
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
        TestEchoEnv::new(5),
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
        TestEchoEnv::new(5),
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

#[cfg(feature = "parquet")]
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
fn hardening_rejects_oversized_payload_and_bad_trace() {
    // 1. CSV 先頭に空行・# コメントがあってもヘッダ行をスキップできること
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

#[cfg(feature = "parquet")]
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

#[cfg(feature = "parquet")]
struct HybridE2eStrategy {
    single_seen: Vec<(i64, u32, u16)>,
    batch_groups: Vec<Vec<(i64, u32, u16)>>,
    fills_decoded: u32,
}

#[cfg(feature = "parquet")]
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
        } else if ev.header.event_type == 19 {
            fill_count += 1;
            self.fills_decoded += 1;
            let val = i64::from_le_bytes(ev.payload[0..8].try_into().unwrap());
            ctx.strategy_arena()[16..24].copy_from_slice(&val.to_le_bytes());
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

#[cfg(feature = "parquet")]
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

#[cfg(feature = "parquet")]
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
    cfg.strategy_event_mask = event_type_bit(event_type::TICK) | event_type_bit(19);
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
        TestEchoEnv::new(5),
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
        TestEchoEnv::new(5),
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
