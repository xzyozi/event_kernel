//! イベント種別の範囲（TR-029、TR-030、EK-DS-001 2.4節）。
//!
//! 観測（1〜15）、アクションの到達（16）、応答（17〜31）を、表に名前があるかどうかによらず扱えること。

mod common;

use common::*;
use ek_core::*;

/// 表に名前のない観測の種別。
const OBSERVATION_KIND: u16 = 7;
/// 表に名前のない応答の種別。
const RESPONSE_KIND: u16 = 25;

#[test]
fn classification_covers_the_reserved_ranges() {
    assert!(event_type::is_observation(1));
    assert!(event_type::is_observation(15));
    assert!(!event_type::is_observation(0));
    assert!(!event_type::is_observation(16));
    assert!(!event_type::is_response(16));
    assert!(event_type::is_response(17));
    assert!(event_type::is_response(31));
    assert!(!event_type::is_response(32));
}

#[test]
fn strategy_notification_follows_the_response_range_and_the_mask() {
    let all = DEFAULT_STRATEGY_EVENT_MASK;
    let only_response = event_type_bit(RESPONSE_KIND);
    let only_observation = event_type_bit(OBSERVATION_KIND);
    assert!(should_notify_strategy(all, OBSERVATION_KIND));
    assert!(should_notify_strategy(all, RESPONSE_KIND));
    assert!(should_notify_strategy(only_response, RESPONSE_KIND));
    assert!(!should_notify_strategy(only_observation, RESPONSE_KIND));
    assert!(!should_notify_strategy(all, event_type::ACTION_ARRIVAL));
    assert!(!should_notify_strategy(all, 32));
}

/// 時刻 10 の観測で遅延 5 のアクションを出し、到達（時刻 15）に `ack_type` の応答を返す実行。
fn run_with_ack_type(ack_type: u16) -> (TestKernel, StepResult) {
    let mut exec = FillNextExec::new();
    exec.ack_type = ack_type;
    let mut strategy = RecordingStrategy::new();
    strategy.submit_on = Some((10, 5));
    let feed = VecFeed::ticks(&[10, 20]);
    let kernel = Kernel::create(config(), feed, exec, strategy).unwrap();
    let result = kernel.run(RunLimit::default());
    (kernel, result)
}

#[test]
fn every_response_kind_is_accepted_and_reaches_the_strategy() {
    for kind in 17..=31u16 {
        let (kernel, result) = run_with_ack_type(kind);
        assert_eq!(result.status, STEP_FINISHED, "kind {kind}");
        assert_eq!(kernel.state(), HandleState::Finished, "kind {kind}");
        let delivered = seen(&kernel).iter().filter(|e| e.0 == kind).count();
        assert!(delivered >= 1, "kind {kind}");
    }
}

#[test]
fn response_kind_reaches_the_strategy_on_the_action_stream() {
    let (kernel, result) = run_with_ack_type(RESPONSE_KIND);
    assert_eq!(result.status, STEP_FINISHED);
    let got: Vec<_> = seen(&kernel)
        .into_iter()
        .filter(|e| e.0 == RESPONSE_KIND)
        .collect();
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].1, got[0].3), (15, ACTION_STREAM_ID));
}

#[test]
fn result_kinds_outside_the_response_range_are_port_failures() {
    for kind in [0u16, 1, 15, 16, 32, 100] {
        let (kernel, result) = run_with_ack_type(kind);
        assert_eq!(result.status, ERR_PORT_FAILURE, "kind {kind}");
        assert_eq!(kernel.state(), HandleState::Poisoned, "kind {kind}");
    }
}

/// 位置を戻せるフィード。すべてのイベントが同じ種別を持つ。
struct KindFeed {
    events: Vec<EventHeader>,
    next: usize,
}

impl KindFeed {
    fn new(kind: u16, timestamps: &[i64]) -> Self {
        let events = timestamps
            .iter()
            .enumerate()
            .map(|(i, &timestamp_ns)| EventHeader {
                timestamp_ns,
                sequence_id: i as u64,
                stream_id: 0,
                event_type: kind,
                flags: 0,
                payload_idx: 0,
            })
            .collect();
        Self { events, next: 0 }
    }
}

impl EventFeedPort for KindFeed {
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError> {
        Ok(self.events.get(self.next).map(|h| h.timestamp_ns))
    }

    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError> {
        let event = *self.events.get(self.next).ok_or(PortError(1))?;
        *header = event;
        payload[..8].copy_from_slice(&event.timestamp_ns.to_le_bytes());
        self.next += 1;
        Ok(())
    }

    fn position(&self, out: &mut [u8]) -> Result<FeedPosition, PortError> {
        out[..8].copy_from_slice(&(self.next as u64).to_le_bytes());
        Ok(FeedPosition {
            seekable: true,
            len: 8,
        })
    }

    fn validate_position(&self, token: &[u8]) -> Result<(), PortError> {
        let bytes: [u8; 8] = token.try_into().map_err(|_| PortError(2))?;
        if u64::from_le_bytes(bytes) as usize > self.events.len() {
            return Err(PortError(3));
        }
        Ok(())
    }

    fn seek(&mut self, token: &[u8]) -> Result<(), PortError> {
        let bytes: [u8; 8] = token.try_into().map_err(|_| PortError(2))?;
        self.next = u64::from_le_bytes(bytes) as usize;
        Ok(())
    }
}

/// アクションの到達に、`RESPONSE_KIND` の応答を 1 件返す。状態を持たない。
struct EchoExec {
    pending: Option<i64>,
}

impl EnvironmentPort for EchoExec {
    fn on_arrival(&mut self, event: EventRecord<'_>, _rng: &mut Prng) -> Result<(), PortError> {
        self.pending = Some(event.header.timestamp_ns);
        Ok(())
    }

    fn on_observation(
        &mut self,
        _event: EventRecord<'_>,
        _history: HistoryView<'_>,
        _rng: &mut Prng,
    ) -> Result<(), PortError> {
        Ok(())
    }

    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        _payload: &mut [u8],
    ) -> Result<bool, PortError> {
        let Some(timestamp_ns) = self.pending.take() else {
            return Ok(false);
        };
        *header = EventHeader {
            timestamp_ns,
            event_type: RESPONSE_KIND,
            ..EventHeader::default()
        };
        Ok(true)
    }
}

/// 最初の観測で、遅延 5 のアクションを 1 件出す。状態を持たない。
struct SubmitFirst;

impl Strategy for SubmitFirst {
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        let header = event.header;
        if header.sequence_id == 0 && event_type::is_observation(header.event_type) {
            let action = Action {
                action_kind: 1,
                latency_ns: 5,
                payload: &[9],
            };
            let _ = context.submit_action(&action);
        }
        0
    }
}

struct MemPort {
    blobs: Vec<Vec<u8>>,
}

impl SnapshotPort for MemPort {
    fn store(
        &mut self,
        blob: &[u8],
        _logical_time_ns: i64,
        _event_count: u64,
    ) -> Result<(), PortError> {
        self.blobs.push(blob.to_vec());
        Ok(())
    }
}

type KindKernel = Kernel<KindFeed, EchoExec, SubmitFirst>;

/// 時刻 10 の観測と時刻 15 の到達を処理した時点で `capture` する。
/// この時点で、履歴に種別 7、フィードの先頭に種別 7、アクションキューに種別 25 の応答が入っている。
fn checkpoint() -> (KindKernel, Vec<u8>) {
    let feed = KindFeed::new(OBSERVATION_KIND, &[10, 20, 30, 40]);
    let kernel = Kernel::create(config(), feed, EchoExec { pending: None }, SubmitFirst).unwrap();
    let stopped = kernel.run(RunLimit { max_events: 2 });
    assert_eq!(stopped.status, RUN_LIMIT_REACHED);
    let mut port = MemPort { blobs: Vec::new() };
    assert_eq!(kernel.capture(&mut port), OK);
    (kernel, port.blobs.remove(0))
}

fn read_u16(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap())
}

fn read_u64(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

/// `ACTION_QUEUE`（`section_id` 6）の先頭イベントの `event_type` を書き換え、
/// 本体のハッシュを計算し直す（EK-DS-001 2.2節、2.3節）。
fn with_queue_kind(blob: &[u8], kind: u16) -> Vec<u8> {
    let mut out = blob.to_vec();
    let mut pos = SNAPSHOT_HEADER_SIZE;
    while read_u16(&out, pos) != 6 {
        pos += 16 + read_u64(&out, pos + 8) as usize;
    }
    // セクションヘッダ 16 バイト、要素数 8 バイト、イベントヘッダ内の `event_type` のオフセット 20。
    let at = pos + 16 + 8 + 20;
    out[at..at + 2].copy_from_slice(&kind.to_le_bytes());
    let digest = sha256(&out[SNAPSHOT_HEADER_SIZE..]);
    out[24..56].copy_from_slice(&digest);
    out
}

#[test]
fn unnamed_kinds_survive_capture_and_restore() {
    let (kernel, blob) = checkpoint();
    let at_checkpoint = kernel.state_digest().unwrap();

    assert_eq!(kernel.run(RunLimit::default()).status, STEP_FINISHED);
    let finished = kernel.state_digest().unwrap();
    assert_ne!(finished, at_checkpoint);

    assert_eq!(kernel.restore(&blob), OK);
    assert_eq!(kernel.state(), HandleState::Ready);
    assert_eq!(kernel.state_digest().unwrap(), at_checkpoint);

    assert_eq!(kernel.run(RunLimit::default()).status, STEP_FINISHED);
    assert_eq!(kernel.state_digest().unwrap(), finished);
}

#[test]
fn restore_checks_event_kinds_against_the_reserved_ranges() {
    let (kernel, blob) = checkpoint();
    for kind in [0u16, 32, 100] {
        let status = kernel.restore(&with_queue_kind(&blob, kind));
        assert_eq!(status, ERR_SNAPSHOT_INVALID, "kind {kind}");
    }
    for kind in [19u16, 31] {
        let status = kernel.restore(&with_queue_kind(&blob, kind));
        assert_eq!(status, OK, "kind {kind}");
    }
}
