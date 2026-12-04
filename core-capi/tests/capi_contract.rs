//! C ABI 契約テスト（TR-IF-001〜TR-IF-005、V-03 / V-04 / V-06）。

use core::ffi::c_void;
use core::mem::size_of;

use ek_capi::{
    EK_CAPI_ABI_MAJOR, EK_CAPI_ABI_MINOR, EK_DEFAULT_STRATEGY_EVENT_MASK, EK_ERR_INVALID_ARGUMENT,
    EK_ERR_PANIC, EK_ERR_POISONED, EK_ERR_REENTRANT, EK_ERR_STRATEGY_FAILURE, EK_OK,
    EK_RUN_LIMIT_REACHED, EK_STEP_FINISHED, EkAction, EkEventHeader, EkExecVTable, EkFeedVTable,
    EkKernelConfig, EkKernelHandle, EkPrng, EkSnapVTable, EkStepResult, EkStrategyCtx,
    EkStrategyVTable, ek_capi_abi_version, ek_kernel_capture, ek_kernel_create, ek_kernel_destroy,
    ek_kernel_init_strategy_arena, ek_kernel_read_strategy_arena, ek_kernel_restore, ek_kernel_run,
    ek_kernel_state_digest, ek_kernel_step, ek_kernel_submit_action, ek_prng_next_u64,
};

struct FeedData {
    timestamps: Vec<i64>,
    pos: usize,
}

unsafe extern "C-unwind" fn feed_peek(
    user_data: *mut c_void,
    out_has_next: *mut u8,
    out_timestamp_ns: *mut i64,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut FeedData) };
    if data.pos < data.timestamps.len() {
        unsafe {
            *out_has_next = 1;
            *out_timestamp_ns = data.timestamps[data.pos];
        }
    } else {
        unsafe {
            *out_has_next = 0;
        }
    }
    0
}

unsafe extern "C-unwind" fn feed_pop(
    user_data: *mut c_void,
    out_header: *mut EkEventHeader,
    _out_payload: *mut u8,
    _payload_cap: usize,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut FeedData) };
    let ts = data.timestamps[data.pos];
    let seq = (data.pos + 1) as u64;
    data.pos += 1;
    unsafe {
        *out_header = EkEventHeader {
            timestamp_ns: ts,
            sequence_id: seq,
            stream_id: 0,
            event_type: 1,
            flags: 0,
            payload_idx: 0,
        };
    }
    0
}

unsafe extern "C-unwind" fn feed_position(
    user_data: *mut c_void,
    out_seekable: *mut u8,
    out_token: *mut u8,
    token_cap: usize,
    out_token_len: *mut usize,
) -> i32 {
    let data = unsafe { &*(user_data as *const FeedData) };
    if token_cap < 8 {
        return -1;
    }
    let bytes = (data.pos as u64).to_le_bytes();
    unsafe {
        core::ptr::copy_nonoverlapping(bytes.as_ptr(), out_token, 8);
        *out_seekable = 1;
        *out_token_len = 8;
    }
    0
}

unsafe extern "C-unwind" fn feed_seek(
    user_data: *mut c_void,
    token_ptr: *const u8,
    token_len: usize,
) -> i32 {
    if token_len != 8 {
        return -1;
    }
    let mut buf = [0u8; 8];
    unsafe {
        core::ptr::copy_nonoverlapping(token_ptr, buf.as_mut_ptr(), 8);
    }
    let data = unsafe { &mut *(user_data as *mut FeedData) };
    data.pos = u64::from_le_bytes(buf) as usize;
    0
}

struct ExecData {
    pending: Option<(i64, u64)>,
    seq: u64,
}

unsafe extern "C-unwind" fn exec_on_arrival(
    user_data: *mut c_void,
    header: *const EkEventHeader,
    _payload: *const u8,
    _payload_len: usize,
    prng: *mut EkPrng,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut ExecData) };
    let mut r = 0u64;
    assert_eq!(unsafe { ek_prng_next_u64(prng, &mut r) }, EK_OK);
    data.seq += 1;
    let h = unsafe { &*header };
    data.pending = Some((h.timestamp_ns + 5, r));
    0
}

unsafe extern "C-unwind" fn exec_on_market(
    _user_data: *mut c_void,
    _header: *const EkEventHeader,
    _payload: *const u8,
    _payload_len: usize,
    _history_headers: *const EkEventHeader,
    _history_len: u32,
    _prng: *mut EkPrng,
) -> i32 {
    0
}

unsafe extern "C-unwind" fn exec_poll(
    user_data: *mut c_void,
    out_has_result: *mut u8,
    out_header: *mut EkEventHeader,
    out_payload: *mut u8,
    payload_cap: usize,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut ExecData) };
    if let Some((ts, rnd)) = data.pending.take() {
        unsafe {
            *out_has_result = 1;
            *out_header = EkEventHeader {
                timestamp_ns: ts,
                sequence_id: 0,
                stream_id: 0,
                event_type: 18,
                flags: 0,
                payload_idx: 0,
            };
            if payload_cap >= 8 {
                core::ptr::copy_nonoverlapping(rnd.to_le_bytes().as_ptr(), out_payload, 8);
            }
        }
    } else {
        unsafe {
            *out_has_result = 0;
        }
    }
    0
}

unsafe extern "C-unwind" fn snap_store(
    user_data: *mut c_void,
    blob_ptr: *const u8,
    blob_len: usize,
    _logical_time_ns: i64,
    _event_count: u64,
) -> i32 {
    let out = unsafe { &mut *(user_data as *mut Vec<u8>) };
    let bytes = unsafe { core::slice::from_raw_parts(blob_ptr, blob_len) };
    out.clear();
    out.extend_from_slice(bytes);
    0
}

struct StratData {
    should_panic: bool,
    should_fail: bool,
    fills_seen: u32,
}

unsafe extern "C-unwind" fn strat_on_event(
    user_data: *mut c_void,
    ctx_ptr: *const EkStrategyCtx,
    header_ptr: *const EkEventHeader,
    _payload: *const u8,
    _payload_len: usize,
) -> u32 {
    let data = unsafe { &mut *(user_data as *mut StratData) };
    if data.should_panic {
        panic!("simulated C ABI strategy panic");
    }
    if data.should_fail {
        return 7;
    }
    let ctx = unsafe { &*ctx_ptr };
    let hdr = unsafe { &*header_ptr };
    if hdr.event_type == 1 {
        let mut r = 0u64;
        assert_eq!(unsafe { ek_prng_next_u64(ctx.prng, &mut r) }, EK_OK);
        let payload = [42u8; 4];
        let action = EkAction {
            action_kind: 1,
            reserved: [0u8; 6],
            latency_ns: 2,
            payload_ptr: payload.as_ptr(),
            payload_len: 4,
        };
        assert_eq!(
            unsafe { ek_kernel_submit_action(ctx.action_ctx, &action) },
            EK_OK
        );
        if ctx.strategy_arena_len >= 8 {
            let arena = unsafe {
                core::slice::from_raw_parts_mut(
                    ctx.strategy_arena_ptr,
                    ctx.strategy_arena_len as usize,
                )
            };
            arena[..8].copy_from_slice(&r.to_le_bytes());
        }
    } else if hdr.event_type == 18 {
        data.fills_seen += 1;
    }
    0
}

struct DestroyProbe {
    handle: *mut EkKernelHandle,
    destroy_rc: i32,
}

unsafe extern "C-unwind" fn strat_destroy_in_callback(
    user_data: *mut c_void,
    _ctx_ptr: *const EkStrategyCtx,
    _header_ptr: *const EkEventHeader,
    _payload: *const u8,
    _payload_len: usize,
) -> u32 {
    let probe = unsafe { &mut *(user_data as *mut DestroyProbe) };
    probe.destroy_rc = unsafe { ek_kernel_destroy(probe.handle) };
    0
}

#[test]
fn tr_if_006_destroy_inside_callback_is_rejected_as_reentrant() {
    let feed_data = Box::into_raw(Box::new(FeedData {
        timestamps: vec![100],
        pos: 0,
    }));
    let exec_data = Box::into_raw(Box::new(ExecData {
        pending: None,
        seq: 0,
    }));
    let probe = Box::into_raw(Box::new(DestroyProbe {
        handle: core::ptr::null_mut(),
        destroy_rc: i32::MIN,
    }));
    let cfg = default_cfg();
    let feed = EkFeedVTable {
        user_data: feed_data.cast(),
        peek_next_timestamp: Some(feed_peek),
        pop_next: Some(feed_pop),
        position: Some(feed_position),
        validate_position: None,
        seek: Some(feed_seek),
    };
    let exec = EkExecVTable {
        user_data: exec_data.cast(),
        on_arrival: Some(exec_on_arrival),
        on_market_event: Some(exec_on_market),
        poll_result: Some(exec_poll),
        capture_state: None,
        validate_state: None,
        restore_state: None,
    };
    let strat = EkStrategyVTable {
        user_data: probe.cast(),
        on_event: Some(strat_destroy_in_callback),
        on_events: None,
    };
    let mut handle: *mut EkKernelHandle = core::ptr::null_mut();
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &cfg,
                &feed,
                1,
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_OK
    );
    unsafe { (*probe).handle = handle };

    let mut step_res = EkStepResult::default();
    assert_eq!(unsafe { ek_kernel_step(handle, &mut step_res) }, EK_OK);
    assert_eq!(unsafe { (*probe).destroy_rc }, EK_ERR_REENTRANT);

    // 拒否されたためハンドルは有効なままで、コールバック外からは破棄できる。
    assert_eq!(unsafe { ek_kernel_destroy(handle) }, EK_OK);
    unsafe {
        drop(Box::from_raw(probe));
        drop(Box::from_raw(exec_data));
        drop(Box::from_raw(feed_data));
    }
}

fn default_cfg() -> EkKernelConfig {
    EkKernelConfig {
        struct_size: size_of::<EkKernelConfig>() as u32,
        history_ring_len: 16,
        arena_size: 64,
        strategy_arena_offset: 0,
        strategy_arena_size: 32,
        action_queue_capacity: 16,
        payload_record_size: 32,
        price_scale_exp: -2,
        qty_scale_exp: -2,
        prng_seed: 12345,
        exec_state_max_bytes: 64,
        feed_token_max_bytes: 64,
        hash_interval: 1,
        trace_enabled: 0,
        reserved: [0u8; 7],
        max_total_bytes: 16 * 1024 * 1024,
        strategy_event_mask: EK_DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size: 1,
    }
}

#[test]
fn tr_if_001_and_002_abi_version_and_invalid_argument_guards() {
    let mut major = 0u32;
    let mut minor = 0u32;
    assert_eq!(
        unsafe { ek_capi_abi_version(&mut major, &mut minor) },
        EK_OK
    );
    assert_eq!((major, minor), (EK_CAPI_ABI_MAJOR, EK_CAPI_ABI_MINOR));
    assert_eq!(
        unsafe { ek_capi_abi_version(core::ptr::null_mut(), &mut minor) },
        EK_ERR_INVALID_ARGUMENT
    );
    assert_eq!(unsafe { ek_kernel_destroy(core::ptr::null_mut()) }, EK_OK);

    let mut bad_cfg = default_cfg();
    bad_cfg.struct_size = 1;
    let mut handle: *mut EkKernelHandle = core::ptr::null_mut();
    let feed = EkFeedVTable {
        user_data: core::ptr::null_mut(),
        peek_next_timestamp: Some(feed_peek),
        pop_next: Some(feed_pop),
        position: Some(feed_position),
        validate_position: None,
        seek: Some(feed_seek),
    };
    let exec = EkExecVTable {
        user_data: core::ptr::null_mut(),
        on_arrival: Some(exec_on_arrival),
        on_market_event: Some(exec_on_market),
        poll_result: Some(exec_poll),
        capture_state: None,
        validate_state: None,
        restore_state: None,
    };
    let strat = EkStrategyVTable {
        user_data: core::ptr::null_mut(),
        on_event: Some(strat_on_event),
        on_events: None,
    };
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &bad_cfg,
                &feed,
                1,
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_ERR_INVALID_ARGUMENT
    );
    assert!(handle.is_null());

    bad_cfg = default_cfg();
    bad_cfg.trace_enabled = 2;
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &bad_cfg,
                &feed,
                1,
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_ERR_INVALID_ARGUMENT
    );
}

#[test]
fn tr_if_003_through_005_run_capture_restore_and_panic_poison_recovery() {
    let feed_data = Box::into_raw(Box::new(FeedData {
        timestamps: vec![100, 200],
        pos: 0,
    }));
    let exec_data = Box::into_raw(Box::new(ExecData {
        pending: None,
        seq: 0,
    }));
    let strat_data = Box::into_raw(Box::new(StratData {
        should_panic: false,
        should_fail: false,
        fills_seen: 0,
    }));
    let cfg = default_cfg();
    let feed = EkFeedVTable {
        user_data: feed_data.cast(),
        peek_next_timestamp: Some(feed_peek),
        pop_next: Some(feed_pop),
        position: Some(feed_position),
        validate_position: None,
        seek: Some(feed_seek),
    };
    let exec = EkExecVTable {
        user_data: exec_data.cast(),
        on_arrival: Some(exec_on_arrival),
        on_market_event: Some(exec_on_market),
        poll_result: Some(exec_poll),
        capture_state: None,
        validate_state: None,
        restore_state: None,
    };
    let strat = EkStrategyVTable {
        user_data: strat_data.cast(),
        on_event: Some(strat_on_event),
        on_events: None,
    };

    let mut handle: *mut EkKernelHandle = core::ptr::null_mut();
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &cfg,
                &feed,
                1,
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_OK
    );

    let init_bytes = [7u8; 8];
    assert_eq!(
        unsafe { ek_kernel_init_strategy_arena(handle, 8, init_bytes.as_ptr(), 8) },
        EK_OK
    );

    let mut step_res = EkStepResult::default();
    assert_eq!(unsafe { ek_kernel_step(handle, &mut step_res) }, EK_OK);

    let snap_blob = Box::into_raw(Box::new(Vec::<u8>::new()));
    let snap = EkSnapVTable {
        user_data: snap_blob.cast(),
        store: Some(snap_store),
    };
    assert_eq!(unsafe { ek_kernel_capture(handle, &snap) }, EK_OK);
    let snap_ref = unsafe { &*snap_blob };
    assert!(!snap_ref.is_empty());

    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_STEP_FINISHED
    );
    let mut expected_digest = [0u8; 32];
    assert_eq!(
        unsafe { ek_kernel_state_digest(handle, expected_digest.as_mut_ptr()) },
        EK_OK
    );

    let mut arena_out = [0u8; 16];
    assert_eq!(
        unsafe { ek_kernel_read_strategy_arena(handle, 0, arena_out.as_mut_ptr(), 16) },
        EK_OK
    );
    assert_eq!(&arena_out[8..16], &init_bytes);

    // 復元 -> パニック注入 -> EK_ERR_PANIC 捕捉 -> EK_ERR_POISONED 拒否 -> restore 復帰
    // （復元直後の次イベントは t=102 の ActionArrival であり戦略通知なしのため、run で次の通知イベントへ進める）
    assert_eq!(
        unsafe { ek_kernel_restore(handle, snap_ref.as_ptr(), snap_ref.len()) },
        EK_OK
    );
    unsafe { (*strat_data).should_panic = true };
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_ERR_PANIC
    );
    assert_eq!(step_res.status, EK_ERR_PANIC);
    assert_eq!(
        unsafe { ek_kernel_step(handle, &mut step_res) },
        EK_ERR_POISONED
    );
    assert_eq!(unsafe { ek_kernel_capture(handle, &snap) }, EK_ERR_POISONED);

    unsafe { (*strat_data).should_panic = false };
    assert_eq!(
        unsafe { ek_kernel_restore(handle, snap_ref.as_ptr(), snap_ref.len()) },
        EK_OK
    );
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_STEP_FINISHED
    );
    let mut recovered_digest = [0u8; 32];
    assert_eq!(
        unsafe { ek_kernel_state_digest(handle, recovered_digest.as_mut_ptr()) },
        EK_OK
    );
    assert_eq!(recovered_digest, expected_digest);

    // 戦略エラー時は EK_ERR_STRATEGY_FAILURE + detail を返し Poisoned になる。
    assert_eq!(
        unsafe { ek_kernel_restore(handle, snap_ref.as_ptr(), snap_ref.len()) },
        EK_OK
    );
    unsafe { (*strat_data).should_fail = true };
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_ERR_STRATEGY_FAILURE
    );
    assert_eq!(step_res.detail, 7);
    assert_eq!(
        unsafe { ek_kernel_step(handle, &mut step_res) },
        EK_ERR_POISONED
    );

    assert_eq!(
        unsafe { ek_kernel_submit_action(core::ptr::null_mut(), core::ptr::null()) },
        EK_ERR_INVALID_ARGUMENT
    );

    assert_eq!(unsafe { ek_kernel_destroy(handle) }, EK_OK);
    unsafe {
        drop(Box::from_raw(snap_blob));
        drop(Box::from_raw(strat_data));
        drop(Box::from_raw(exec_data));
        drop(Box::from_raw(feed_data));
    }
}

unsafe extern "C-unwind" fn strat_on_events_count(
    user_data: *mut c_void,
    _ctx: *const EkStrategyCtx,
    headers: *const EkEventHeader,
    _payloads: *const u8,
    _payload_stride: usize,
    count: usize,
) -> u32 {
    unsafe {
        let calls = &mut *(user_data as *mut Vec<Vec<u16>>);
        let slice = core::slice::from_raw_parts(headers, count);
        calls.push(slice.iter().map(|h| h.event_type).collect());
    }
    0
}

#[test]
fn capi_supports_batch_callback_and_event_mask() {
    let feed_data = Box::into_raw(Box::new(FeedData {
        timestamps: vec![10, 20, 30, 40],
        pos: 0,
    }));
    let exec_data = Box::into_raw(Box::new(ExecData {
        pending: None,
        seq: 0,
    }));
    let batch_calls = Box::into_raw(Box::new(Vec::<Vec<u16>>::new()));

    let mut cfg = default_cfg();
    cfg.strategy_batch_size = 2;
    cfg.strategy_event_mask = 1u32 << 1; // TICK only

    let feed = EkFeedVTable {
        user_data: feed_data.cast(),
        peek_next_timestamp: Some(feed_peek),
        pop_next: Some(feed_pop),
        position: Some(feed_position),
        validate_position: None,
        seek: Some(feed_seek),
    };
    let exec = EkExecVTable {
        user_data: exec_data.cast(),
        on_arrival: Some(exec_on_arrival),
        on_market_event: Some(exec_on_market),
        poll_result: Some(exec_poll),
        capture_state: None,
        validate_state: None,
        restore_state: None,
    };
    let strat = EkStrategyVTable {
        user_data: batch_calls.cast(),
        on_event: None,
        on_events: Some(strat_on_events_count),
    };

    let mut handle: *mut EkKernelHandle = core::ptr::null_mut();
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &cfg,
                &feed,
                1,
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_OK
    );
    let mut step_res = EkStepResult::default();
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_STEP_FINISHED
    );
    assert_eq!(step_res.processed_event_count, 4);
    unsafe {
        assert_eq!(*batch_calls, vec![vec![1, 1], vec![1, 1]]);
        assert_eq!(ek_kernel_destroy(handle), EK_OK);
        drop(Box::from_raw(batch_calls));
        drop(Box::from_raw(exec_data));
        drop(Box::from_raw(feed_data));
    }
}

struct TypedFeedData {
    stream_id: u32,
    events: Vec<(i64, u16)>,
    pos: usize,
}

unsafe extern "C-unwind" fn typed_feed_peek(
    user_data: *mut c_void,
    out_has_next: *mut u8,
    out_timestamp_ns: *mut i64,
) -> i32 {
    let data = unsafe { &*(user_data as *const TypedFeedData) };
    if data.pos < data.events.len() {
        unsafe {
            *out_has_next = 1;
            *out_timestamp_ns = data.events[data.pos].0;
        }
    } else {
        unsafe {
            *out_has_next = 0;
        }
    }
    0
}

unsafe extern "C-unwind" fn typed_feed_pop(
    user_data: *mut c_void,
    out_header: *mut EkEventHeader,
    out_payload: *mut u8,
    payload_cap: usize,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut TypedFeedData) };
    let (ts, ev_type) = data.events[data.pos];
    let seq = (data.pos + 1) as u64;
    data.pos += 1;
    unsafe {
        *out_header = EkEventHeader {
            timestamp_ns: ts,
            sequence_id: seq,
            stream_id: data.stream_id,
            event_type: ev_type,
            flags: 0,
            payload_idx: 0,
        };
        if payload_cap >= 8 {
            core::ptr::copy_nonoverlapping(ts.to_le_bytes().as_ptr(), out_payload, 8);
        }
    }
    0
}

unsafe extern "C-unwind" fn typed_feed_position(
    user_data: *mut c_void,
    out_seekable: *mut u8,
    out_token: *mut u8,
    token_cap: usize,
    out_token_len: *mut usize,
) -> i32 {
    let data = unsafe { &*(user_data as *const TypedFeedData) };
    if token_cap < 8 {
        return -1;
    }
    unsafe {
        core::ptr::copy_nonoverlapping((data.pos as u64).to_le_bytes().as_ptr(), out_token, 8);
        *out_seekable = 1;
        *out_token_len = 8;
    }
    0
}

unsafe extern "C-unwind" fn typed_feed_seek(
    user_data: *mut c_void,
    token_ptr: *const u8,
    token_len: usize,
) -> i32 {
    if token_len != 8 {
        return -1;
    }
    let mut buf = [0u8; 8];
    unsafe {
        core::ptr::copy_nonoverlapping(token_ptr, buf.as_mut_ptr(), 8);
    }
    let data = unsafe { &mut *(user_data as *mut TypedFeedData) };
    data.pos = u64::from_le_bytes(buf) as usize;
    0
}

struct QueueExecData {
    pending: std::collections::VecDeque<(i64, u64)>,
}

unsafe extern "C-unwind" fn q_exec_on_arrival(
    user_data: *mut c_void,
    header: *const EkEventHeader,
    _payload: *const u8,
    _payload_len: usize,
    prng: *mut EkPrng,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut QueueExecData) };
    let mut r = 0u64;
    assert_eq!(unsafe { ek_prng_next_u64(prng, &mut r) }, EK_OK);
    let h = unsafe { &*header };
    data.pending.push_back((h.timestamp_ns + 5, r));
    0
}

unsafe extern "C-unwind" fn q_exec_poll(
    user_data: *mut c_void,
    out_has_result: *mut u8,
    out_header: *mut EkEventHeader,
    out_payload: *mut u8,
    payload_cap: usize,
) -> i32 {
    let data = unsafe { &mut *(user_data as *mut QueueExecData) };
    if let Some((ts, rnd)) = data.pending.pop_front() {
        unsafe {
            *out_has_result = 1;
            *out_header = EkEventHeader {
                timestamp_ns: ts,
                sequence_id: 0,
                stream_id: 0,
                event_type: 18,
                flags: 0,
                payload_idx: 0,
            };
            if payload_cap >= 8 {
                core::ptr::copy_nonoverlapping(rnd.to_le_bytes().as_ptr(), out_payload, 8);
            }
        }
    } else {
        unsafe {
            *out_has_result = 0;
        }
    }
    0
}

struct HybridCapiStratState {
    single_seen: Vec<u16>,
    batch_seen: Vec<Vec<u16>>,
}

unsafe fn process_capi_record(ctx: &EkStrategyCtx, hdr: &EkEventHeader, payload: &[u8]) {
    if hdr.event_type == 1 {
        let mut r = 0u64;
        assert_eq!(unsafe { ek_prng_next_u64(ctx.prng, &mut r) }, EK_OK);
        let action = EkAction {
            action_kind: 1,
            reserved: [0u8; 6],
            latency_ns: 2,
            payload_ptr: payload.as_ptr(),
            payload_len: payload.len().min(8) as u32,
        };
        assert_eq!(
            unsafe { ek_kernel_submit_action(ctx.action_ctx, &action) },
            EK_OK
        );
    }
    assert!(ctx.strategy_arena_len >= 16);
    let arena = unsafe {
        core::slice::from_raw_parts_mut(ctx.strategy_arena_ptr, ctx.strategy_arena_len as usize)
    };
    let slot = if hdr.event_type == 1 { 8..12 } else { 12..16 };
    let cnt = u32::from_le_bytes(arena[slot.clone()].try_into().unwrap()) + 1;
    arena[slot].copy_from_slice(&cnt.to_le_bytes());
}

unsafe extern "C-unwind" fn hybrid_capi_on_event(
    user_data: *mut c_void,
    ctx_ptr: *const EkStrategyCtx,
    header_ptr: *const EkEventHeader,
    payload_ptr: *const u8,
    payload_len: usize,
) -> u32 {
    let state = unsafe { &mut *(user_data as *mut HybridCapiStratState) };
    let ctx = unsafe { &*ctx_ptr };
    let hdr = unsafe { &*header_ptr };
    assert!(hdr.event_type == 1 || hdr.event_type == 18);
    state.single_seen.push(hdr.event_type);
    let payload = unsafe { core::slice::from_raw_parts(payload_ptr, payload_len) };
    unsafe { process_capi_record(ctx, hdr, payload) };
    0
}

unsafe extern "C-unwind" fn hybrid_capi_on_events(
    user_data: *mut c_void,
    ctx_ptr: *const EkStrategyCtx,
    headers: *const EkEventHeader,
    payloads: *const u8,
    payload_stride: usize,
    count: usize,
) -> u32 {
    let state = unsafe { &mut *(user_data as *mut HybridCapiStratState) };
    let ctx = unsafe { &*ctx_ptr };
    let hdr_slice = unsafe { core::slice::from_raw_parts(headers, count) };
    state
        .batch_seen
        .push(hdr_slice.iter().map(|h| h.event_type).collect());
    for (idx, hdr) in hdr_slice.iter().enumerate() {
        assert!(hdr.event_type == 1 || hdr.event_type == 18);
        let pl = unsafe {
            core::slice::from_raw_parts(payloads.add(idx * payload_stride), payload_stride)
        };
        unsafe { process_capi_record(ctx, hdr, pl) };
    }
    0
}

#[test]
fn capi_e2e_multifeed_hybrid_batch_mask_action_capture_restore_parity() {
    let feed0 = Box::into_raw(Box::new(TypedFeedData {
        stream_id: 0,
        events: vec![(100, 1), (200, 2), (300, 1)], // TICK, BAR(非購読), TICK
        pos: 0,
    }));
    let feed1 = Box::into_raw(Box::new(TypedFeedData {
        stream_id: 1,
        events: vec![(150, 1), (200, 1), (250, 4)], // TICK, TICK, INDICATOR(非購読)
        pos: 0,
    }));
    let exec_data = Box::into_raw(Box::new(QueueExecData {
        pending: std::collections::VecDeque::new(),
    }));
    let strat_state = Box::into_raw(Box::new(HybridCapiStratState {
        single_seen: Vec::new(),
        batch_seen: Vec::new(),
    }));

    let mut cfg = default_cfg();
    cfg.strategy_batch_size = 3;
    cfg.strategy_event_mask = (1u32 << 1) | (1u32 << 18); // TICK | FILL

    let feeds = [
        EkFeedVTable {
            user_data: feed0.cast(),
            peek_next_timestamp: Some(typed_feed_peek),
            pop_next: Some(typed_feed_pop),
            position: Some(typed_feed_position),
            validate_position: None,
            seek: Some(typed_feed_seek),
        },
        EkFeedVTable {
            user_data: feed1.cast(),
            peek_next_timestamp: Some(typed_feed_peek),
            pop_next: Some(typed_feed_pop),
            position: Some(typed_feed_position),
            validate_position: None,
            seek: Some(typed_feed_seek),
        },
    ];
    let exec = EkExecVTable {
        user_data: exec_data.cast(),
        on_arrival: Some(q_exec_on_arrival),
        on_market_event: Some(exec_on_market),
        poll_result: Some(q_exec_poll),
        capture_state: None,
        validate_state: None,
        restore_state: None,
    };
    let strat = EkStrategyVTable {
        user_data: strat_state.cast(),
        on_event: Some(hybrid_capi_on_event),
        on_events: Some(hybrid_capi_on_events),
    };

    let mut handle: *mut EkKernelHandle = core::ptr::null_mut();
    assert_eq!(
        unsafe {
            ek_kernel_create(
                &cfg,
                feeds.as_ptr(),
                feeds.len(),
                &exec,
                core::ptr::null(),
                &strat,
                &mut handle,
            )
        },
        EK_OK
    );

    assert_eq!(
        unsafe { ek_kernel_init_strategy_arena(handle, 0, b"CABI-E2E".as_ptr(), 8) },
        EK_OK
    );

    // 1. 先頭 1 件は step() (on_event)、その後 max_events=2 で途中停止し capture
    let mut step_res = EkStepResult::default();
    assert_eq!(unsafe { ek_kernel_step(handle, &mut step_res) }, EK_OK);
    assert_eq!(
        unsafe { ek_kernel_run(handle, 2, &mut step_res) },
        EK_RUN_LIMIT_REACHED
    );

    let snap_blob = Box::into_raw(Box::new(Vec::<u8>::new()));
    let snap = EkSnapVTable {
        user_data: snap_blob.cast(),
        store: Some(snap_store),
    };
    assert_eq!(unsafe { ek_kernel_capture(handle, &snap) }, EK_OK);

    // 2. run(0) で最後まで完走しダイジェストと StrategyArena を記録
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_STEP_FINISHED
    );
    let mut expected_digest = [0u8; 32];
    assert_eq!(
        unsafe { ek_kernel_state_digest(handle, expected_digest.as_mut_ptr()) },
        EK_OK
    );
    let mut expected_arena = [0u8; 16];
    assert_eq!(
        unsafe { ek_kernel_read_strategy_arena(handle, 0, expected_arena.as_mut_ptr(), 16) },
        EK_OK
    );
    assert_eq!(&expected_arena[0..8], b"CABI-E2E");
    assert_eq!(
        u32::from_le_bytes(expected_arena[8..12].try_into().unwrap()),
        4
    );
    assert_eq!(
        u32::from_le_bytes(expected_arena[12..16].try_into().unwrap()),
        4
    );
    unsafe {
        assert_eq!((*strat_state).single_seen, vec![1]);
        assert!(!(*strat_state).batch_seen.is_empty());
    }

    // 3. capture 地点へ restore し、再び完走させて状態ハッシュ・Arena 完全一致を確認
    let snap_ref = unsafe { &*snap_blob };
    assert_eq!(
        unsafe { ek_kernel_restore(handle, snap_ref.as_ptr(), snap_ref.len()) },
        EK_OK
    );
    assert_eq!(
        unsafe { ek_kernel_run(handle, 0, &mut step_res) },
        EK_STEP_FINISHED
    );
    let mut restored_digest = [0u8; 32];
    assert_eq!(
        unsafe { ek_kernel_state_digest(handle, restored_digest.as_mut_ptr()) },
        EK_OK
    );
    assert_eq!(restored_digest, expected_digest);
    let mut restored_arena = [0u8; 16];
    assert_eq!(
        unsafe { ek_kernel_read_strategy_arena(handle, 0, restored_arena.as_mut_ptr(), 16) },
        EK_OK
    );
    assert_eq!(restored_arena, expected_arena);

    assert_eq!(unsafe { ek_kernel_destroy(handle) }, EK_OK);
    unsafe {
        drop(Box::from_raw(snap_blob));
        drop(Box::from_raw(strat_state));
        drop(Box::from_raw(exec_data));
        drop(Box::from_raw(feed1));
        drop(Box::from_raw(feed0));
    }
}
