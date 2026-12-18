use ek_core::{
    ACTION_PAYLOAD_OFFSET, Action, Context, DEFAULT_STRATEGY_EVENT_MASK, EventRecord, Kernel,
    KernelConfig, PortError, Prng, RunLimit, STEP_FINISHED, Strategy, StrategyStatus,
};
use ek_ui::result::{UiEnvironmentHandler, UiResponseQueue};
use ek_ui::{
    HostDataHandle, UI_PAYLOAD_SIZE, UiActionPayload, UiDecodedPayload, UiEnvironmentAdapter,
    UiHostTable, UiNotificationPayload, UiParameterUpdatePayload, UiStateDiffPayload,
    ui_event_type, ui_feed_channel, ui_result_channel,
};

struct TestUiStrategy {
    observed_actions: usize,
    observed_texts: usize,
    observed_responses: usize,
}

impl Strategy for TestUiStrategy {
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        match UiDecodedPayload::decode(event.header.event_type, event.payload) {
            Some(UiDecodedPayload::Action(action)) => {
                self.observed_actions += 1;
                let mut payload = [0u8; 8];
                payload.copy_from_slice(&action.widget_id.to_le_bytes());
                let _ = context.submit_action(&Action {
                    action_kind: 1,
                    latency_ns: 100,
                    payload: &payload,
                });
            }
            Some(UiDecodedPayload::TextInput(_)) => {
                self.observed_texts += 1;
            }
            Some(UiDecodedPayload::StateDiff(_)) | Some(UiDecodedPayload::Notification(_)) => {
                self.observed_responses += 1;
            }
            _ => {}
        }
        0
    }
}

struct TestUiEnvHandler {
    host_table: UiHostTable,
    seq: u64,
}

impl UiEnvironmentHandler for TestUiEnvHandler {
    fn on_arrival(
        &mut self,
        event: EventRecord<'_>,
        _rng: &mut Prng,
        out: &mut UiResponseQueue,
    ) -> Result<(), PortError> {
        let widget_bytes: [u8; 8] = event
            .payload
            .get(ACTION_PAYLOAD_OFFSET..ACTION_PAYLOAD_OFFSET + 8)
            .and_then(|s| s.try_into().ok())
            .unwrap_or([0u8; 8]);
        let widget_id = u64::from_le_bytes(widget_bytes);

        let note_handle = self
            .host_table
            .insert_text(format!("widget #{widget_id} の操作を受け付けました"));

        self.seq += 1;
        out.push_state_diff(
            event.header.timestamp_ns,
            0,
            self.seq,
            UiStateDiffPayload {
                target_id: widget_id,
                revision: 1,
                value_i64: 99,
                data_handle: HostDataHandle::NONE,
            },
        )?;

        self.seq += 1;
        out.push_notification(
            event.header.timestamp_ns,
            0,
            self.seq,
            UiNotificationPayload {
                level: 1,
                code: 200,
                target_id: widget_id,
                value_i64: 0,
                data_handle: note_handle,
            },
        )?;
        Ok(())
    }
}

fn test_kernel_config() -> KernelConfig {
    KernelConfig {
        history_ring_len: 16,
        arena_size: 4096,
        strategy_arena_offset: 0,
        strategy_arena_size: 2048,
        action_queue_capacity: 16,
        payload_record_size: UI_PAYLOAD_SIZE as u32,
        prng_seed: 42,
        env_state_max_bytes: 256,
        feed_token_max_bytes: 64,
        hash_interval: 0,
        trace_enabled: false,
        max_total_bytes: 1024 * 1024,
        strategy_event_mask: DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size: 1,
    }
}

#[test]
fn end_to_end_ui_feed_kernel_and_result_table() {
    let host_table = UiHostTable::new();
    let (tx_panel_a, mut feed) = ui_feed_channel();
    let tx_panel_b = tx_panel_a.clone();
    let (result_tx, result_rx) = ui_result_channel();

    // 複数パネルから入力を送信（うち 1 件は時刻逆行を含む）
    tx_panel_a
        .send_action(
            10_000,
            1,
            0,
            UiActionPayload {
                widget_id: 77,
                action_code: 1,
                flags: 0,
                value_i64: 42,
                data_handle: HostDataHandle::NONE,
            },
        )
        .expect("send_action");

    tx_panel_b
        .send_parameter_update(
            9_500, // 逆行時刻 -> 10_000 へクランプされる
            2,
            0,
            UiParameterUpdatePayload {
                param_id: 3,
                value_i64: 150,
                scale_exp: -2,
                flags: 0,
                data_handle: HostDataHandle::NONE,
            },
        )
        .expect("send_parameter_update");

    tx_panel_b
        .send_text_input(
            11_000,
            2,
            88,
            1,
            "非常に長いユーザー入力テキスト（固定長ペイロードには番号だけ載せる）",
            &host_table,
        )
        .expect("send_text_input");

    assert_eq!(feed.drain(), 3);
    assert_eq!(feed.backward_clamp_count(), 1);

    let env = UiEnvironmentAdapter::new(
        TestUiEnvHandler {
            host_table: host_table.clone(),
            seq: 0,
        },
        result_tx,
    );
    let strategy = TestUiStrategy {
        observed_actions: 0,
        observed_texts: 0,
        observed_responses: 0,
    };

    let kernel = Kernel::create(test_kernel_config(), feed, env, strategy).expect("kernel create");
    let step = kernel.run(RunLimit { max_events: 0 });
    assert_eq!(step.status, STEP_FINISHED);

    let rows = result_rx.drain_table(&host_table);
    assert_eq!(rows.len(), 2);

    assert_eq!(rows[0].event_type, ui_event_type::UI_STATE_DIFF);
    assert_eq!(rows[0].kind, "UI_STATE_DIFF");
    assert_eq!(rows[0].target_id, 77);
    assert_eq!(rows[0].value_i64, 99);
    assert_eq!(rows[0].timestamp_ns, 10_100);

    assert_eq!(rows[1].event_type, ui_event_type::UI_NOTIFICATION);
    assert_eq!(rows[1].kind, "UI_NOTIFICATION");
    assert_eq!(rows[1].target_id, 77);
    assert_eq!(rows[1].code, 200);
    assert_eq!(
        rows[1].text.as_deref(),
        Some("widget #77 の操作を受け付けました")
    );
}
