---
title: "テスト計画・結果報告書"
document_type: "test_plan_report"
document_number: "EK-TEST-001"
document_role: "evidence"
ssot_scope: "test_evidence"
status: "approved"
version: "1.9"
created_at: "2026-11-26"
updated_at: "2026-12-09"
author: "xzyozi"
owner: "xzyozi"
purpose: "Deterministic Event Kernelの受け入れ条件（AC-01〜AC-08）、FFI検証スパイク（V-01〜V-06）、詳細設計・データ構造・外部契約の機能テスト要件に対するテスト計画・基準機・実行結果・証跡を管理するため"
related_documents:
  - "ドキュメントガバナンス（相対パス: ../README.md）"
  - "Deterministic Event Kernel システム要件定義書（相対パス: ../features/deterministic-event-kernel-requirements.md）"
  - "EK-BD-001 基本設計書（相対パス: ../design/EK-BD-001_基本設計書.md）"
  - "EK-DD-001 カーネルコア詳細設計書（相対パス: ../design/EK-DD-001_カーネルコア詳細設計書.md）"
  - "EK-DS-001 データ構造仕様書（相対パス: ../design/EK-DS-001_データ構造仕様書.md）"
  - "EK-IF-001 IF仕様書（相対パス: ../design/EK-IF-001_IF仕様書.md）"
  - "EK-ENV-001 環境・開発基盤仕様書（相対パス: ../setup/EK-ENV-001_環境・開発基盤仕様書.md）"
  - "EK-SETUP-001 環境構築手順書（相対パス: ../setup/EK-SETUP-001_環境構築手順書.md）"
  - "ADR-003 Python FFI境界方式の選定（相対パス: ../adr/003-python-ffi-boundary.md）"
  - "ADR-004 coreのメモリ確保方針（相対パス: ../adr/004-core-memory-allocation.md）"
  - "EK-TEST-002 自動試験成績書（相対パス: ./EK-TEST-002_自動試験成績書.md）"
---

# テスト計画・結果報告書
**Deterministic Event Kernel 検証計画・スパイク計画・実施結果**

---

## 1. 目的・対象範囲

- **目的**: Deterministic Event Kernel が要件定義書の受け入れ条件（`AC-01`〜`AC-08`）、非機能要件（`NFR-01`〜`NFR-05`）、ADR-003 の検証計画（`V-01`〜`V-06`）、および設計書の機能テスト要件（コア `TR-001`〜`TR-024`、外部契約 `TR-IF-001`〜`TR-IF-008`、DS 形式検査・原子書き込み）を満たすことを検証し、結果と証跡を記録する。なお、`develop` 上の継続的な自動テスト・性能計測（`step_throughput`・Python 境界ベンチマーク）の最新成績書は [EK-TEST-002 自動試験成績書](./EK-TEST-002_自動試験成績書.md) を参照する。
- **テスト対象**:
  - `core` クレート（`event-kernel-core` / `ek_core`: イベントループ、論理クロック、マージキュー、履歴リング、State Arena / `StrategyArena`、アクションキュー、Xoshiro256++ PRNG、XXH3-64 / SHA-256 ハッシュ・トレース、スナップショット生成・復元）。
  - 永続化・形式検査（スナップショット / トレースのバイナリ形式検査、およびアダプタ実装後の原子書き込み・`run_id` 別一時ファイル清掃）。
  - `core-capi`（C ABI 構造体・関数、`catch_unwind`、`Poisoned` 契約、`cbindgen` ヘッダ整合：今後実装）。
  - `bindings/python`（PyO3 API、`ViewGuard` 寿命、Python 例外変換、Arrow PyCapsule 出力と出力ハッシュ：今後実装）。
- **対象外**:
  - 個別の売買・シミュレーション戦略アルゴリズム自体の収益性や妥当性。
  - 本番環境へのリアルタイム発注・ネットワーク通信（要件定義書 1.2節アウトオブスコープ）。
  - Python 戦略コールバック実行時のゼロアロケーションおよび 16 並列決定論性（要件定義書 7章により `AC-04` / `AC-05` はネイティブ戦略のみが対象）。
- **関連する要求・設計**:
  - 要件定義書: [deterministic-event-kernel-requirements.md](../features/deterministic-event-kernel-requirements.md)（`FR-01`〜`FR-06`, `NFR-01`〜`NFR-05`, `AC-01`〜`AC-08`, 8章標準測定条件）
  - 基本設計書: [EK-BD-001](../design/EK-BD-001_基本設計書.md)
  - 詳細設計書: [EK-DD-001](../design/EK-DD-001_カーネルコア詳細設計書.md)（`TR-001`〜`TR-024`）
  - データ構造仕様書: [EK-DS-001](../design/EK-DS-001_データ構造仕様書.md)（3.1節原子書き込み, 4.3節形式検査）
  - IF/API仕様書: [EK-IF-001](../design/EK-IF-001_IF仕様書.md)（`TR-IF-001`〜`TR-IF-008`）
  - 環境仕様書: [EK-ENV-001](../setup/EK-ENV-001_環境・開発基盤仕様書.md)（4.4節品質ゲート `QG-001`〜`QG-014`）
  - 境界判断理由: [ADR-003](../adr/003-python-ffi-boundary.md)（`V-01`〜`V-06`）

## 2. テスト戦略・合格基準

該当するテスト方式だけを選択する。

- [x] TDD
- [x] 回帰テスト
- [x] 結合テスト
- [x] 性能・負荷テスト
- [x] 移行・復旧テスト（スナップショット復元・破損検出・原子置換復旧）
- [x] その他: メモリ安全性検証（Miri による未定義動作検査・カウンタ付きアロケータ検証）

- **選択理由**:
  - `core` は因果律・決定論性・ゼロアロケーション・状態遷移の不変条件が厳格なため、公開境界（Seam）に対して TDD で単体・結合テストを先行整備し、`cargo test` および CI で回帰保証する。
  - FFI 境界（`core-capi` / `bindings/python`）は C ABI と PyO3 の2面を持つため、同一シナリオの SHA-256 一致を結合契約テストで担保し、さらに Rust 側の `ViewGuard` 寿命を Miri で、Python 側を `pytest` で検証する。
  - スナップショット永続化は破損・中断・重複ファイル名に対する復元・拒否テストが不可欠なため、復旧テストを含める。
- **合格基準**:
  - 受け入れ条件 `AC-01`〜`AC-05`、`AC-07`、`AC-08` がすべて Pass すること。
  - `AC-06`（毎秒 1,000万イベント以上）は、基準機（`OPEN-06`）が確定するまで参考値として計測値を記録し、確定後に合否判定に組み込む（EK-ENV-001 2章）。
  - ADR-003 スパイク項目 `V-01`〜`V-06` の計測・検証を完了し、契約一致（`V-03`〜`V-06`）がすべて Pass すること。
  - 適用品質ゲートでエラー・警告ゼロを達成すること。
- **適用する品質ゲート**: [EK-ENV-001 環境・開発基盤仕様書](../setup/EK-ENV-001_環境・開発基盤仕様書.md) 4.4節の `QG-001`〜`QG-014` を正本として参照する（実行コマンド・合格基準は本書に再掲しない）。
- **使用する証跡**: CI 実行ログ（GitHub Actions Linux / Windows マトリクス、`ci-rust.yml` / `ci-python.yml`）、出力 SHA-256 ダイジェスト比較ログ、ベンチマーク結果記録、Miri 実行ログ。

### 2.1 テスト対象のSeam（公開境界）

| Seam / 公開インターフェース                     | 確認する振る舞い                                                                 | テスト対象外の内部実装                                 |
| :---------------------------------------------- | :------------------------------------------------------------------------------- | :----------------------------------------------------- |
| `core` 安全 Rust API（`create`/`step`/`run`/`submit_action`/`capture`/`restore`/`state_digest`/`destroy`） | 状態遷移、因果律・連番検証、ポート呼び出し順、ゼロアロケーション、ハッシュ一致 | 内部ヒープ配列の並び、リングバッファの回転インデックス |
| 4大ポート境界（`ClockPort`, `EventFeedPort`, `ExecutionPort`, `SnapshotPort`） | 2段階約定順序、`seek`/`restore_state` 全上書き、`validate_state` 無副作用       | テスト用モック/メモリ実装の内部コレクション構造        |
| `core-capi` C ABI（`ek_kernel_*`）              | NULL/サイズ検証、`catch_unwind` による `ERR_PANIC` 変換、`cbindgen` ヘッダ一致  | Rust 側内部ラッパの補助構造                            |
| `bindings/python`（`Kernel`, `Context`, ビュー群, Arrow PyCapsule） | Python 例外変換、`ViewGuard` 無効化（`RuntimeError`）、Arrow ゼロコピー出力    | PyO3 マクロが生成するグルーコード内部                  |

## 3. テスト環境・前提条件

- **環境**:
  - CI（Linux）: GitHub Actions `ubuntu-latest`（Rust `>= 1.85` + Python 3.12）
  - CI（Windows）: GitHub Actions `windows-latest`（OS 間 SHA-256 一致検証 `AC-07`）
  - 定期 / スパイク環境: Rust `nightly` + Miri（`QG-009`）
- **性能基準機記録欄（要件定義書 `OPEN-06`）**:
  - 確定状態: **確定済み（`OPEN-06` 解決）**
  - 主基準実機: **Apple M3**（`arm64`、物理 8 コア / 論理 8 コア、メモリ 16 GB、macOS 14.3 Build `23D2057`、`rustc 1.97.1` / `cargo 1.97.1`、`--release` LTO、単一スレッド実行）。実測（1,000万市場イベント×5回中央値）: `2-stream+trace+xxh3(10k)` **53,974,888 events/s**、`trace+xxh3(10k)` **50,578,800 events/s**、`baseline` **38,299,786 events/s**。
  - `x86_64` 回帰確認環境: **GitHub Actions `ubuntu-latest`**（`bench.yml` / `QG-008`、PR #25 実測中央値）: `2-stream+trace+xxh3(10k)` **52,693,705 events/s**、`trace+xxh3(10k)` **54,231,005 events/s**、`baseline` **56,123,704 events/s**。
- **テストデータ**:
  - 決定論的合成フィード（単調増加、同一時刻マルチストリーム、時刻逆行、連番違反、シーク不可フィード、`SnapshotTrigger` / `EndOfStream` フラグ付きデータ）。
  - 標準ベンチマークデータ（要件定義書 8章: 2ストリーム計 1,000万イベント、32バイトヘッダ + 64バイトペイロードのインメモリ SoA 構成）。機密情報・実顧客データは使用しない。
- **前提条件**:
  - Rust Cargo ワークスペースの全4層（`core/`・`core-capi/`・`adapters/`・`bindings/python/`）、品質ゲート群（`ci-rust.yml`、`bench.yml`、`miri.yml`、`audit.yml`、`ci-python.yml`、`validate-docs.yml`、`validate-mermaid.yml`）、および `OPEN-06` 基準機がすべて整備・確定済みである。
- **実行方法**: `EK-ENV-001` 4.4節（`QG-001`〜`QG-014`）および [EK-SETUP-001](../setup/EK-SETUP-001_環境構築手順書.md) に従う。

## 4. テストケース

設計書・要件定義書・ADR-003 との追跡性を確保するため、期待結果の根拠に `AC-xxx` / `TR-xxx` / `TR-IF-xxx` / `V-xx` / `DS` 節番号を記載する。`RUN-005` 時点で `core/` 56 件、`core-capi/` 2 件、`adapters/` 3 件、`bindings/python/` 7 件、Miri 15 件（`TC-024`）、および `TC-017`（`NFR-03`）を含め **全テスト項目が Pass 済み** である。

| ケースID | 対象・条件                                  | 入力・操作                                                                             | 期待結果                                                                                                   | 期待結果の根拠            | 実績結果 | 判定   | 証跡 |
| :------- | :------------------------------------------ | :------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------- | :------------------------ | :------- | :----- | :--- |
| TC-001   | カーネル初期化（`create`）                  | 不正な設定値（`history_ring_len=0`、アラインメント違反、ストリーム数超過）と正常設定で初期化 | 不正時は `ERR_INVALID_ARGUMENT` / `ERR_CAPACITY_EXCEEDED` を返しハンドル未生成。正常時は `Ready` で `processed_event_count=0` | TR-001, TR-018            | 7件全合格（`create.rs` + `multi_feed.rs`） | Pass | `RUN-002` |
| TC-002   | ホットパス動的確保ゼロ（ネイティブ戦略）    | カウンタ付きグローバルアロケータ有効下で `create` 後に `run`（アクション・履歴・ハッシュ・保存復元含む）を実行 | `create` 完了後から `run` 終了までのヒープ確保・解放回数が `0` 回                                          | AC-05, NFR-02, TR-002     | 4件全合格（`alloc_free.rs`） | Pass | `RUN-002` |
| TC-003   | 同時刻イベント・仮想ストリーム順序          | 複数外部フィード＋システムストリーム（`0xFFFF_FF00`）から同一時刻イベントを投入し `step` | 常に `(timestamp_ns, stream_id, sequence_id)` 昇順で配送され、システムストリームは外部フィードの後に配送   | AC-02, FR-01-3, TR-003    | `ordering.rs`・`multi_feed.rs` で全合格 | Pass | `RUN-002` |
| TC-004   | 因果律違反（時刻逆行）                      | 現在時刻 $t_{curr}$ より小さい `timestamp_ns` のイベントを供給して `step`              | イベントを処理せず `ERR_CAUSALITY_VIOLATION` を返し、`Poisoned` に遷移する                                 | AC-01, FR-01-2, TR-004    | `causality.rs`・`multi_feed.rs` で全合格 | Pass | `RUN-002` |
| TC-005   | 連番違反（同一ストリーム）                  | 同一ストリーム内で `(timestamp_ns, sequence_id)` が増加しないイベントを供給して `step` | イベントを処理せず `ERR_SEQUENCE_VIOLATION` を返し、`Poisoned` に遷移する                                  | DS 2.2節, TR-005          | `causality.rs`・`multi_feed.rs` で全合格 | Pass | `RUN-002` |
| TC-006   | 同一市場イベントでの2段階処理順序           | 待機中アクションがある状態で市場イベントを供給し、`ExecutionPort` と戦略の呼び出し順を記録 | `ExecutionPort.on_market_event` → `poll_result` が戦略通知より先に呼ばれ、市場イベントのみ履歴に入る     | BD 2.3節, TR-006, TR-020  | `ordering.rs` で全合格 | Pass | `RUN-002` |
| TC-007   | アクション遅延・未来約定禁止                | `latency_ns > 0`、`latency_ns <= 0`、`i64::MAX` 超過で `submit_action` を実行          | `<= 0` やオーバーフローは `ERR_INVALID_ARGUMENT`。正値時は `now_ns + latency_ns` より前に約定しない        | AC-02, FR-04-1/2, TR-007, TR-024 | `ordering.rs`・`causality.rs` で単調論理時計の進行・逆行拒否・`latency_ns` 境界検査すべて合格（論理時計は `Kernel` 内に統合実装） | Pass | `RUN-002` |
| TC-008   | アクションキュー満杯                        | `action_queue_capacity` 上限到達後に `submit_action` を呼び出す                        | `ERR_QUEUE_FULL` を返し、状態ハッシュが変化せず、`Poisoned` に遷移しない                                   | AC-08, TR-008             | `ordering.rs` で `ERR_QUEUE_FULL`・`Ready` 維持・失敗前後 `state_digest()` 一致すべて合格 | Pass | `RUN-003` |
| TC-009   | 戦略・結果エラー時の保全                    | 戦略コールバックエラー、過去時刻結果、不正 `event_type` 結果を返却                     | `ERR_STRATEGY_FAILURE`（`detail` 設定）/ `ERR_CAUSALITY_VIOLATION` / `ERR_PORT_FAILURE` で `Poisoned`      | BD 3.2節, TR-009, TR-019  | `failures.rs` で全合格 | Pass | `RUN-002` |
| TC-010   | スナップショット保存・分岐・復元一致        | 任意時点で `capture` → 別パラメータで分岐実行 → `restore` → 同一条件で再実行           | 元の実行の最終状態・`HISTORY_RING`・出力・PRNG 系列・トレースとビット単位（SHA-256）で完全一致           | AC-03, FR-03-2, TR-010, TR-017, TR-021 | `snapshot_restore.rs`・`prng.rs`・`rng_wiring.rs` で全合格 | Pass | `RUN-002` |
| TC-011   | 非 seekable フィード / 最大長超過 / IO失敗  | `seekable=false` フィード、`EXEC_STATE`/トークン長超過、`SnapshotPort::store` 失敗で `capture` | `ERR_SNAPSHOT_UNSUPPORTED` / `ERR_SNAPSHOT_IO` を返し状態不変。`state_digest` は非 seekable でも成功      | FR-03-2, TR-011, TR-023   | `snapshot_restore.rs`・`determinism.rs` で全合格 | Pass | `RUN-002` |
| TC-012   | `restore` 検証失敗・適用失敗・`Poisoned` 復旧 | 不正形式・設定不一致で `restore`、適用途中失敗で `restore`、`Poisoned` 状態で正常 `restore` | 検証失敗は状態不変。適用失敗は `Poisoned`。`Poisoned` からの正常 `restore` は `Ready` 復帰・結果一致     | ADR-003 5.1-9, TR-012, TR-013 | `snapshot_restore.rs` で全合格 | Pass | `RUN-002` |
| TC-013   | `Running` 中の再入拒否                      | 戦略コールバック内部から `step` / `run` / `capture` / `restore` / `destroy` 等を呼び出す | すべて `ERR_REENTRANT` を返し、カーネル状態を変更しない                                                    | BD 2.4節, TR-014          | `failures.rs`・`snapshot_restore.rs`・`strategy_arena.rs` で全合格 | Pass | `RUN-002` |
| TC-014   | `run` 停止条件別の終了コード                | 終端到達、`max_events` 到達、`SnapshotTrigger` フラグ付きイベントで `run` を実行       | それぞれ `STEP_FINISHED`、`RUN_LIMIT_REACHED`、`RUN_SNAPSHOT_REQUESTED` を返す                             | TR-015                    | `failures.rs` で全合格 | Pass | `RUN-002` |
| TC-015   | 単一実行・16並列実行・OS間決定論性          | 同一入力・シードで単一実行、16スレッド並列実行、Linux / Windows 各 CI で実行           | 正準バイト列 SHA-256、トレースログ SHA-256、Arrow 出力ハッシュ（境界実装後）が 100% 一致                   | AC-04, AC-07, NFR-01, TR-016, TR-IF-008 | `core/`（`determinism.rs`・`hash.rs`・`ubuntu`/`windows` CI）、FFI（Ubuntu/Windows `ffi-gates`）、Parquet/CSV/バイナリ再現一致がすべて Pass | Pass | `RUN-004` |
| TC-016   | スナップショット・トレース形式検査・原子書き込み | 破損バイト列、非昇順セクション、`reserved != 0`、`run_id` 同名衝突、異常終了後の一時ファイル清掃 | 形式違反は読み込み拒否。同名衝突・清掃はアダプタ層実装後に検証                                             | DS 3.1節, DS 4.3節        | `core`（`snapshot_restore.rs`・`hash.rs`）＋`adapters`（`adapters_contract.rs` 原子書き込み/衝突拒否/`.tmp`スコープ清掃/破損読込拒否/トレース端数破棄）＋Python `test_tc016` 全合格 | Pass | `RUN-004` |
| TC-017   | NFR-03 標準ベンチマーク（正式判定）         | 要件定義書 8章の標準条件（2ストリーム 1,000万イベント, `--release` LTO, Apple M3 主基準機 + `ubuntu-latest` CI） | 毎秒 1,000万イベント以上（`OPEN-06` 確定済み）                                                             | AC-06, NFR-03, QG-008     | Apple M3 (`rustc 1.97.1`): `2-stream+trace+xxh3(10k)` 中央値 **53,974,888 events/s** / `ubuntu-latest` CI: **52,693,705 events/s**（`met`） | Pass | `RUN-005` |
| TC-018   | C ABI レイアウト・`cbindgen` ヘッダ一致     | `EkEventHeader` のサイズ/オフセット静的検査および `cbindgen` 出力とコミットヘッダ比較  | サイズ 32バイト、8バイト境界、全フィールドオフセットが DS と一致し、生成ヘッダ差分ゼロ                     | ADR-003 5.1-1, QG-012, TR-IF-001 | `core-capi` `const` 検査、`cbindgen` 差分ゼロ、C文法構文検査 (`cc -Wall -Wextra -Werror`)、`ctypes.sizeof(EkEventHeader) == 32` 全合格 | Pass | `RUN-003` |
| TC-019   | C ABI 不正引数防御                          | NULL ポインタ、`struct_size` 不一致、`trace_enabled=2` を渡して C ABI 関数を呼び出す  | `ERR_INVALID_ARGUMENT` を返し、未定義動作・クラッシュを起こさない                                          | TR-IF-002                 | `capi_contract.rs` および `test_ffi_contract.py`（`ctypes`）で NULL・`struct_size`・flags 違反時の `-1` 返却を全合格 | Pass | `RUN-003` |
| TC-020   | `V-01`: Python コールバック単位比較スパイク | イベント単位コールバックとバッチ単位コールバックで同一入力を実行しスループットを比較   | 処理時間・境界通過コストを実測記録し、バッチ単位の既定値根拠とする                                         | ADR-003 V-01              | `--release` LTO (N=200k): 単一 `0.1235s` (`1,619,662 ev/s`, `617.4 ns/ev`)、`batch=64` `0.0029s` (`69,286,073 ev/s`, `14.4 ns/ev`, 42.78x)、`batch=256` `0.0016s` (`124,831,007 ev/s`, `8.0 ns/ev`, 77.07x) | Pass | `RUN-003` |
| TC-021   | `V-02`: Arrow PyCapsule ゼロコピー検証      | `export_fills` 等から Polars / PyArrow へ受け渡し、データポインタアドレスと解放を確認  | バッファアドレスが一致（追加コピーなし）、Python オブジェクト破棄時に `release` コールバックが実行される   | ADR-003 V-02, TR-IF-007   | PyArrow `RecordBatchReader.from_stream` と `polars.DataFrame` で検証。`col0` バッファアドレス一致、`del`+`gc` 後 `release_count()==1`、正規化 SHA-256 一致 | Pass | `RUN-003` |
| TC-022   | `V-03`: C ABI / Python 出力 SHA-256 一致    | 同一シナリオ・同一シードを `core-capi` と `bindings/python` の両方から実行して比較     | 最終状態 `state_digest`、トレース、Arrow 出力の SHA-256 が完全一致                                         | ADR-003 V-03, QG-007, TR-IF-003 | `libek_capi` (`ctypes`) と PyO3 `Kernel` の同一 PRNG・アクション実行で 32バイト `state_digest()` 完全一致を合格 | Pass | `RUN-003` |
| TC-023   | `V-04` / `V-06`: パニック・例外と `Poisoned` | コールバック内でパニック / Python 例外を発生させ、その後 `step` / `capture` / `submit_action` を呼ぶ | 未捕捉クラッシュせず `ERR_PANIC` / 例外へ変換され、以後の操作が両境界で `ERR_POISONED` 相当になる          | ADR-003 V-04, V-06, QG-007, TR-IF-004, TR-IF-005 | `capi_contract.rs`（`extern "C-unwind"` + `EK_ERR_PANIC`/`EK_ERR_POISONED` + `restore`復旧）および `test_ffi_contract.py`（`StrategyFailureError.__cause__`・`KernelPanicError`・`KernelPoisonedError`・`restore`復旧）全合格 | Pass | `RUN-003` |
| TC-024   | `V-05`: `ViewGuard` メモリ安全性（Rust/Miri） | Rust 側で入力ビュー・`StrategyArena` ビューをコールバック後に参照するテストを Miri で実行 | Miri 上で未定義動作（UB）が検出されず、無効化フラグにより拒否される                                        | ADR-003 V-05, QG-009      | `cargo +nightly miri test`: `ordering`(5), `snapshot_restore`(5), `view_guard`(3), `capi_contract`(2) の計15件全合格（UB 0件） | Pass | `RUN-003` |
| TC-025   | `V-05`: `ViewGuard` 寿命検査（Python）      | 正常返却後および Python 例外送出後に保持したビューと導出 `memoryview` へアクセス       | すべての経路で `RuntimeError` が送出される                                                                 | ADR-003 V-05, QG-013, TR-IF-006 | 正常返却後・例外送出後・`memoryview` リーク時・`EventBatchView` 全経路で `RuntimeError` 送出を確認（`test_ffi_contract.py`） | Pass | `RUN-003` |
| TC-026   | `StrategyArena` 初期化と読み出し（F-011/F-012） | 開始前の初期化、処理後・`Finished`・境界外・`Poisoned` での拒否、ゼロアロケーション読み出し | `Ready`（`processed_event_count=0`）時のみ書込成功、`Finished` 書込拒否、読み出しは状態不変・確保 0 回   | TR-022                    | 7件全合格（`strategy_arena.rs`） | Pass | `RUN-002` |
| TC-027   | 通常実行ハイブリッドバッチ・通知マスク・v2.0 スナップショット | `strategy_batch_size >= 2` と `strategy_event_mask` を設定して `run` / `capture` / `restore` / `memoryview(batch)` リークを検証 | `ActionArrival`・非購読ギャップ・終端・上限で確定フラッシュ、非購読時もポート/履歴/ハッシュ更新、ステップ中確保 0 回、設定不一致拒否 | TR-027, TR-028, DS 2.3/4.1 | `alloc_free.rs`・`snapshot_restore.rs`・`capi_contract.rs`・`test_ffi_contract.py` で全合格 | Pass | `RUN-008` |
| TC-028   | イベント種別の範囲（名前のない観測・応答）と金融以外の用途 | 応答 17〜31 を返す `ExecutionPort`、種別 7 の観測フィード、`NullEnvironment` で `run` / `capture` / `restore`。範囲外（0、1、15、16、32、100）の応答を返す。範囲外の種別を書き込んだスナップショットを `restore` | 17〜31 は受理して戦略へ通知（マスクで選択可）。範囲外は `ERR_PORT_FAILURE` で `Poisoned`。名前のない種別を含む状態を `restore` でき、復元後の状態ハッシュが中断なしの実行と一致。範囲外の種別を含むスナップショットは `ERR_SNAPSHOT_INVALID`。`NullEnvironment` の `EXEC_STATE` は空 | TR-029, TR-030, DS 2.4/4.1/4.3 | `core/tests/event_kinds.rs`（7件）・`adapters/tests/generic_events.rs`（3件）を追加。CI（ubuntu・windows）で全件合格 | Pass | `RUN-010` |

## 5. 実施結果

| 実行ID  | 実行日     | 実行者・実行環境 | 実行方法                                       | 結果概要                                                   | 証跡                               |
| :------ | :--------- | :--------------- | :--------------------------------------------- | :--------------------------------------------------------- | :--------------------------------- |
| RUN-001 | 2026-11-26 | xzyozi（設計段階） | `python3 .github/scripts/validate_docs.py` 等  | ドキュメント構造・整合性検証のみ実施。コード・Rust CI は未実装 | 本ファイル作成時点の計画登録のみ   |
| RUN-002 | 2026-11-27 | xzyozi（macOS / GitHub Actions Ubuntu & Windows） | `cargo fmt --all --check`、`cargo clippy --workspace --all-targets --locked -- -D warnings`、`check_core_attrs.py`、`cargo test --workspace --locked`、PR #12 全14チェック | `core/` 統合テスト **53 件全合格**（0件失敗）、`QG-001`〜`QG-006` / `QG-010` / `QG-011` 全合格（`v0.0.1`） | GitHub Release tag `v0.0.1` / PR #12 / ローカル実行ログ |
| RUN-003 | 2026-11-27 | xzyozi（macOS ARM64 / Ubuntu GitHub Actions） | `cargo test --workspace --locked`、`cbindgen` 差分/C構文、`maturin build/develop`、`pytest bindings/python/tests`、`ruff`/`mypy`、`cargo +nightly miri test` | `core/` 56件 + `core-capi/` 2件 + Python FFI 6件（`V-01`〜`V-06`）+ Miri 15件 **すべて合格（0失敗・UB 0件）**。`QG-007`/`009`/`012`/`013` 整備完了 | PR #16 / ローカル実行ログ |
| RUN-004 | 2026-11-28 | xzyozi（macOS ARM64 / GitHub Actions Ubuntu & Windows） | PR #25 全12チェック（`audit.yml`/`bench.yml`/`miri.yml`/Windows FFI）、`cargo clippy`/`test --workspace --locked`（`adapters/` 追加後）、`pytest bindings/python/tests` | `core/` 56件 + `core-capi/` 2件 + `adapters/` 3件（`TC-016`・Parquet/CSV/Binary）+ Python 7件 **全合格（0失敗）**。`cargo audit`・リモート Miri・Windows FFI も合格 | PR #25 / PR #26 |
| RUN-005 | 2026-11-28 | xzyozi（macOS ARM64 Apple M3 / Rust 1.97.1 & CI `ubuntu-latest`） | `cargo bench --locked -p event-kernel-core --bench step_throughput`、`bench.yml`（PR #25） | Apple M3 `2-stream+trace+xxh3(10k)` 中央値 **53,974,888 events/s**、CI x86_64 中央値 **52,693,705 events/s**（`OPEN-06` 確定・`TC-017` 正式 Pass） | 本ブランチ実行ログ / PR #25 |
| RUN-006 | 2026-12-01 | xzyozi（macOS ARM64 / ローカル） | `cargo clippy`、`cargo test --workspace --locked`、`maturin develop`、`pytest bindings/python/tests` | `export_equity` 実値化・非整数/`bool`戦略戻り値拒否・`memoryview`保持時非 `Poisoned`・Python ポート例外 `__cause__` 連鎖を実装し全テスト合格 | Issue #34/#36/#37/#38 対応 |
| RUN-007 | 2026-12-03 | xzyozi（macOS ARM64 / ローカル） | `validate_docs.py`、`cargo fmt`/`clippy`/`check_core_attrs.py`、`cargo test --workspace --locked`、`maturin develop`、`pytest bindings/python/tests`、`ruff`/`mypy` | `DS 2.4節` 標準ペイロード配置（`Tick`/`Bar`/`BookUpdate`/`Indicator`/`Timer`/`OrderAck`/`Fill`）定義および `SimExecution` / `SimExecutionAdapter` 整合を検証し、全ワークスペーステスト・Python 16件・文書検証 35件エラー0 合格 | Issue #42 対応 |
| RUN-008 | 2026-12-03 | xzyozi（macOS ARM64 / ローカル） | `cbindgen` 差分/C構文、`validate_docs.py`、`cargo clippy`/`check_core_attrs.py`/`test --workspace --locked`、`maturin develop`、`pytest`、`ruff`/`mypy` | 通常実行ハイブリッドバッチ (`#43`)・`strategy_event_mask` (`#44`)・スナップショット v2.0・C ABI (`0.2`) を検証し、全ワークスペーステスト・Python 17件・文書検証 35件エラー0 合格 | Issue #43/#44 対応 |
| RUN-009 | 2026-12-03 | xzyozi（macOS ARM64 / ローカル + PR CI） | `adapters_contract` (`7件`)・`capi_contract` (`5件`)・`test_ffi_contract.py` (`18件`) の異種マルチフィード結合 E2E シナリオ追加実行および `validate_docs.py` / `clippy` / `ruff` / `mypy` | 異種マルチフィード（Parquet/BinarySoA/CSV、Python 標準 64B、C ABI `feed_count=2`）× `SimExecution` × ハイブリッドバッチ × 通知マスク × Snapshot v2.0 復元 × Arrow/Trace 一致を全件 Pass。併せて検出した `run_one_batch` 終端フラッシュ後の新規アクション継続処理漏れを修正 | 結合E2E試験追加 |
| RUN-010 | 2026-12-04 | xzyozi（GitHub Actions ubuntu-latest・windows-latest、PR #56 の head `c1b68a3`） | `Rust CI`（`cargo fmt --all --check`、`cargo clippy --workspace --all-targets --locked -- -D warnings`、`check_core_attrs.py`、`cargo test --workspace --locked`、FFI・ヘッダ・wheel のゲート）、`Python CI`、`Validate docs`、`Validate Mermaid diagrams`、`CI` | 全 9 チェックが成功。`TC-028` の 10 件（`event_kinds.rs` 7件、`generic_events.rs` 3件）を含む全試験が合格。ローカル（Windows、Rust なし）では `validate_docs.py`（35件、エラー0）のみ実施 | Actions run: Rust CI `47282382133`、Python CI `47282382072`、Validate docs `47282382128`、Validate Mermaid diagrams `47282382165`、CI `47282382176` |
| RUN-011 | 2026-12-05 | xzyozi（macOS ARM64 / ローカル） | `cbindgen` 差分検証、`validate_docs.py`、`check_core_attrs.py`、`cargo fmt`/`clippy`/`test --workspace --locked`、`cargo build -p event-kernel-capi --release`、`maturin develop`、`pytest`（18件）、`ruff`/`mypy` | Issue #57（`EnvironmentPort`/`on_observation`、`KernelConfig` 64B 汎用化、`SNAPSHOT_FORMAT_MAJOR=3`、C ABI `1.0`）を適用し、`v2` ヘッダ拒否・`env_state_max_bytes` 不一致検査を含め全ワークスペーステスト・Python 18件・文書検証 35件エラー0 合格 | Issue #57 対応 |
| RUN-012 | 2026-12-06 | xzyozi（macOS ARM64 / ローカル） | `validate_docs.py`、`check_core_attrs.py`、`cargo fmt`/`clippy`/`test --workspace --locked`、`cargo test -p event-kernel-adapters --no-default-features`、`cargo bench --bench step_throughput`、`maturin develop`、`pytest`（18件）、`ruff`/`mypy` | Issue #58（`finance/` クレート新設、ゼロアロケーション標準ペイロード Codec/`BookUpdateView`、`MarketKernel` ラッパ、`adapters` の `parquet` feature 分離、`bindings/python` `Fill` 共通化）で全ワークスペーステスト・`finance_contract` 3件・`adapters --no-default-features`・Python 18件・文書検証 35件エラー0・`NFR-03` 合格 | Issue #58 対応 |
| RUN-013 | 2026-12-09 | xzyozi（macOS ARM64 / ローカル） | `cargo bench --locked -p event-kernel-core --bench step_throughput`、`cargo fmt`/`clippy`/`test --workspace --locked`、`cargo test -p event-kernel-adapters --all-features`、`validate_docs.py`、`check_core_attrs.py` | Issue #77（`core/src/kernel/dispatch.rs` のホットパス 5 関数へ `#[inline(always)]` 付与）により `baseline` `45,551,572 → 51,284,152 events/s`（+12.59%）、`trace+xxh3(10k)` `47,861,928 → 50,879,749 events/s`、`2-stream+trace+xxh3(10k)` `45,433,603 → 49,181,588 events/s` を記録し決定論ハッシュ完全一致・全テスト合格を確認 | Issue #77 対応 |

- **総合判定**: **合格（全テスト項目 Pass）**
- **判定理由**: `core/`（56件）・`core-capi/`（2件）・`adapters/`（3件）・Python 契約テスト（7件）・Miri（15件）・GitHub Actions（Ubuntu/Windows CI・`bench.yml`・`miri.yml`・`audit.yml`）・および確定基準機（`OPEN-06`）上の `TC-017`（NFR-03 5倍以上）まですべて合格し、`EX-001`〜`EX-003` はすべて解除済みとなった。

## 6. 未実施・対象外・テスト差異

| ID     | 対象項目                           | 状態   | 理由・標準との差異                                                       | 影響・リスク                                               | 代替確認・対応                                                 | 承認者・期限           |
| :----- | :--------------------------------- | :----- | :----------------------------------------------------------------------- | :--------------------------------------------------------- | :------------------------------------------------------------- | :--------------------- |
| EX-001 | ワークスペース単体・結合テスト全般 | 解除済み | `core/` 56件、`core-capi/` 2件、`adapters/` 3件、Python 7件を整備・全合格 | 4層すべての契約・原子永続化・決定論性・寿命検査を検証済み | 継続的に `ci-rust.yml` / `ci-python.yml` で検証                | xzyozi / 完了（`RUN-004`） |
| EX-002 | `V-01`〜`V-06` FFI スパイク        | 解除済み | `RUN-003` で `core-capi/`・`bindings/python/` を実装し `V-01`〜`V-06`・Miri を完了 | 境界性能・PyCapsule・SHA-256 一致・`Poisoned`・寿命検査の検証完了 | `ADR-003` を `accepted`、要件 `OPEN-02` を解決済みに更新済み | xzyozi / 完了（`RUN-003`） |
| EX-003 | `AC-06` 性能ベンチマーク           | 解除済み | `OPEN-06`（Apple M3 主基準実機 + `ubuntu-latest` x86_64 CI 回帰環境）を確定 | NFR-03（1,000万 events/s）に対し 5,200万〜5,400万 events/s を確認 | `bench.yml`（`QG-008`）により定期回帰計測を継続               | xzyozi / 完了（`RUN-005`） |

## 7. 関連文書

- **要求・機能仕様**: [要件定義書](../features/deterministic-event-kernel-requirements.md)
- **基本・詳細・データ構造・IF設計**: [EK-BD-001 基本設計書](../design/EK-BD-001_基本設計書.md)、[EK-DD-001 カーネルコア詳細設計書](../design/EK-DD-001_カーネルコア詳細設計書.md)、[EK-DS-001 データ構造仕様書](../design/EK-DS-001_データ構造仕様書.md)、[EK-IF-001 IF仕様書](../design/EK-IF-001_IF仕様書.md)
- **環境仕様・構築手順**: [EK-ENV-001 環境・開発基盤仕様書](../setup/EK-ENV-001_環境・開発基盤仕様書.md)、[EK-SETUP-001 環境構築手順書](../setup/EK-SETUP-001_環境構築手順書.md)
- **実装記録・ADR**: [コア縦切り実装計画](../analysis/コア縦切り実装計画.md)、[ADR-003 Python FFI境界方式の選定](../adr/003-python-ffi-boundary.md)、[ADR-004 coreのメモリ確保方針](../adr/004-core-memory-allocation.md)

## 8. 作成完了チェック

- [x] `document_role`、`ssot_scope`、`status`、`owner` を Frontmatter へ設定した。
- [x] 目的、対象範囲、対象外、関連する要求・設計を記入した。
- [x] 採用したテスト戦略と、プロジェクト固有の合格基準を記入した。
- [x] 対象 Seam（公開境界）と検証範囲を記載した。
- [x] テストケースに期待結果、根拠（`AC`/`TR`/`V`/`DS` ID）、実績、判定、証跡枠を記録した。
- [x] 品質ゲートは `EK-ENV-001` を参照し、実行コマンドや合格基準を再掲していない。
- [x] 未実施・対象外・差異の理由と影響を `EX-001`〜`EX-003` として記録した。
- [x] テスト文書が要求・設計の正本を上書きしていないことを確認した。
- [x] 秘密情報や利用者固有の認証情報を記載していない。
- [x] `EK-DD-001` および `EK-IF-001` への相対リンクを追加した。

## 9. 改訂履歴 (Change Log)

| 版数    | 改訂日     | 変更者 | 変更内容・変更理由 (Why)                                                                                               |
| :------ | :--------- | :----- | :--------------------------------------------------------------------------------------------------------------------- |
| Rev.0.1 | 2026-11-26 | xzyozi | 初版ドラフト。要件定義書 `AC-01`〜`AC-08`、ADR-003 `V-01`〜`V-06`、DD/DS/IF 機能テスト要件に対応するテスト計画を策定。 |
| Rev.0.2 | 2026-11-27 | xzyozi | `EK-DD-001`・`EK-IF-001`・`EK-SETUP-001` リンク追加、および `v0.0.1` の `core/` 53件合格・CI・H1 参考値（`RUN-002`, `TC-001`〜`TC-017`, `TC-026`）を反映。 |
| Rev.0.3 | 2026-11-27 | xzyozi | `core-capi/`・`bindings/python/` 実装および `V-01`〜`V-06` スパイク・Miri 検証結果（`RUN-003`, `TC-008`, `TC-018`〜`TC-025`, `EX-002` 解除）を反映。 |
| Rev.0.4 | 2026-11-28 | xzyozi | PR #25（Ubuntu/Windows FFI・`bench.yml`・`miri.yml`・`audit.yml`）および `adapters/` クレート（原子永続化・Parquet/CSV/バイナリ フィード・`TC-016`・`EX-001` 解除・`RUN-004`）を反映（Issue #17/#18）。 |
| Rev.0.5 | 2026-11-28 | xzyozi | `OPEN-06`（Apple M3 主基準実機 + `ubuntu-latest` x86_64 CI 回帰）確定、`TC-017` 正式 Pass、`EX-003` 解除、`RUN-005` 記録、および `status` を `approved` へ更新（Issue #19/#20）。 |
| Rev.1.0 | 2026-11-28 | xzyozi | `TC-007` 判定整理およびレビュー指摘に基づく境界・異常系ハードニングテスト追記を反映し、`version: "1.0"` を確定した。 |
| Rev.1.1 | 2026-12-01 | xzyozi | `export_equity` 実値化、非整数/`bool`戻り値拒否、`memoryview`保持時の状態不変、Python ポート例外 `__cause__` 検証（`RUN-006`）を反映した。 |
| Rev.1.2 | 2026-12-03 | xzyozi | `EK-DS-001` 2.4節標準ペイロード配置追加と `SimExecution`/`SimExecutionAdapter` `Fill` 整合・全フィード 64B 往復検証（`RUN-007`）を追記した（Issue #42）。 |
| Rev.1.3 | 2026-12-03 | xzyozi | 通常実行ハイブリッドバッチ・`strategy_event_mask`・スナップショット v2.0・C ABI (`0.2`) 検証（`TC-027`, `RUN-008`）を反映した（Issue #43/#44）。 |
| Rev.1.4 | 2026-12-03 | xzyozi | `adapters`/`core-capi`/Python 全境界に異種マルチフィード・ハイブリッドバッチ・通知マスク・Snapshot v2.0・Arrow/Trace 一致の結合 E2E 試験（`RUN-009`）を追加し、`run_one_batch` 終端フラッシュ時のアクション継続修正を反映した。 |
| Rev.1.5 | 2026-12-04 | xzyozi | イベント種別の範囲（応答 17〜31、名前のない観測・応答の保存・復元）と `NullEnvironment` の試験 `TC-028`（TR-029、TR-030）を追加した。PR #56 の CI で全件合格を確認した（`RUN-010`）。 |
| Rev.1.6 | 2026-12-05 | xzyozi | Issue #57（`EnvironmentPort` / `on_observation`、`KernelConfig` 64B 化・`SNAPSHOT_FORMAT_MAJOR=3`、C ABI `1.0`）の全ワークスペース・FFI 契約検証（`RUN-011`）を追記した。 |
| Rev.1.7 | 2026-12-06 | xzyozi | Issue #58（`finance/` クレート分離・`MarketKernel` ラッパ・`adapters` `parquet` feature 化・`bindings/python` `Fill` 共通化）の検証結果（`RUN-012`）を追記した。 |
| Rev.1.8 | 2026-12-08 | xzyozi | 継続的な CI 自動集計結果の参照先として `EK-TEST-002_自動試験成績書.md` へのリンクを追記した（Issue #73）。 |
| Rev.1.9 | 2026-12-09 | xzyozi | Issue #77（`core/src/kernel/dispatch.rs` の 5 関数への `#[inline(always)]` 付与による `step_throughput` 回復検証）の実測結果（`RUN-013`）を追記した。 |
