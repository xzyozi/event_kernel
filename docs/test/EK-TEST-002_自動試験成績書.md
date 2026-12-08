---
title: "自動試験成績書（CI / ローカル自動生成）"
document_type: "test_plan_report"
document_number: "EK-TEST-002"
document_role: "evidence"
ssot_scope: "test_evidence"
status: "approved"
version: "1.0"
created_at: "2026-12-08"
updated_at: "2026-12-08"
author: "xzyozi"
owner: "xzyozi"
purpose: "CI（およびローカル統合実行）で計測した Rust / Python テスト結果と step_throughput 性能実測値・前回比を自動集計し、転記漏れゼロの試験成績書として記録するため"
related_documents:
  - "ドキュメントガバナンス（相対パス: ../README.md）"
  - "EK-TEST-001 テスト計画・結果報告書（相対パス: ./EK-TEST-001_テスト計画・結果報告書.md）"
  - "Deterministic Event Kernel システム要件定義書（相対パス: ../features/deterministic-event-kernel-requirements.md）"
---

# 自動試験成績書（`EK-TEST-002`）

> 本ファイルは `.github/scripts/generate_test_report.py` により自動生成されます。**手動で直接編集しないでください**（文面・基準の修正は `docs/test/TEMPLATE/test_report.template.md` を編集してください）。

---

## 1. 実行メタ情報・総合判定

| 項目 | 値 |
| :--- | :--- |
| **総合判定** | **PASS** |
| **実行日時 (UTC / JST)** | `2026-12-08 12:14:39 UTC / 2026-12-08 21:14:39 JST` |
| **対象ブランチ / タグ** | `feat/perf-report-python-bench` |
| **対象リビジョン** | `4d9378e2d867` |
| **実行環境 (OS / CPU)** | `Darwin 23.3.0 (arm64), 8 vCPU` |
| **ツールチェーン** | `rustc 1.99.0 (b940084d7 2026-09-28) (Homebrew) / Python 3.12.15` |

---

## 2. テスト・ベンチマークサマリー

| カテゴリ | 総数 / 計測数 | 成功 / 達成 | 失敗 / スキップ | 判定 |
| :--- | :---: | :---: | :---: | :---: |
| **Rust テスト（workspace + `adapters --all-features`）** | 91 | 91 | 0 / 0 | PASS |
| **Python テスト（`pytest`）** | 23 | 23 | 0 / 0 | PASS |
| **性能測定（`step_throughput` / `NFR-03 >= 10M events/s`）** | 7 | 7 | 0 / 0 | PASS |

---

## 3. 性能測定結果（`NFR-03` 閾値判定・前回ベースライン比較）

| ケース | 閾値 | 今回実測 (median) | 前回基準 | 前回比 | 補足 (ハッシュ / Pythonピークメモリ) | 判定 |
| :--- | :---: | :---: | :---: | :---: | :--- | :---: |
| `baseline` | `>= 10,000,000 events/s` | **48,386,088 events/s** | 32,043,002 events/s | +51.00% | `0x0000000000000000` | **PASS** |
| `trace+xxh3(10k)` | `>= 10,000,000 events/s` | **47,883,535 events/s** | 30,770,660 events/s | +55.61% | `0xc245a0c173fb3f93` | **PASS** |
| `2-stream+trace+xxh3(10k)` | `>= 10,000,000 events/s` | **46,275,717 events/s** | 29,286,400 events/s | +58.01% | `0x6d2725eeb186117c` | **PASS** |
| `py:on_event` | `>= 50,000 events/s` | **370,498 events/s** | - | - | elapsed=53.98ms, py_peak=782.24KB | **PASS** |
| `py:on_events(batch=256)` | `>= 200,000 events/s` | **5,005,590 events/s** | - | - | elapsed=9.99ms, py_peak=1959.07KB | **PASS** |
| `py:NativeNoopStrategy` | `>= 1,000,000 events/s` | **5,652,425 events/s** | - | - | elapsed=35.38ms, py_peak=7805.98KB | **PASS** |
| `py:NativeSmaCrossStrategy` | `>= 1,000,000 events/s` | **5,441,868 events/s** | - | - | elapsed=36.75ms, py_peak=7806.46KB | **PASS** |

---

## 4. テスト詳細（折りたたみ明細）

### 4.1 失敗ケース抜粋

失敗ケース・閾値未達ケースはありません（すべて **PASS**）。

### 4.2 Rust テストスイート別結果

<details>
<summary>Rust テストバイナリ別集計（全 20 スイート）</summary>

| # | Passed | Failed | Ignored |
| :---: | :---: | :---: | :---: |
| 1 | 6 | 0 | 0 |
| 2 | 3 | 0 | 0 |
| 3 | 5 | 0 | 0 |
| 4 | 5 | 0 | 0 |
| 5 | 4 | 0 | 0 |
| 6 | 7 | 0 | 0 |
| 7 | 4 | 0 | 0 |
| 8 | 7 | 0 | 0 |
| 9 | 5 | 0 | 0 |
| 10 | 2 | 0 | 0 |
| 11 | 4 | 0 | 0 |
| 12 | 5 | 0 | 0 |
| 13 | 4 | 0 | 0 |
| 14 | 2 | 0 | 0 |
| 15 | 5 | 0 | 0 |
| 16 | 7 | 0 | 0 |
| 17 | 3 | 0 | 0 |
| 18 | 4 | 0 | 0 |
| 19 | 6 | 0 | 0 |
| 20 | 3 | 0 | 0 |

</details>

### 4.3 Python テストケース別結果（JUnit XML）

<details>
<summary>Python テスト全 23 件明細（クリックで展開）</summary>

| テスト名 | 所要時間 (s) | 結果 |
| :--- | :---: | :---: |
| `bindings.python.tests.test_ffi_contract::test_tc018_tc019_capi_abi_version_layout_and_null_guards` | 0.006 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc020_v01_single_and_batch_callback_paths` | 0.008 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc021_v02_arrow_pycapsule_zero_copy_release_and_digest` | 0.014 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc022_v03_capi_and_python_pyo3_state_digest_parity` | 0.001 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc023_v04_v06_exception_panic_poison_and_restore_recovery` | 0.001 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc025_v05_qg013_view_guard_lifetime_invalidation` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_tc016_python_disk_snapshot_and_trace_adapters` | 0.022 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_export_equity_values_custom_exec_and_failure_exclusion` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[-1]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[err]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[1.5]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[None]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[True]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[False]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_strategy_rejects_non_integer_and_bool_returns[1099511627776]` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_port_exceptions_preserve_cause` | 0.000 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_python_batch_execution_subscription_mask_and_snapshot_v2` | 0.018 | **PASSED** |
| `bindings.python.tests.test_ffi_contract::test_e2e_python_multifeed_std_payload_batch_mask_arrow_and_snapshot_v2` | 0.027 | **PASSED** |
| `bindings.python.tests.test_finance_wrapper::test_generic_kernel_with_null_environment` | 0.000 | **PASSED** |
| `bindings.python.tests.test_finance_wrapper::test_generic_kernel_export_events_zero_copy_arrow` | 0.006 | **PASSED** |
| `bindings.python.tests.test_finance_wrapper::test_finance_kernel_and_payload_codecs` | 0.000 | **PASSED** |
| `bindings.python.tests.test_native_strategy::test_native_noop_and_periodic_strategies_with_generic_kernel` | 0.000 | **PASSED** |
| `bindings.python.tests.test_native_strategy::test_native_sma_cross_strategy_parity_with_python_reference` | 0.000 | **PASSED** |

</details>
