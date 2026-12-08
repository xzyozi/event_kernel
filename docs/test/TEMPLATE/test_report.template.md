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
  - "ドキュメントガバナンス（相対パス: ../../README.md）"
  - "EK-TEST-001 テスト計画・結果報告書（相対パス: ../EK-TEST-001_テスト計画・結果報告書.md）"
  - "Deterministic Event Kernel システム要件定義書（相対パス: ../../features/deterministic-event-kernel-requirements.md）"
---

# 自動試験成績書（`EK-TEST-002`）

> 本ファイルは `.github/scripts/generate_test_report.py` により自動生成されます。**手動で直接編集しないでください**（文面・基準の修正は `docs/test/TEMPLATE/test_report.template.md` を編集してください）。

---

## 1. 実行メタ情報・総合判定

| 項目 | 値 |
| :--- | :--- |
| **総合判定** | **{{OVERALL_STATUS}}** |
| **実行日時 (UTC / JST)** | `{{RUN_TIMESTAMP}}` |
| **対象ブランチ / タグ** | `{{GIT_REF}}` |
| **対象リビジョン** | `{{GIT_SHA}}` |
| **実行環境 (OS / CPU)** | `{{OS_INFO}}` |
| **ツールチェーン** | `{{TOOLCHAIN_INFO}}` |

---

## 2. テスト・ベンチマークサマリー

| カテゴリ | 総数 / 計測数 | 成功 / 達成 | 失敗 / スキップ | 判定 |
| :--- | :---: | :---: | :---: | :---: |
| **Rust テスト（workspace + `adapters --all-features`）** | {{RUST_TOTAL}} | {{RUST_PASSED}} | {{RUST_FAILED}} / {{RUST_IGNORED}} | {{RUST_STATUS}} |
| **Python テスト（`pytest`）** | {{PY_TOTAL}} | {{PY_PASSED}} | {{PY_FAILED}} / {{PY_SKIPPED}} | {{PY_STATUS}} |
| **性能測定（`step_throughput` / `NFR-03 >= 10M events/s`）** | {{BENCH_TOTAL}} | {{BENCH_MET}} | {{BENCH_UNMET}} / 0 | {{BENCH_STATUS}} |

---

## 3. 性能測定結果（`NFR-03` 閾値判定・前回ベースライン比較）

{{BENCH_TABLE}}

---

## 4. テスト詳細（折りたたみ明細）

### 4.1 失敗ケース抜粋

{{FAILURE_EXTRACT}}

### 4.2 Rust テストスイート別結果

{{RUST_DETAILS}}

### 4.3 Python テストケース別結果（JUnit XML）

{{PY_DETAILS}}
