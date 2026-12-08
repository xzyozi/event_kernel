# Deterministic Event Kernel (`event_kernel`)

決定論的リプレイと先読みバイアス（Look-ahead Bias）の構造的排除を両立させる、イベント駆動カーネル基盤です。

- **リリース**: `v3.0.1`（汎用カーネル基盤と `finance/` クレート・`event_kernel.finance` ラッパの分離、C ABI `1.0`、ネイティブ Rust 戦略、スナップショット形式 v3.0。`v0.1.x` / `v0.2.x` のスナップショットは読み込めません）
- **言語構成**: Rust コア（`core/`、`#![no_std]` + `#![forbid(unsafe_code)]` + 初期化時のみ `alloc`）、C ABI（`core-capi/`）、外部ポートアダプタ（`adapters/`）、Python ホスト連携（`bindings/python/`、PyO3 + Arrow PyCapsule）

## リポジトリ構成

- `core/` (`event-kernel-core` / `ek_core`): カーネル本体（イベントループ、K-way マージ、履歴リングバッファ、アクションキュー、Xoshiro256++ PRNG、XXH3-64 / SHA-256 トレース、スナップショット保存・復元、`ViewLease`/`ViewGuard`）とテスト・ベンチマーク
- `core-capi/` (`event-kernel-capi` / `ek_capi`): `cbindgen` 生成 C ヘッダ（`core-capi/include/event_kernel.h`）付き C ABI 境界層
- `adapters/` (`event-kernel-adapters` / `ek_adapters`): 汎用アダプタ（Parquet〔`parquet` feature〕 / CSV / バイナリ / メモリフィード、原子ディスクスナップショット保存（`.eksnap`）、トレース永続化（`.ektrace`）、`NullEnvironment`）
- `finance/` (`event-kernel-finance` / `ek_finance`): 金融ドメイン実装（`EK-DS-001` 2.4節の標準ペイロード型・ゼロアロケーション Codec/`BookUpdateView`、`SimExecutionAdapter`、静的ディスパッチ維持の `MarketKernel` / `FinanceConfig` ラッパ）
- `bindings/python/` (`event_kernel._core`): PyO3 拡張、`StrategyContext` / ビュー寿命管理、Arrow PyCapsule（`__arrow_c_stream__`）、契約テスト
- `docs/`: 要件定義、ADR、基本/詳細/データ構造/IF 設計書、環境仕様・構築手順書、テスト計画・結果報告書（SSOT 運用は [docs/README.md](docs/README.md) を参照）
- `.github/`: Rust / FFI（Ubuntu/Windows）/ Benchmark / Miri / Security Audit / Python / ドキュメント / Mermaid CI ワークフローと検証スクリプト

## 主要ドキュメント（正本インデックス）

| 領域 | 文書 | 位置づけ |
| :--- | :--- | :--- |
| 文書統治・用語 | [docs/README.md](docs/README.md) / [CONTEXT.md](CONTEXT.md) | 文書分類・SSOT・用語定義 |
| 要件定義 | [deterministic-event-kernel-requirements.md](docs/features/deterministic-event-kernel-requirements.md) | 機能要件・非機能要件・受け入れ条件（`AC-01`〜`AC-08`） |
| 判断記録 (ADR) | [ADR-001](docs/adr/001-document-governance-and-ssot.md) / [ADR-002](docs/adr/002-core-language-rust.md) / [ADR-003](docs/adr/003-python-ffi-boundary.md) / [ADR-004](docs/adr/004-core-memory-allocation.md) | SSOT・Rust 採用・Python FFI 境界案・メモリ確保方針 |
| 基本設計 (BD) | [EK-BD-001_基本設計書.md](docs/design/EK-BD-001_基本設計書.md) | ヘキサゴナル構成・責務境界・保全方針 |
| 詳細設計 (DD) | [EK-DD-001_カーネルコア詳細設計書.md](docs/design/EK-DD-001_カーネルコア詳細設計書.md) | 関数契約・ステップ処理手順・状態遷移・機能テスト要件 |
| データ構造 (DS) | [EK-DS-001_データ構造仕様書.md](docs/design/EK-DS-001_データ構造仕様書.md) | `EventHeader`・スナップショット/トレース形式・原子書き込み |
| 外部 IF (IF) | [EK-IF-001_IF仕様書.md](docs/design/EK-IF-001_IF仕様書.md) | `core-capi` C ABI・`bindings/python` API・Arrow 出力契約 |
| 環境仕様・手順 | [EK-ENV-001](docs/setup/EK-ENV-001_環境・開発基盤仕様書.md) / [EK-SETUP-001](docs/setup/EK-SETUP-001_環境構築手順書.md) | ツールチェーン・品質ゲート（`QG-001`〜`QG-014`）・構築手順 |
| テスト計画・結果 | [EK-TEST-001_テスト計画・結果報告書.md](docs/test/EK-TEST-001_テスト計画・結果報告書.md) | 検証計画・`TC-001`〜`TC-026` 検証実績・ベンチ/Miri/FFI証跡 |
| 実装計画・実測記録 | [コア縦切り実装計画.md](docs/analysis/コア縦切り実装計画.md) | `core/` 段階的実装の判断経緯とベンチマーク記録 |

## Rust から利用する（サブモジュール等）

利用側の `Cargo.toml` に `core/`（および `std` 環境で既製アダプタを使う場合は `adapters/`）への path 依存を追加します（crate は公開していません）。コード中のライブラリ名は `core/` が `ek_core`、`adapters/` が `ek_adapters` です。Rust 1.97 以上が必要です。

```toml
[dependencies]
event-kernel-core = { path = "external/event_kernel/core" }
# 既製の汎用フィード・永続化実装を使う場合（Parquet 利用時は features = ["parquet"] を指定）
event-kernel-adapters = { path = "external/event_kernel/adapters" }
# 金融ドメインの標準ペイロード型・SimExecutionAdapter・MarketKernel ラッパを使う場合
event-kernel-finance = { path = "external/event_kernel/finance" }
```

### 提供方針（`core/` は trait のみ、汎用実装は `adapters/`、金融実装は `finance/`）

- **`core/` (`ek_core`, `#![no_std]`)**: 既製のフィード・環境実装は持たず、入出力は trait（ポート）のみで受け取ります。最小の `no_std` / `#![forbid(unsafe_code)]` 境界を保つための方針です（詳細は [EK-DD-001](docs/design/EK-DD-001_カーネルコア詳細設計書.md) 2.7 節、2.8 節と `core/src/ports.rs`）。
- **`adapters/` (`ek_adapters`, `std` / `#![forbid(unsafe_code)]`)**: 汎用的な外部ポート実装を提供します（金融ドメイン知識を含みません）。
  - **フィード（`EventFeedPort`）**: `VecFeedAdapter`（インメモリ、既定で `seekable: true`）、`CsvFeed`、`BinarySoaFeed`、`ParquetFeed`（`parquet` feature、明示オプトイン）
  - **環境（`EnvironmentPort`）**: `NullEnvironment`（無状態・応答なし）
  - **永続化（`SnapshotPort` / `TraceSink`）**: `MemorySnapshotStore`、`DiskSnapshotStore`（原子書き込み）、`DiskTraceSink`、`TraceLogReader`
- **`finance/` (`ek_finance`, `std` / `#![forbid(unsafe_code)]`)**: 金融ドメイン向けの既製実装・ラッパを提供します。
  - **標準ペイロード型・Codec**: `Tick` / `Bar` / `BookUpdateView` / `Indicator` / `Timer` / `OrderAck` / `Fill`（`#[inline]` かつゼロアロケーション）
  - **約定環境（`EnvironmentPort`）**: `SimExecutionAdapter`（決定論遅延・状態保存/復元対応）
  - **上位ラッパ**: `FinanceConfig` / `MarketKernel`（具象型ジェネリクスによる静的ディスパッチ維持）
  - **注意（`NFR-02`）**: `SimExecutionAdapter` は汎用 `std` 実装であり `on_arrival` 内で `Vec` / `VecDeque` を確保するため、ホットパス動的確保ゼロ（`NFR-02`）が必須の用途では `core/` のポート trait を自前で実装してください。また `adapters/Cargo.toml` の `parquet` 依存は明示オプトイン（`default = []`）です。

### `core/` のポート実装範囲（自前実装する場合）

| trait | 利用側の実装 | 必須メソッド | 既定実装があるメソッド |
| :--- | :--- | :--- | :--- |
| `EventFeedPort` | 必須（または `ek_adapters` 利用） | `peek_next_timestamp`, `pop_next` | `position`, `validate_position`, `seek`（既定は位置を戻せないフィード） |
| `ExecutionPort` | 必須（または `ek_adapters` 利用） | `on_arrival`, `on_market_event`, `poll_result` | `capture_state`, `validate_state`, `restore_state`（既定は状態なし） |
| `Strategy` | 必須 | `on_event` | なし |
| `TraceSink` | 任意（または `DiskTraceSink` 利用） | `write_header`, `write` | `is_present`。登録しない場合は `Kernel::create` / `create_multi`（内部で `NoTraceSink`）、登録する場合は `Kernel::create_with_trace` / `create_multi_with_trace` |
| `SnapshotPort` | 任意（または `MemorySnapshotStore` / `DiskSnapshotStore` 利用） | `store` | なし。`Kernel::capture` を呼ぶときだけ渡す |

- 複数フィードを使う場合は `Kernel::create_multi` または `Kernel::create_multi_with_trace` を使います。
- スナップショットの保存（`Kernel::capture`）と復元（`Kernel::restore`）を使う場合は、`EventFeedPort` の `position` が `seekable: true` を返し、`seek` と `validate_position` も実装してください。位置を戻せないフィードがあると、保存は `ERR_SNAPSHOT_UNSUPPORTED` で失敗します。`ExecutionPort` の内部状態を持つ場合は `capture_state` / `validate_state` / `restore_state` も実装します。
- `core/` 単体での実装例は `core/tests/common/mod.rs`（`VecFeed`、`FillNextExec`、`RecordingStrategy`）と `core/benches/step_throughput.rs`（いずれもテスト・計測用で非公開 API）、`ek_adapters` の利用例は `adapters/tests/adapters_contract.rs` を参照してください。
- Python の `InMemoryMarketFeed` / `SimExecution` は `bindings/python` 内のラッパ型であり、Rust からは代わりに `ek_adapters` の `VecFeedAdapter` / `SimExecutionAdapter` を利用します。

## Python から利用する（サブモジュール等）

PyPI や事前配布 wheel は公開していないため、サブモジュールとして追加して利用側環境で都度ビルドします（`bindings/python/` は `v0.1.0` 以降の `main` および `develop` ブランチに配置されています）。

### 1. 前提環境

- **ブランチ**: `main`（`v0.1.0` 以降）または `develop`（最新開発版）
- **Rust**: `rustup` / `cargo`（`rust-toolchain.toml` 指定の `1.97.1` が自動選択されます）
- **Python / `uv`**: Python 3.10 以上（`requires-python = ">=3.10"`）、`uv`
- **C ツールチェーン**: Windows は MSVC Build Tools、Linux は `cc` / `gcc`、macOS は Xcode Command Line Tools
- **`maturin`**: `bindings/python/pyproject.toml` の `[build-system]` によりビルド分離環境へ自動導入されるため、利用側プロジェクトへの事前インストールは不要です

### 2. 追加とインストール

```bash
git submodule add -b main https://github.com/xzyozi/event_kernel external/event_kernel
uv venv
uv pip install ./external/event_kernel/bindings/python
```

- `uv pip install -v` を指定すると、`maturin pep517 build-wheel` により `bindings/python/pyproject.toml`（`module-name = "event_kernel._core"`）および workspace の `release` プロファイル（LTO・`panic = "unwind"`）でビルドされた wheel が生成・導入されます（Arrow 出力も利用する場合は利用側環境へ `pyarrow` / `polars` / `numpy` を別途追加してください）。

### 3. サブモジュール更新時の再インストール

```bash
git submodule update --remote external/event_kernel
uv pip install --reinstall ./external/event_kernel/bindings/python
```

- ローカルディレクトリ指定の `uv pip install ./external/event_kernel/bindings/python` でも変更時に再ビルドされますが、利用側の `pyproject.toml` 経由やキャッシュを確実にバイパスするため更新時は `--reinstall`（`uv sync` 運用時は `uv sync --reinstall-package event-kernel`）を推奨します。

### 4. 失敗時の見分け方・契約テスト実行

- **`Failed to build event-kernel` / `Call to maturin.build_wheel failed` / `Cargo metadata failed`（`rustc` / `cargo` 実行不可）**: Rust ツールチェーン未導入または `PATH`（例: `~/.cargo/bin`）未設定です。サブモジュール配下で `rustc --version`（`1.97.1`）と C コンパイラの有無を確認してください。
- **サブモジュール配下の FFI 契約テスト（`test_ffi_contract.py`）を回す場合**: テスト依存（`pytest numpy pyarrow polars`）に加えて C ABI 共有ライブラリ（`ek_capi`）が必要なため、先に以下を実行してください（未ビルド時は `libek_capi` 参照の 2 件が `FileNotFoundError` になります）。

```bash
(cd external/event_kernel && cargo build -p event-kernel-capi --locked --release)
uv pip install pytest numpy pyarrow polars
.venv/bin/pytest external/event_kernel/bindings/python/tests/test_ffi_contract.py -v
```

## ローカル検証コマンド

環境ごとの前提や詳細手順は [EK-SETUP-001](docs/setup/EK-SETUP-001_環境構築手順書.md) を参照してください。

```bash
# Rust ワークスペース（QG-001〜QG-006）
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
python3 .github/scripts/check_core_attrs.py
cargo test --workspace --locked

# FFI 契約・C ヘッダ・wheel（QG-007, QG-012, QG-013）
uv sync --extra dev --extra ffi --locked
cargo build -p event-kernel-capi --locked
uv run --no-sync maturin develop --manifest-path bindings/python/Cargo.toml --locked
uv run --no-sync pytest bindings/python/tests -v

# Python 品質（QG-010）
uv run --no-sync ruff check . && uv run --no-sync ruff format --check . && uv run --no-sync mypy . && uv run --no-sync pytest

# ドキュメント・Mermaid 検証（QG-011）
python3 .github/scripts/validate_docs.py docs README.md
node .github/scripts/validateMermaidMarkdown.mjs --all
```
