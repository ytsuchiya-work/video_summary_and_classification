# video_summary_and_classification

動画データを構造化し、AI による要約・分類を行って検索可能にするデモプロジェクト。

YouTube-8M Dataset を参考に、パブリックドメインの動画をダウンロードし、フレーム抽出・音声文字起こし・AI 分析を一気通貫で実行します。

## アーキテクチャ

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          Databricks Workspace                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌──────────┐    ┌────────────────────────┐    ┌────────────────────────┐  │
│  │  config  │◄───┤ 動画データのダウンロード │    │ 動画データの処理と分析  │  │
│  └──────────┘    └────────────┬───────────┘    └───────────┬────────────┘  │
│       │                       │                             │               │
│       ▼                       ▼                             ▼               │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     Unity Catalog                                    │   │
│  │  ┌─────────────────────────────────────────────────────────────┐    │   │
│  │  │  Schema: ytsuchiya.video_analysis                           │    │   │
│  │  │                                                             │    │   │
│  │  │  Volumes:                                                   │    │   │
│  │  │    /raw_videos  ← 動画ファイル (.mp4)                       │    │   │
│  │  │    /frames      ← フレーム画像 (.jpg)                       │    │   │
│  │  │    /audio       ← 音声ファイル (.wav)                       │    │   │
│  │  │                                                             │    │   │
│  │  │  Tables:                                                    │    │   │
│  │  │    video_metadata          (動画情報)                       │    │   │
│  │  │    video_frames            (フレーム情報)                   │    │   │
│  │  │    video_transcriptions    (文字起こし結果)                 │    │   │
│  │  │    video_analysis_results  (AI分析結果)                     │    │   │
│  │  └─────────────────────────────────────────────────────────────┘    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                 Model Serving Endpoints                              │   │
│  │    databricks-meta-llama-3-3-70b-instruct  (要約・分類・トピック)    │   │
│  │    databricks-claude-sonnet-4-6            (フレーム画像記述)        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

## 処理フロー

```
動画ダウンロード          動画の処理と分析
─────────────────     ──────────────────────────────────────────────────────────

                      ┌───────────────┐
┌──────────────┐      │  pip install  │
│ YouTube-8M   │      │  (faster-     │
│ マッピング   │      │   whisper,    │
│ 確認         │      │   openai等)   │
└──────┬───────┘      └───────┬───────┘
       │                      │
       ▼                      ▼
┌──────────────┐      ┌───────────────┐     ┌───────────────┐
│ サンプル動画 │      │ フレーム抽出  │     │  音声抽出     │
│ ダウンロード │─────▶│ (10秒おき)    │     │  (WAV 16kHz)  │
│ (10本)       │      │  ffmpeg       │     │  ffmpeg       │
└──────┬───────┘      └───────┬───────┘     └───────┬───────┘
       │                      │                      │
       ▼                      ▼                      ▼
┌──────────────┐      ┌───────────────┐     ┌───────────────┐
│ メタデータ   │      │ JPEG保存      │     │ faster-whisper│
│ テーブル保存 │      │ → frames Vol. │     │ 文字起こし    │
└──────────────┘      └───────┬───────┘     └───────┬───────┘
                              │                      │
                              ▼                      ▼
                      ┌───────────────┐     ┌───────────────┐
                      │ Vision AI     │     │ 文字起こし    │
                      │ フレーム記述  │     │ テーブル保存  │
                      │ (Claude)      │     └───────┬───────┘
                      └───────┬───────┘             │
                              │                      │
                              ▼                      ▼
                      ┌──────────────────────────────────────┐
                      │         LLM (Llama 3.3 70B)          │
                      │  ・動画要約（日本語）                 │
                      │  ・カテゴリ分類                       │
                      │  ・キートピック抽出                   │
                      └──────────────────┬───────────────────┘
                                         │
                                         ▼
                      ┌──────────────────────────────────────┐
                      │    video_analysis_results テーブル    │
                      └──────────────────────────────────────┘
```

## ER 図

```
┌─────────────────────────┐       ┌─────────────────────────────────┐
│    video_metadata        │       │         video_frames             │
├─────────────────────────┤       ├─────────────────────────────────┤
│ video_id (STRING) PK     │──┐    │ video_id (STRING) FK             │
│ title (STRING)           │  │    │ frame_index (INT)                │
│ category (STRING)        │  ├───▶│ timestamp_seconds (DOUBLE)       │
│ source (STRING)          │  │    │ file_path (STRING)               │
│ file_path (STRING)       │  │    │ width (INT)                      │
│ file_size_bytes (BIGINT) │  │    │ height (INT)                     │
└─────────────────────────┘  │    │ file_size_bytes (BIGINT)         │
                              │    └─────────────────────────────────┘
                              │
                              │    ┌─────────────────────────────────┐
                              │    │    video_transcriptions          │
                              │    ├─────────────────────────────────┤
                              ├───▶│ video_id (STRING) FK             │
                              │    │ language (STRING)                │
                              │    │ language_probability (DOUBLE)    │
                              │    │ duration_seconds (DOUBLE)        │
                              │    │ full_text (STRING)               │
                              │    │ segments_json (STRING)           │
                              │    │ audio_file_path (STRING)         │
                              │    │ processing_time_seconds (DOUBLE) │
                              │    └─────────────────────────────────┘
                              │
                              │    ┌─────────────────────────────────┐
                              │    │   video_analysis_results         │
                              │    ├─────────────────────────────────┤
                              └───▶│ video_id (STRING) FK             │
                                   │ title (STRING)                   │
                                   │ summary (STRING)                 │
                                   │ classification (STRING)          │
                                   │ frame_descriptions (STRING)      │
                                   │ key_topics (STRING)              │
                                   └─────────────────────────────────┘
```

## 使用技術

| カテゴリ | 技術 | 用途 |
|---------|------|------|
| プラットフォーム | Databricks (DBR 16.2) | ノートブック実行環境 |
| ストレージ | Unity Catalog Volumes | 動画・フレーム・音声ファイル管理 |
| テーブル | Delta Lake | メタデータ・分析結果の永続化 |
| フレーム抽出 | FFmpeg (system) | 動画から10秒間隔でJPEG抽出 |
| 音声抽出 | FFmpeg (system) | 動画からWAV 16kHz mono抽出 |
| 音声認識 | faster-whisper (base, CPU, int8) | 音声の文字起こし (多言語対応) |
| 画像認識 | Claude Sonnet 4.6 (Model Serving) | フレーム画像の内容記述 |
| テキスト生成 | Llama 3.3 70B (Model Serving) | 動画要約・分類・トピック抽出 |
| API | OpenAI SDK → Databricks Model Serving | LLM/Vision モデル呼び出し |

## プロジェクト構成

| ファイル | 種類 | 概要 |
|---------|------|------|
| `config` | Notebook | カタログ・スキーマ・ボリュームの定義と作成 |
| `動画データのダウンロード` | Notebook | パブリックドメイン動画のダウンロードとメタデータ保存 |
| `動画データの処理と分析` | Notebook | フレーム抽出・文字起こし・AI分析の実行 |
| `README.md` | File | 本ファイル |

## 実行手順

### 前提条件

- Databricks ワークスペースへのアクセス
- Unity Catalog のカタログ作成権限（または既存カタログの USE 権限）
- Single Node クラスタ（i3.xlarge 以上推奨、CPU のみで動作）
- Model Serving エンドポイントへのアクセス権限

### Step 1: `config` ノートブックを確認

保存先の設定を確認・変更します:

```python
CATALOG = "ytsuchiya"        # カタログ名
SCHEMA = "video_analysis"    # スキーマ名
VOLUME = "raw_videos"        # 動画ボリューム名
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
```

### Step 2: `動画データのダウンロード` を実行

パブリックドメインのサンプル動画（10本、計 ~220MB）をダウンロードします。

- ソース: W3Schools テスト動画 + Archive.org パブリックドメイン作品
- 出力: `/Volumes/ytsuchiya/video_analysis/raw_videos/*.mp4`
- テーブル: `video_metadata` にメタデータ保存

### Step 3: `動画データの処理と分析` を実行

動画から以下の処理を自動実行します:

1. **依存パッケージのインストール** (~30秒)
   - `imageio-ffmpeg`, `faster-whisper`, `Pillow`, `openai`

2. **フレーム抽出** (~60秒)
   - 各動画から10秒間隔でJPEGフレームを抽出
   - `/Volumes/ytsuchiya/video_analysis/frames/{video_id}/` に保存
   - 結果: 329フレーム

3. **音声文字起こし** (~2-3分)
   - FFmpeg で音声トラックを WAV 16kHz mono に変換
   - faster-whisper (base モデル, CPU, int8) で文字起こし
   - 言語自動検出、VADフィルタ有効

4. **Vision AI フレーム記述** (~1-2分)
   - 各動画の代表フレーム（先頭・中間・末尾）を選択
   - Claude Sonnet でフレーム画像の内容を記述

5. **AI 要約・分類** (~1-2分)
   - 文字起こし + フレーム記述を組み合わせて日本語要約生成
   - カテゴリ分類: animation, cartoon, educational, documentary, nature, entertainment, promotional
   - キートピック抽出（3-5個）

### 実行時間の目安

| フェーズ | 時間 |
|---------|------|
| クラスタ起動 | ~5-6分 |
| pip install + restart | ~30秒 |
| フレーム抽出 (10動画) | ~60秒 |
| 音声抽出 + 文字起こし | ~2-3分 |
| Vision AI + LLM 分析 | ~2-3分 |
| **合計** | **~12-15分** (クラスタ起動含む) |

## データソース

| ソース | 動画数 | 内容 |
|--------|--------|------|
| [W3Schools](https://www.w3schools.com/html/html5_video.asp) | 3本 | テスト用短編クリップ (Big Buck Bunny, Bear, Ocean) |
| [Archive.org](https://archive.org/) | 7本 | パブリックドメイン作品 (Popeye, Betty Boop, Superman 等) |
| [YouTube-8M](https://research.google.com/youtube8m/) | 参照 | 動画IDマッピングの参照元 |

## クラスタ設定

```
Runtime:        16.2.x-scala2.12
Node Type:      i3.xlarge (4 vCPU, 30.5 GB RAM)
Workers:        0 (Single Node)
Security Mode:  SINGLE_USER (Unity Catalog 必須)
```

## 注意事項

- 初回実行時はテーブルを DROP & CREATE するため、既存データは上書きされます
- 音声トラックが無い動画（短いテストクリップなど）は `[音声トラックなし]` として記録されます
- Vision AI のモデルは自動検出されます（Claude Sonnet → Llama 4 Maverick の順で試行）
- LLM エンドポイントが利用できない場合、`ai_generate()` / `ai_classify()` SQL 関数にフォールバックします
