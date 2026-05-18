# Databricks notebook source
# DBTITLE 1,タイトル
# MAGIC %md
# MAGIC # 動画データの処理と分析
# MAGIC Volume 内の動画からフレーム抽出・音声文字起こしを行い、AI で要約・分類します。
# MAGIC
# MAGIC ## 処理の流れ
# MAGIC 1. 10秒おきにフレームを抽出し、frames Volume に JPEG 保存
# MAGIC 2. 音声トラックを抽出し、faster-whisper で文字起こし
# MAGIC 3. テキスト＋画像データを用いて AI で動画の要約・分類

# COMMAND ----------

# DBTITLE 1,依存パッケージのインストール
# MAGIC %pip install imageio[ffmpeg] imageio-ffmpeg faster-whisper Pillow openai -q
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,設定読み込み
# MAGIC %run ./config

# COMMAND ----------

# DBTITLE 1,追加定数の定義
import os

FRAMES_VOLUME = "frames"
FRAMES_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{FRAMES_VOLUME}"
AUDIO_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/audio"

FRAME_INTERVAL_SECONDS = 10
WHISPER_MODEL_SIZE = "base"

LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"

CLASSIFICATION_CATEGORIES = ["animation", "cartoon", "educational", "documentary", "nature", "entertainment", "promotional"]

print(f"動画ソース: {VOLUME_PATH}")
print(f"フレーム保存先: {FRAMES_PATH}")
print(f"音声保存先: {AUDIO_PATH}")
print(f"フレーム間隔: {FRAME_INTERVAL_SECONDS}秒")
print(f"Whisper モデル: {WHISPER_MODEL_SIZE}")
print(f"LLM エンドポイント: {LLM_ENDPOINT}")

# COMMAND ----------

# DBTITLE 1,Volume・テーブルの作成
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{FRAMES_VOLUME}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.audio")

os.makedirs(FRAMES_PATH, exist_ok=True)
os.makedirs(AUDIO_PATH, exist_ok=True)

spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.video_frames")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.video_frames (
  video_id STRING,
  frame_index INT,
  timestamp_seconds DOUBLE,
  file_path STRING,
  width INT,
  height INT,
  file_size_bytes BIGINT
) USING DELTA
""")

spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.video_transcriptions")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.video_transcriptions (
  video_id STRING,
  language STRING,
  language_probability DOUBLE,
  duration_seconds DOUBLE,
  full_text STRING,
  segments_json STRING,
  audio_file_path STRING,
  processing_time_seconds DOUBLE
) USING DELTA
""")

spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.video_analysis_results")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.video_analysis_results (
  video_id STRING,
  title STRING,
  summary STRING,
  classification STRING,
  frame_descriptions STRING,
  key_topics STRING
) USING DELTA
""")

print("Volume・テーブル作成完了")

# COMMAND ----------

# DBTITLE 1,動画メタデータの読み込みと処理状況の確認
video_metadata_df = spark.table(f"{CATALOG}.{SCHEMA}.video_metadata").toPandas()
print(f"動画数: {len(video_metadata_df)}")
display(spark.table(f"{CATALOG}.{SCHEMA}.video_metadata"))

# COMMAND ----------

# DBTITLE 1,Step 1: フレーム抽出（10秒おき）
import subprocess
import imageio_ffmpeg
from PIL import Image
from datetime import datetime

import shutil

# Prefer system ffmpeg (full codec support) over imageio-ffmpeg (may lack AAC)
system_ffmpeg = shutil.which("ffmpeg")
if system_ffmpeg:
    ffmpeg_exe = system_ffmpeg
    print(f"System ffmpeg を使用: {ffmpeg_exe}")
else:
    ffmpeg_exe = imageio_ffmpeg.get_ffmpeg_exe()
    print(f"imageio-ffmpeg を使用: {ffmpeg_exe}")

# Verify ffmpeg can handle audio
probe_result = subprocess.run([ffmpeg_exe, "-codecs"], capture_output=True, text=True, timeout=10)
has_aac = "aac" in probe_result.stdout.lower()
print(f"AAC デコーダ: {'あり' if has_aac else 'なし'}")

print("=" * 60)
print("Step 1: フレーム抽出（10秒おき）")
print("=" * 60)


def get_video_duration(video_path):
    """ffprobe で動画の長さを取得"""
    try:
        cmd = [ffmpeg_exe, "-i", video_path, "-f", "null", "-"]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        for line in result.stderr.split("\n"):
            if "Duration:" in line:
                parts = line.split("Duration:")[1].split(",")[0].strip()
                h, m, s = parts.split(":")
                return float(h) * 3600 + float(m) * 60 + float(s)
    except Exception:
        pass
    return 0


def extract_frames_for_video(video_id, video_path, interval=10):
    """1本の動画からフレームを抽出"""
    output_dir = os.path.join(FRAMES_PATH, video_id)
    os.makedirs(output_dir, exist_ok=True)

    duration = get_video_duration(video_path)
    if duration <= 0:
        print(f"  動画長を取得できません")
        return []

    print(f"  動画長: {duration:.1f}秒")

    frame_records = []
    timestamps = list(range(0, int(duration), interval))

    for ts in timestamps:
        output_file = os.path.join(output_dir, f"frame_{ts:06d}.jpg")

        if os.path.exists(output_file) and os.path.getsize(output_file) > 100:
            try:
                img = Image.open(output_file)
                w, h = img.size
                img.close()
            except Exception:
                w, h = 0, 0
            frame_records.append({
                "video_id": video_id,
                "frame_index": len(frame_records),
                "timestamp_seconds": float(ts),
                "file_path": output_file,
                "width": w, "height": h,
                "file_size_bytes": os.path.getsize(output_file),
            })
            continue

        try:
            cmd = [
                ffmpeg_exe,
                "-ss", str(ts),
                "-i", video_path,
                "-vframes", "1",
                "-q:v", "2",
                "-y",
                output_file,
            ]
            subprocess.run(cmd, capture_output=True, timeout=30)

            if os.path.exists(output_file) and os.path.getsize(output_file) > 100:
                img = Image.open(output_file)
                w, h = img.size
                img.close()
                frame_records.append({
                    "video_id": video_id,
                    "frame_index": len(frame_records),
                    "timestamp_seconds": float(ts),
                    "file_path": output_file,
                    "width": w, "height": h,
                    "file_size_bytes": os.path.getsize(output_file),
                })
        except Exception as e:
            print(f"  フレーム抽出失敗 ({ts}s): {e}")

    return frame_records


all_frame_records = []
for idx, row in video_metadata_df.iterrows():
    vid = row["video_id"]
    print(f"[{idx+1}/{len(video_metadata_df)}] フレーム抽出: {row['title']}")
    records = extract_frames_for_video(vid, row["file_path"], FRAME_INTERVAL_SECONDS)
    all_frame_records.extend(records)
    print(f"  -> {len(records)} フレーム抽出")

if all_frame_records:
    from pyspark.sql.types import IntegerType
    frames_write_df = spark.createDataFrame(all_frame_records)
    frames_write_df = frames_write_df \
        .withColumn("frame_index", frames_write_df["frame_index"].cast(IntegerType())) \
        .withColumn("width", frames_write_df["width"].cast(IntegerType())) \
        .withColumn("height", frames_write_df["height"].cast(IntegerType()))
    frames_write_df.write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.video_frames")
    print(f"\n合計 {len(all_frame_records)} フレームを保存しました")
else:
    print("\n新規フレームはありません")

# COMMAND ----------

# DBTITLE 1,Step 2: 音声抽出と文字起こし
import time
import json
from faster_whisper import WhisperModel

print("=" * 60)
print("Step 2: 音声抽出と文字起こし")
print("=" * 60)

print(f"Whisper モデル ({WHISPER_MODEL_SIZE}) をロード中...")
whisper_model = WhisperModel(WHISPER_MODEL_SIZE, device="cpu", compute_type="int8")
print("モデルロード完了")
print()


def probe_video_streams(video_path):
    """動画のストリーム情報を取得"""
    try:
        cmd = [ffmpeg_exe, "-i", video_path, "-hide_banner"]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        streams = [l.strip() for l in result.stderr.split("\n") if "Stream" in l]
        return streams
    except Exception:
        return []


def extract_audio_wav(video_id, video_path):
    """動画から音声を WAV 16kHz mono で抽出"""
    # Use /tmp for extraction (avoids FUSE volume issues), then copy
    tmp_path = f"/tmp/audio_{video_id}.wav"
    final_path = os.path.join(AUDIO_PATH, f"{video_id}.wav")

    if os.path.exists(final_path) and os.path.getsize(final_path) > 1000:
        return final_path

    # First check if video has audio stream
    streams = probe_video_streams(video_path)
    has_audio = any("Audio:" in s for s in streams)
    if not has_audio:
        print(f"  ストリーム: {streams}")
        print(f"  -> 音声ストリームなし")
        return None

    audio_stream_info = [s for s in streams if "Audio:" in s]
    print(f"  音声検出: {audio_stream_info[0] if audio_stream_info else 'unknown'}")

    try:
        cmd = [
            ffmpeg_exe,
            "-i", video_path,
            "-vn",
            "-acodec", "pcm_s16le",
            "-ar", "16000",
            "-ac", "1",
            "-y",
            tmp_path,
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)

        if os.path.exists(tmp_path) and os.path.getsize(tmp_path) > 1000:
            # Copy to volume
            import shutil as sh
            sh.copy2(tmp_path, final_path)
            os.remove(tmp_path)
            return final_path

        # Debug output
        err_lines = [l for l in result.stderr.split("\n") if l.strip()]
        print(f"  ffmpeg returncode: {result.returncode}")
        print(f"  Last stderr: {err_lines[-1] if err_lines else 'N/A'}")
        return None
    except Exception as e:
        print(f"  音声抽出エラー: {e}")
        return None


def transcribe_audio(video_id, audio_path):
    """faster-whisper で音声を文字起こし"""
    if not audio_path:
        return None

    try:
        start = time.time()
        segments_gen, info = whisper_model.transcribe(
            audio_path, beam_size=5, language=None, vad_filter=True,
        )

        segment_list = []
        text_parts = []
        for seg in segments_gen:
            segment_list.append({
                "start": round(seg.start, 2),
                "end": round(seg.end, 2),
                "text": seg.text.strip(),
            })
            text_parts.append(seg.text.strip())

        elapsed = time.time() - start
        full_text = " ".join(text_parts)

        return {
            "video_id": video_id,
            "language": info.language,
            "language_probability": round(info.language_probability, 3),
            "duration_seconds": round(info.duration, 2),
            "full_text": full_text if full_text else "[音声認識結果なし]",
            "segments_json": json.dumps(segment_list, ensure_ascii=False),
            "audio_file_path": audio_path,
            "processing_time_seconds": round(elapsed, 2),
        }
    except Exception as e:
        print(f"  文字起こしエラー: {e}")
        return None


all_transcriptions = []
for idx, row in video_metadata_df.iterrows():
    vid = row["video_id"]
    print(f"[{idx+1}/{len(video_metadata_df)}] 文字起こし: {row['title']}")

    audio_path = extract_audio_wav(vid, row["file_path"])
    if audio_path:
        print(f"  音声抽出完了 ({os.path.getsize(audio_path)/1024:.0f} KB)")
        result = transcribe_audio(vid, audio_path)
        if result:
            print(f"  言語: {result['language']} (確信度: {result['language_probability']})")
            print(f"  テキスト長: {len(result['full_text'])} 文字, 処理時間: {result['processing_time_seconds']}秒")
            preview = result["full_text"][:120]
            print(f"  プレビュー: {preview}...")
            all_transcriptions.append(result)
        else:
            all_transcriptions.append({
                "video_id": vid, "language": "unknown", "language_probability": 0.0,
                "duration_seconds": 0.0, "full_text": "[文字起こし失敗]",
                "segments_json": "[]", "audio_file_path": audio_path,
                "processing_time_seconds": 0.0,
            })
    else:
        print(f"  音声トラックなし")
        all_transcriptions.append({
            "video_id": vid, "language": "unknown", "language_probability": 0.0,
            "duration_seconds": 0.0, "full_text": "[音声トラックなし]",
            "segments_json": "[]", "audio_file_path": "",
            "processing_time_seconds": 0.0,
        })
    print()

if all_transcriptions:
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType
    trans_schema = StructType([
        StructField("video_id", StringType()),
        StructField("language", StringType()),
        StructField("language_probability", DoubleType()),
        StructField("duration_seconds", DoubleType()),
        StructField("full_text", StringType()),
        StructField("segments_json", StringType()),
        StructField("audio_file_path", StringType()),
        StructField("processing_time_seconds", DoubleType()),
    ])
    spark.createDataFrame(all_transcriptions, schema=trans_schema) \
        .write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.video_transcriptions")
    print(f"合計 {len(all_transcriptions)} 件の文字起こしを保存しました")
else:
    print("新規の文字起こしはありません")

# COMMAND ----------

# DBTITLE 1,文字起こし結果の確認
display(spark.sql(f"""
  SELECT video_id, language, language_probability,
         duration_seconds, processing_time_seconds,
         LEFT(full_text, 200) AS text_preview
  FROM {CATALOG}.{SCHEMA}.video_transcriptions
  ORDER BY video_id
"""))

# COMMAND ----------

# DBTITLE 1,Step 3: フレーム画像の説明生成（Vision AI）
import base64
from openai import OpenAI

print("=" * 60)
print("Step 3: フレーム画像の説明生成")
print("=" * 60)

workspace_url = spark.conf.get("spark.databricks.workspaceUrl")
api_token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

client = OpenAI(
    api_key=api_token,
    base_url=f"https://{workspace_url}/serving-endpoints",
)

# 利用可能なビジョンモデルを検出
VISION_CANDIDATES = [
    "databricks-claude-sonnet-4-6",
    "databricks-claude-sonnet-4-5",
    "databricks-claude-sonnet-4",
    "databricks-llama-4-maverick",
]

vision_endpoint = None
for candidate in VISION_CANDIDATES:
    try:
        test_resp = client.chat.completions.create(
            model=candidate,
            messages=[{"role": "user", "content": "Say OK"}],
            max_tokens=5,
        )
        if test_resp.choices:
            vision_endpoint = candidate
            print(f"ビジョンモデル検出: {vision_endpoint}")
            break
    except Exception:
        continue

if not vision_endpoint:
    print("警告: ビジョンモデルが見つかりませんでした。テキストのみで分析します。")


def describe_frame(frame_path):
    """フレーム画像を説明する"""
    if not vision_endpoint:
        return None
    try:
        with open(frame_path, "rb") as f:
            b64 = base64.b64encode(f.read()).decode()

        resp = client.chat.completions.create(
            model=vision_endpoint,
            messages=[{
                "role": "user",
                "content": [
                    {"type": "text", "text": "Describe this video frame in 2-3 sentences. Focus on characters, actions, setting, and visual style."},
                    {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{b64}"}},
                ],
            }],
            max_tokens=150,
        )
        return resp.choices[0].message.content.strip()
    except Exception as e:
        print(f"  フレーム説明エラー: {str(e)[:80]}")
        return None


# 各動画の代表フレーム（先頭・中間・末尾）を説明
frame_descriptions_map = {}

frames_df = spark.table(f"{CATALOG}.{SCHEMA}.video_frames").toPandas()

for vid in video_metadata_df["video_id"].tolist():
    vid_frames = frames_df[frames_df["video_id"] == vid].sort_values("timestamp_seconds")
    if vid_frames.empty:
        frame_descriptions_map[vid] = ""
        continue

    # 先頭・中間・末尾のフレームを選択
    indices = [0]
    if len(vid_frames) > 2:
        indices.append(len(vid_frames) // 2)
    if len(vid_frames) > 1:
        indices.append(len(vid_frames) - 1)

    descriptions = []
    for i in indices:
        frame_path = vid_frames.iloc[i]["file_path"]
        ts = vid_frames.iloc[i]["timestamp_seconds"]
        desc = describe_frame(frame_path)
        if desc:
            descriptions.append(f"[{ts:.0f}s] {desc}")

    combined = " | ".join(descriptions) if descriptions else ""
    frame_descriptions_map[vid] = combined
    if descriptions:
        print(f"  {vid}: {len(descriptions)} フレーム記述完了")

print(f"\nフレーム記述完了: {sum(1 for v in frame_descriptions_map.values() if v)} 件")

# COMMAND ----------

# DBTITLE 1,Step 4: AI による動画の要約
print("=" * 60)
print("Step 4: AI による動画の要約")
print("=" * 60)

# 文字起こし結果を取得
trans_df = spark.table(f"{CATALOG}.{SCHEMA}.video_transcriptions").toPandas()

# LLM エンドポイントでの要約
summary_records = []

for _, row in video_metadata_df.iterrows():
    vid = row["video_id"]
    title = row["title"]

    trans_row = trans_df[trans_df["video_id"] == vid]
    transcription = trans_row.iloc[0]["full_text"] if not trans_row.empty else "[テキストなし]"

    frame_desc = frame_descriptions_map.get(vid, "")

    prompt = f"""You are analyzing a video. Based on the following information, write a comprehensive summary (3-5 sentences in Japanese) of what this video is about.

Title: {title}
Audio Transcription: {transcription[:2000]}
Visual Description of Key Frames: {frame_desc[:1000] if frame_desc else '[No visual data]'}

Summary:"""

    print(f"  要約生成: {title} ... ", end="")
    try:
        resp = client.chat.completions.create(
            model=LLM_ENDPOINT,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=300,
            temperature=0.3,
        )
        summary = resp.choices[0].message.content.strip()
        print(f"完了 ({len(summary)} 文字)")
    except Exception as e:
        # フォールバック: ai_generate() SQL関数を試す
        print(f"SDK失敗、ai_generate()で再試行...")
        try:
            result = spark.sql(f"""
                SELECT ai_generate('{prompt[:500].replace("'", "''")}') AS summary
            """).collect()
            summary = result[0]["summary"] if result else f"[要約生成失敗: {str(e)[:50]}]"
        except Exception as e2:
            summary = f"[要約生成失敗]"
            print(f"失敗: {str(e2)[:60]}")

    summary_records.append({
        "video_id": vid,
        "title": title,
        "summary": summary,
        "frame_descriptions": frame_desc,
    })

print(f"\n要約生成完了: {len(summary_records)} 件")

# COMMAND ----------

# DBTITLE 1,Step 5: AI による動画の分類
print("=" * 60)
print("Step 5: AI による動画の分類")
print("=" * 60)

categories_str = ", ".join(CLASSIFICATION_CATEGORIES)

for rec in summary_records:
    vid = rec["video_id"]
    text_for_classify = f"{rec['title']}. {rec['summary']}"

    print(f"  分類: {rec['title']} ... ", end="")
    try:
        prompt = f"""Classify this video into exactly one of these categories: {categories_str}

Video information: {text_for_classify[:500]}

Respond with only the category name, nothing else."""

        resp = client.chat.completions.create(
            model=LLM_ENDPOINT,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=20,
            temperature=0.1,
        )
        classification = resp.choices[0].message.content.strip().lower()
        # カテゴリリストにあるか確認
        matched = [c for c in CLASSIFICATION_CATEGORIES if c in classification]
        rec["classification"] = matched[0] if matched else classification
        print(f"-> {rec['classification']}")
    except Exception as e:
        # フォールバック: ai_classify() を試す
        try:
            cats_sql = ", ".join(f"'{c}'" for c in CLASSIFICATION_CATEGORIES)
            result = spark.sql(f"""
                SELECT ai_classify('{text_for_classify[:200].replace("'", "''")}', ARRAY({cats_sql})) AS cls
            """).collect()
            rec["classification"] = str(result[0]["cls"]) if result else "unknown"
            print(f"-> {rec['classification']}")
        except Exception as e2:
            rec["classification"] = "unknown"
            print(f"失敗: {str(e2)[:60]}")

    # キートピック抽出
    try:
        trans_row = trans_df[trans_df["video_id"] == vid]
        transcription = trans_row.iloc[0]["full_text"] if not trans_row.empty else ""

        prompt_topics = f"""Extract 3-5 key topics from this video. Return as a comma-separated list.

Title: {rec['title']}
Summary: {rec['summary'][:300]}
Transcription excerpt: {transcription[:500]}

Key topics:"""

        resp = client.chat.completions.create(
            model=LLM_ENDPOINT,
            messages=[{"role": "user", "content": prompt_topics}],
            max_tokens=100,
            temperature=0.2,
        )
        rec["key_topics"] = resp.choices[0].message.content.strip()
    except Exception:
        rec["key_topics"] = ""

print(f"\n分類完了: {len(summary_records)} 件")

# COMMAND ----------

# DBTITLE 1,分析結果をテーブルに保存
if summary_records:
    # 既存結果を上書き
    spark.sql(f"DELETE FROM {CATALOG}.{SCHEMA}.video_analysis_results")
    analysis_df = spark.createDataFrame(summary_records)
    analysis_df.write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.video_analysis_results")
    print(f"分析結果を保存しました: {len(summary_records)} 件")

# COMMAND ----------

# DBTITLE 1,処理結果のサマリー
print("=" * 60)
print("処理結果サマリー")
print("=" * 60)

frames_stats = spark.sql(f"""
  SELECT COUNT(DISTINCT video_id) as videos, COUNT(*) as frames,
         ROUND(SUM(file_size_bytes)/1024/1024, 1) as size_mb
  FROM {CATALOG}.{SCHEMA}.video_frames
""").collect()[0]
print(f"\nフレーム: {frames_stats['frames']} 枚 ({frames_stats['videos']} 動画, {frames_stats['size_mb']} MB)")

trans_stats = spark.sql(f"""
  SELECT COUNT(*) as total,
         SUM(CASE WHEN full_text NOT LIKE '[%' THEN 1 ELSE 0 END) as with_audio,
         ROUND(AVG(duration_seconds), 1) as avg_duration,
         ROUND(AVG(processing_time_seconds), 1) as avg_proc_time
  FROM {CATALOG}.{SCHEMA}.video_transcriptions
""").collect()[0]
print(f"文字起こし: {trans_stats['total']} 件 (音声あり: {trans_stats['with_audio']} 件)")
print(f"  平均動画長: {trans_stats['avg_duration']}秒, 平均処理時間: {trans_stats['avg_proc_time']}秒")

analysis_count = spark.sql(f"""
  SELECT COUNT(*) as cnt FROM {CATALOG}.{SCHEMA}.video_analysis_results
""").collect()[0]["cnt"]
print(f"分析結果: {analysis_count} 件")

print("\n--- 分類分布 ---")
display(spark.sql(f"""
  SELECT classification, COUNT(*) as count
  FROM {CATALOG}.{SCHEMA}.video_analysis_results
  GROUP BY classification ORDER BY count DESC
"""))

# COMMAND ----------

# DBTITLE 1,最終結果の表示
display(spark.sql(f"""
  SELECT
    a.video_id,
    a.title,
    a.classification,
    a.summary,
    a.key_topics,
    t.language,
    ROUND(t.duration_seconds, 1) AS duration_sec,
    (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.video_frames vf WHERE vf.video_id = a.video_id) AS num_frames
  FROM {CATALOG}.{SCHEMA}.video_analysis_results a
  LEFT JOIN {CATALOG}.{SCHEMA}.video_transcriptions t ON a.video_id = t.video_id
  ORDER BY a.title
"""))
