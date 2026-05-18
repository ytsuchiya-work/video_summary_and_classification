# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,タイトル
# MAGIC %md
# MAGIC # 動画データのダウンロード
# MAGIC YouTube-8M Dataset を参照し、動画をダウンロードしてボリュームに保存します。
# MAGIC
# MAGIC 参考: https://research.google.com/youtube8m/
# MAGIC <br>
# MAGIC GitHub: https://github.com/google/youtube-8m#download-dataset-locally
# MAGIC
# MAGIC ## 処理の流れ
# MAGIC 1. YouTube-8M の動画IDマッピングから Video ID を取得
# MAGIC 2. サンプル動画をダウンロード
# MAGIC 3. 動画メタデータを Delta Table に保存

# COMMAND ----------

# DBTITLE 1,設定読み込み
# MAGIC %run ./config

# COMMAND ----------

# DBTITLE 1,Step 1: YouTube-8M 動画IDマッピングの確認
import requests

print("=" * 60)
print("Step 1: YouTube-8M 動画IDマッピングの確認")
print("=" * 60)

sample_ids = []
url = "http://data.yt8m.org/2/j/v/0a.js"
try:
    response = requests.get(url, timeout=30)
    if response.status_code == 200:
        for line in response.text.split("\n"):
            if line.startswith("i(") and len(sample_ids) < 5:
                parts = line.split('"')
                if len(parts) >= 4:
                    sample_ids.append({"hash": parts[1], "youtube_id": parts[3]})
        print("YouTube-8M マッピングファイルから取得したサンプル:")
        for s in sample_ids:
            print(f"  ハッシュ: {s['hash']} -> YouTube ID: {s['youtube_id']}")
except Exception as e:
    print(f"マッピングファイルの取得に失敗: {e}")

print()
print("YouTube-8M は数百万の動画特徴量を TFRecord 形式で提供しています。")
print("以下では、分析用のサンプル動画をボリュームに保存します。")

# COMMAND ----------

# DBTITLE 1,Step 2: サンプル動画のダウンロード
import os
import subprocess

os.makedirs(VOLUME_PATH, exist_ok=True)

print("=" * 60)
print("Step 2: サンプル動画のダウンロード")
print("=" * 60)
print(f"保存先: {VOLUME_PATH}")
print()

SAMPLE_VIDEOS = [
    {"id": "sample_bunny", "url": "https://www.w3schools.com/html/mov_bbb.mp4",
     "title": "Big Buck Bunny (clip)", "category": "animation"},
    {"id": "sample_bear", "url": "https://www.w3schools.com/html/movie.mp4",
     "title": "Bear (clip)", "category": "nature"},
    {"id": "sample_ocean", "url": "https://www.w3schools.com/tags/movie.mp4",
     "title": "Ocean (clip)", "category": "nature"},
    {"id": "archive_popeye", "url": "https://archive.org/download/Popeye_forPresident/Popeye_forPresident_512kb.mp4",
     "title": "Popeye for President (1956)", "category": "cartoon"},
    {"id": "archive_duck_cover", "url": "https://archive.org/download/DuckandC1951/DuckandC1951_512kb.mp4",
     "title": "Duck and Cover (1951)", "category": "educational"},
    {"id": "archive_betty_moocher", "url": "https://archive.org/download/bb_minnie_the_moocher/bb_minnie_the_moocher_512kb.mp4",
     "title": "Betty Boop - Minnie the Moocher (1932)", "category": "cartoon"},
    {"id": "archive_betty_noise", "url": "https://archive.org/download/bb_stop_that_noise/bb_stop_that_noise_512kb.mp4",
     "title": "Betty Boop - Stop That Noise", "category": "cartoon"},
    {"id": "archive_popeye_fright", "url": "https://archive.org/download/popeye_fright_to_the_finish/popeye_fright_to_the_finish_512kb.mp4",
     "title": "Popeye - Fright To The Finish", "category": "cartoon"},
    {"id": "archive_woody", "url": "https://archive.org/download/woody_woodpecker_pantry_panic/woody_woodpecker_pantry_panic_512kb.mp4",
     "title": "Woody Woodpecker - Pantry Panic", "category": "cartoon"},
    {"id": "archive_superman", "url": "https://archive.org/download/superman_eleventh_hour/superman_eleventh_hour_512kb.mp4",
     "title": "Superman - Eleventh Hour (1942)", "category": "cartoon"},
]

download_results = []

for i, video in enumerate(SAMPLE_VIDEOS, 1):
    output_file = os.path.join(VOLUME_PATH, f"{video['id']}.mp4")
    print(f"  [{i}/{len(SAMPLE_VIDEOS)}] {video['title']} ... ", end="")

    if os.path.exists(output_file) and os.path.getsize(output_file) > 10000:
        size_mb = os.path.getsize(output_file) / (1024 * 1024)
        download_results.append({**video, "file_path": output_file, "file_size_bytes": os.path.getsize(output_file)})
        print(f"既存 ({size_mb:.2f} MB)")
        continue

    try:
        result = subprocess.run(
            ["curl", "-sL", "-o", output_file, "--max-time", "90",
             "-H", "User-Agent: Mozilla/5.0 (compatible)", video["url"]],
            timeout=100, capture_output=True
        )
        if os.path.exists(output_file) and os.path.getsize(output_file) > 10000:
            size_mb = os.path.getsize(output_file) / (1024 * 1024)
            download_results.append({**video, "file_path": output_file, "file_size_bytes": os.path.getsize(output_file)})
            print(f"成功 ({size_mb:.2f} MB)")
        else:
            if os.path.exists(output_file):
                os.remove(output_file)
            print("失敗 (ファイルサイズ不足)")
    except subprocess.TimeoutExpired:
        print("タイムアウト")
        if os.path.exists(output_file) and os.path.getsize(output_file) > 10000:
            size_mb = os.path.getsize(output_file) / (1024 * 1024)
            download_results.append({**video, "file_path": output_file, "file_size_bytes": os.path.getsize(output_file)})
            print(f"  -> 部分的に保存済み ({size_mb:.2f} MB)")
    except Exception as e:
        print(f"失敗: {str(e)[:60]}")

print()
print("=" * 60)
print(f"ダウンロード完了: {len(download_results)} / {len(SAMPLE_VIDEOS)} 件成功")
print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Step 3: ボリューム内の全動画ファイルを確認
print("=" * 60)
print("動画ファイル一覧（ボリューム内の全ファイル）")
print("=" * 60)

video_records = []
if os.path.exists(VOLUME_PATH):
    files = sorted([f for f in os.listdir(VOLUME_PATH) if f.endswith(('.mp4', '.webm', '.mkv', '.avi'))])
    total_size = 0
    for f in files:
        filepath = os.path.join(VOLUME_PATH, f)
        size_bytes = os.path.getsize(filepath)
        if size_bytes < 10000:
            continue
        size_mb = size_bytes / (1024 * 1024)
        total_size += size_mb
        print(f"  {f:<50} {size_mb:>8.2f} MB")

        video_id = os.path.splitext(f)[0]
        known = next((v for v in SAMPLE_VIDEOS if v["id"] == video_id), None)
        video_records.append({
            "video_id": video_id,
            "title": known["title"] if known else video_id.replace("_", " ").title(),
            "category": known["category"] if known else "unknown",
            "source": "download",
            "file_path": filepath,
            "file_size_bytes": size_bytes,
        })

    print(f"\n  {'合計':<50} {total_size:>8.2f} MB")
    print(f"  有効ファイル数: {len(video_records)}")
else:
    print("  ボリュームが見つかりません")

# COMMAND ----------

# DBTITLE 1,Step 4: 動画メタデータをテーブルに保存
if video_records:
    df = spark.createDataFrame(video_records)
    table_name = f"{CATALOG}.{SCHEMA}.video_metadata"
    df.write.mode("overwrite").saveAsTable(table_name)
    print(f"メタデータを {table_name} に保存しました ({len(video_records)} 件)")
    display(spark.table(table_name))
else:
    print("保存する動画メタデータがありません")
