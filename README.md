# AudioPulse Capstone Project Report

## Overview
This project implements a data analysis pipeline for collecting, processing, and analyzing YouTube audio content and metadata. The pipeline is designed to support research and insights into online audio trends, similar to a mini Spotify for research.

---

## Part 1 — Audio Download Pipeline & Logging

### Pipeline Summary
- **URL Collection:** 10–15 YouTube URLs with music, podcasts, or speech are saved in `video_urls.txt`, one per line.
- **URL Loading:** URLs are loaded into a Python list using a simple file read.
- **Serial Download:** Each URL is processed one at a time, downloading audio and extracting metadata using `yt-dlp` (see `downloader.py`). (56.54750695799885 seconds in total)
- **Parallel Download:** Up to 5 downloads run in parallel using `ThreadPoolExecutor` for faster processing.(31.884639374999097 seconds in total less than 2 times faster than serial download in this test case)
- **Logging:** Each download (success or failure) is logged in `logs/download_log.txt` in JSON lines format. Logging is thread-safe using a semaphore.
- **Error Handling:** Each download is wrapped in try/except, with one retry on failure. Errors are logged.
- **Output:** Audio files and metadata JSON files are saved in `audio_output/`.

### Key Code Snippet (Parallel Download & Logging)
```python
def download_parallel(urls: list) -> float:
    """Download URLs in parallel using thread pool."""
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_url = {executor.submit(download_single_url, url): url for url in urls}
        for future in concurrent.futures.as_completed(future_to_url):
            if future.result():
                successful_downloads += 1
```

### Performance Comparison
- **Parallel mode** is significantly faster than serial, especially for network-bound tasks.
- **Trade-offs:** Parallel mode increases system load and complexity (thread safety, logging), but greatly reduces total download time.
- **Time Complexity:** Both are O(n), but parallel mode reduces wall-clock time by up to 5x.
- **Space Complexity:** Slightly higher in parallel mode due to concurrent downloads.

---

## Part 2 — Metadata Aggregation

### Process
- **Read JSON Files:** All metadata JSON files in `audio_output/` are read.
- **DataFrame Construction:** Only required fields are extracted: `id`, `title`, `uploader`, `artist`, `tags`, `duration_seconds`, `upload_date`, `view_count`, `like_count`, `year_uploaded`, `tag_count`.
- **Derived Fields:** `year_uploaded` (from `upload_date`), `tag_count` (number of tags).
- **CSV Export:** The combined DataFrame is saved as `combined_metadata.csv`.

### Key Code Snippet (Metadata Extraction)
```python
def extract_metadata_from_file(file_path: str) -> dict:
    """Extract metadata from a single JSON file."""
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    # Ensure it's always a list of dicts
    items = data if isinstance(data, list) else [data]
    item = items[0]  # Extract the first item
    
    # Extract required fields with defaults
    record = {
        "id": item.get("id"),
        "title": item.get("title"),
        "uploader": item.get("uploader"),
        "artist": item.get("artist"),
        "tags": item.get("tags", []),
        "duration_seconds": item.get("duration_seconds"),
        "upload_date": item.get("upload_date"),
        "view_count": item.get("view_count"),
        "like_count": item.get("like_count"),
        "year_uploaded": int(item["upload_date"][:4]) if item.get("upload_date") else None,
        "tag_count": len(item.get("tags", [])),
    }
    return record
```

---

## Part 3 — Data Analysis

### Descriptive Statistics (Pandas & Spark)
- **Average duration:**
  - Pandas: `df["duration_seconds"].mean()`
  - Spark: `sdf.select(avg("duration_seconds")).show()`
- **Most frequent uploader:**
  - Pandas: `df["uploader"].value_counts().idxmax()`
  - Spark: `sdf.groupBy("uploader").count().orderBy(desc("count")).show(1)`
- **Top 5 videos by views:**
  - Pandas: `df[["title", "view_count"]].sort_values(by="view_count", ascending=False).head(5)`
  - Spark: `sdf.select("title", "view_count").orderBy(desc("view_count")).show(5)`
- **Average likes per year:**
  - Pandas: `df.groupby("year_uploaded")["like_count"].mean()`
  - Spark: `sdf.groupBy("year_uploaded").agg(avg("like_count")).orderBy("year_uploaded").show()`
- **Videos missing artist info:**
  - Pandas: `df["artist"].isnull().sum()`
  - Spark: `sdf.filter(col("artist").isNull()).count()`

### Tag & Content Insights
- **Tag count visualization:**
  - Pandas: `plt.bar(range(len(df)), df["tag_count"])` with truncated titles for readability
- **Total views per uploader:**
  - Pandas: `df.groupby("uploader")["view_count"].sum().sort_values(ascending=False)`
  - Spark: `sdf.groupBy("uploader").agg({"view_count": "sum"}).orderBy(desc("sum(view_count)"))`
- **Longest video:**
  - Pandas: `df.loc[df["duration_seconds"].idxmax()]`
  - Spark: `sdf.orderBy(desc("duration_seconds")).select("title", "duration_seconds").show(1)`
- **Videos per year:**
  - Pandas: `df["year_uploaded"].value_counts().sort_index()`
  - Spark: `sdf.groupBy("year_uploaded").count().orderBy("year_uploaded").show()`
- **Correlation (views/likes):**
  - Pandas: `df[["view_count", "like_count"]].corr()`
  - Spark: `sdf.stat.corr("view_count", "like_count")`

### Derived Metrics
- **Likes per second:**
  - Pandas: `df["likes_per_second"] = df["like_count"] / df["duration_seconds"]`
  - Spark: `sdf.withColumn("likes_per_second", col("like_count") / col("duration_seconds"))`
- **Uploader with longest total duration:**
  - Pandas: `df.groupby("uploader")["duration_seconds"].sum().sort_values(ascending=False).idxmax()`
  - Spark: `sdf.groupBy("uploader").agg({"duration_seconds": "sum"}).orderBy(desc("sum(duration_seconds)"))`
- **Views to likes ratio:**
  - Pandas: `df["views_to_likes"] = df["view_count"] / df["like_count"]`
  - Spark: `sdf.withColumn("views_to_likes", col("view_count") / col("like_count"))`

---

## Reflection
- **Challenges:**
  - Ensuring thread-safe logging in parallel downloads.
  - Handling missing or inconsistent metadata fields.
  - Making sure Spark and Pandas code produce consistent results.
  - Managing Python environments and dependencies for both Pandas and Spark.
  - Handling duplicate URLs in playlists (14 unique videos).
- **Insights:**
  - Parallel processing greatly speeds up downloads for network-bound tasks.
  - Data cleaning and consistent schema are crucial for reliable analysis.
  - Spark is powerful for big data, but for small datasets, Pandas is simpler and faster.
  - Interactive visualizations provide better user experience than static plots.

---

## Outputs & Files
- `video_urls.txt`: List of YouTube URLs (14 URLs).
- `audio_output/`: Contains all metadata JSON files (no audio files included in submission).
- `logs/download_log.txt`: Log of all download attempts with thread-safe JSON logging.
- `combined_metadata.csv`: Final dataset for analysis with 14 video records.
- `downloader.py`, `bda_boilerplate.py`, `data_exctractor.py`, `data_analysis.py`, `main.py`: All scripts used.

---

## How to Run
1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
2. **Run the complete pipeline (download → extract → analyze):**
   ```bash
   python main.py
   ```
   
   **Or run each step individually:**
   
   **Download audio and metadata:**
   ```bash
   python downloader.py
   ```
   
   **Extract and combine metadata:**
   ```bash
   python data_exctractor.py
   ```
   
   **Run analysis:**
   ```bash
   python data_analysis.py
   ```

---
