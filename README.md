<p align="center">
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Polars-CD792C?style=for-the-badge&logo=polars&logoColor=white" alt="Polars">
  <img src="https://img.shields.io/badge/YouTube_API-v3-FF0000?style=for-the-badge&logo=youtube&logoColor=white" alt="YouTube API">
  <img src="https://img.shields.io/badge/Jupyter-Notebooks-F37626?style=for-the-badge&logo=jupyter&logoColor=white" alt="Jupyter">
</p>

<h1 align="center">YouTube Transcript ETL Pipeline</h1>

<p align="center">
  <em>An end-to-end data pipeline that extracts video metadata and transcripts from a YouTube channel, transforms the raw data into a clean, analysis-ready dataset, and loads it into efficient Parquet and CSV formats.</em>
</p>

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Pipeline Stages](#pipeline-stages)
  - [Stage 1 -- Extract Video IDs](#stage-1--extract-video-ids)
  - [Stage 2 -- Fetch Transcripts](#stage-2--fetch-transcripts)
  - [Stage 3 -- Validate and Clean Data](#stage-3--validate-and-clean-data)
- [Data Schema](#data-schema)
- [Project Structure](#project-structure)
- [Tech Stack](#tech-stack)
- [Setup and Installation](#setup-and-installation)
- [Usage](#usage)
- [Output](#output)
- [License](#license)

---

## Overview

This project implements a **3-stage ETL (Extract, Transform, Load) pipeline** that programmatically:

1. **Extracts** video IDs, titles, and publication dates from a YouTube channel using the YouTube Data API v3.
2. **Transforms** the raw data by fetching full video transcripts, cleaning transcript text, and enriching the dataset.
3. **Loads** the validated, clean dataset into both **Apache Parquet** (columnar, compressed) and **CSV** (human-readable) formats.

The pipeline is built entirely in **Jupyter Notebooks** for transparency and reproducibility, using **Polars** as the high-performance DataFrame library.

---

## Architecture

```
                          YouTube Transcript ETL Pipeline
  ===========================================================================

  +---------------------+     +------------------------+     +-------------------+
  |                     |     |                        |     |                   |
  |   STAGE 1: EXTRACT  |---->|   STAGE 2: TRANSFORM   |---->|  STAGE 3: LOAD   |
  |   (Video Metadata)  |     |   (Fetch Transcripts)  |     |  (Validate/Clean) |
  |                     |     |                        |     |                   |
  +---------------------+     +------------------------+     +-------------------+
          |                            |                            |
          v                            v                            v
  +----------------+          +------------------+         +------------------+
  | YouTube Data   |          | youtube-          |         | Data Quality     |
  | API v3         |          | transcript-api   |         | Checks           |
  | (Search endpoint)         | (Transcript      |         | + HTML Entity    |
  |                |          |  fetching)        |         |   Decoding       |
  +----------------+          +------------------+         +------------------+
          |                            |                            |
          v                            v                            v
  +----------------+          +------------------+         +------------------+
  | video-ids      |          | video-transcripts|         | video-transcripts|
  | .parquet/.csv  |          | .parquet/.csv    |         | .parquet/.csv    |
  | (37 records)   |          | (37 records)     |         | (37 records,     |
  |                |          |                  |         |  cleaned)        |
  +----------------+          +------------------+         +------------------+
```

---

## Pipeline Stages

### Stage 1 -- Extract Video IDs

**Notebook:** `1_pull-vid-ids.ipynb`

This stage connects to the **YouTube Data API v3** Search endpoint to extract metadata for all videos from a target channel.

| Step | Description |
|------|-------------|
| **API Configuration** | Sets up the channel ID and API key for authenticated requests |
| **Paginated Extraction** | Iterates through all pages of search results using `nextPageToken` |
| **Data Filtering** | Filters results to include only items of kind `youtube#video` (excluding playlists, channels) |
| **Field Extraction** | Pulls `video_id`, `datetime` (publication timestamp), and `title` for each video |
| **Persistence** | Writes the resulting DataFrame to both Parquet and CSV in the `data/` directory |

**Key Details:**
- Uses `maxResults=50` per API page (maximum allowed)
- Orders results by `date` (newest first)
- Includes error handling for API failures (HTTP status codes and API error responses)
- Typical execution time: ~1.5 seconds

---

### Stage 2 -- Fetch Transcripts

**Notebook:** `2_get-transcripts.ipynb`

This stage reads the video IDs from Stage 1 and fetches the full transcript text for each video using the `youtube_transcript_api` library.

| Step | Description |
|------|-------------|
| **Load Video IDs** | Reads `video-ids.parquet` produced by Stage 1 |
| **Transcript Fetching** | Iterates over all video IDs, fetching transcripts via `YouTubeTranscriptApi.fetch()` |
| **Text Assembly** | Joins individual transcript segments (snippets) into a single continuous string |
| **Text Cleaning** | Removes bracketed annotations (e.g., `[Music]`, `[Applause]`) using regex |
| **Whitespace Normalization** | Collapses multiple spaces into single spaces and strips leading/trailing whitespace |
| **Error Handling** | Videos without available transcripts are marked as `"n/a"` |
| **Rate Limiting** | Includes a 1-second delay between requests to avoid YouTube rate-limiting |
| **Persistence** | Enriches the DataFrame with a `transcript` column and writes to Parquet and CSV |

**Key Details:**
- Uses `tqdm` progress bar for real-time tracking
- Typical execution time: ~2 minutes for 37 videos
- Gracefully handles transcript unavailability (e.g., auto-generated transcripts disabled)

---

### Stage 3 -- Validate and Clean Data

**Notebook:** `3_validate-data.ipynb`

This stage performs data quality validation and final cleaning on the enriched dataset.

| Check / Operation | Description |
|-------------------|-------------|
| **Shape Verification** | Confirms the DataFrame dimensions (rows x columns) |
| **Uniqueness Checks** | Validates that all rows and all values in each column are unique |
| **Character Count Analysis** | Computes total character counts for titles (~2,000 chars) and transcripts (~1,112,000 chars) |
| **Type Casting** | Converts the `datetime` column from string to Polars `Datetime` dtype |
| **Distribution Analysis** | Generates histograms for title and transcript character lengths |
| **HTML Entity Decoding** | Replaces encoded entities (`&#39;` -> `'`, `&amp;` -> `&`) with their proper characters |
| **Custom String Fixes** | Corrects domain-specific text artifacts (e.g., `"sha "` -> `"Shaw "`) |
| **Final Persistence** | Overwrites the Parquet and CSV files with the fully cleaned data |

---

## Data Schema

The final output dataset has the following schema:

| Column | Type | Description | Example |
|--------|------|-------------|---------|
| `video_id` | `String` | YouTube video identifier | `9CEiFTAgfvI` |
| `datetime` | `Datetime[us]` | Video publication timestamp (UTC) | `2026-03-05 08:32:04` |
| `title` | `String` | Video title (HTML-decoded) | `Fixing Your Bad Performance Review` |
| `transcript` | `String` | Full cleaned transcript text | `Hi everyone, welcome back to ano...` |

---

## Project Structure

```
Data Pipeline/
|
|-- 1_pull-vid-ids.ipynb        # Stage 1: Extract video metadata from YouTube API
|-- 2_get-transcripts.ipynb     # Stage 2: Fetch and clean video transcripts
|-- 3_validate-data.ipynb       # Stage 3: Validate data quality and clean artifacts
|
|-- my_sk.py                    # API key configuration (gitignored)
|-- requirements.txt            # Python dependencies
|-- .gitignore                  # Git ignore rules
|
|-- data/
|   |-- video-ids.csv           # Stage 1 output (CSV)
|   |-- video-ids.parquet       # Stage 1 output (Parquet)
|   |-- video-transcripts.csv   # Stage 2+3 output (CSV)
|   |-- video-transcripts.parquet  # Stage 2+3 output (Parquet)
|
|-- .venv/                      # Python virtual environment
```

---

## Tech Stack

| Technology | Purpose |
|------------|---------|
| **Python 3.13** | Core language |
| **JupyterLab 4.1.6** | Interactive notebook environment |
| **Polars 0.20.21** | High-performance DataFrame library (Rust-powered) |
| **youtube_transcript_api** | Fetching YouTube video transcripts without the official API |
| **matplotlib** | Data visualization (distribution histograms) |
| **tqdm** | Progress bars for long-running operations |
| **YouTube Data API v3** | Official Google API for video metadata extraction |

---

## Setup and Installation

### Prerequisites

- Python 3.10+
- A valid [YouTube Data API v3 key](https://console.cloud.google.com/apis/credentials)

### Steps

1. **Clone the repository:**
   ```bash
   git clone https://github.com/Satyajit2309/yt-transcript-pipeline.git
   cd yt-transcript-pipeline
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python -m venv .venv

   # Windows
   .venv\Scripts\activate

   # macOS/Linux
   source .venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Configure your API key:**

   Create a file named `my_sk.py` in the project root:
   ```python
   # Replace with your actual YouTube Data API v3 key
   my_key = "YOUR_API_KEY_HERE"
   ```

---

## Usage

Run the notebooks **sequentially** in order. Each stage depends on the output of the previous one.

```
Step 1:  Open and run  1_pull-vid-ids.ipynb
             |
             v
Step 2:  Open and run  2_get-transcripts.ipynb
             |
             v
Step 3:  Open and run  3_validate-data.ipynb
```

> **Note:** To target a different YouTube channel, update the `channel_id` variable in `1_pull-vid-ids.ipynb`.

---

## Output

After running the complete pipeline, the `data/` directory will contain:

| File | Format | Description | Size (approx.) |
|------|--------|-------------|-----------------|
| `video-ids.csv` | CSV | Video IDs, titles, timestamps | ~3 KB |
| `video-ids.parquet` | Parquet | Same data, columnar format | ~4 KB |
| `video-transcripts.csv` | CSV | Full dataset with transcripts | ~1.1 MB |
| `video-transcripts.parquet` | Parquet | Same data, columnar compressed | ~585 KB |

The Parquet format provides **~47% compression** over CSV while enabling faster reads for downstream analysis.

---

## License

This project is open source and available for personal and educational use.

---

<p align="center">
  <strong>Built with Polars, Jupyter, and the YouTube Data API</strong>
</p>
