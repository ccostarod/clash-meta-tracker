# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Clash Meta Tracker is a Clash Royale meta-analysis platform using a Lakehouse architecture. Data flows from the Supercell API through a Bronze → Silver → Gold pipeline, then is served via a NestJS API to a Next.js frontend.

```
Supercell API → data-pipeline (Dagster) → MinIO (Bronze/Silver) + PostgreSQL (Gold) → web-api (NestJS) → web-app (Next.js)
```

## Infrastructure

Start all services before running the pipeline:

```bash
cd infra
docker compose up -d
```

| Service    | URL                        | Credentials          |
|------------|----------------------------|----------------------|
| MinIO UI   | http://localhost:9001       | admin / password123  |
| MinIO API  | http://localhost:9000       | admin / password123  |
| PostgreSQL | localhost:5432              | admin / password123, db: clash_meta_gold |

## Data Pipeline (`data-pipeline/`)

Uses **Python + Dagster + uv**. Requires Python 3.12+.

```bash
cd data-pipeline
cp .env.example .env   # Fill in CLASH_ROYALE_API_KEY
uv sync                # Install dependencies
uv run dagster dev     # Launch Dagster UI at http://localhost:3000
```

### Dev Commands

```bash
uv run pytest          # Run tests
uv run ruff check .    # Lint (rules: E, F, I)
uv run ruff format .   # Format
```

### Architecture

- **`definitions.py`** — Dagster entrypoint; wires resources to assets
- **`resources/supercell_api.py`** — `SupercellAPIResource`: async HTTP client (aiohttp) with exponential backoff and semaphore-limited concurrency for batch battlelog fetching
- **`resources/minio_storage.py`** — `MinioStorageResource`: boto3-based S3 client abstracted for the MinIO lakehouse (create bucket, put JSON)
- **`resources/database.py`** — `DuckDBResource`: thin wrapper around duckdb for DDL/DML execution and SELECT queries
- **`assets/bronze_layer.py`** — Bronze-layer assets with this dependency chain: `raw_seasons` → `raw_player_ranking` → `raw_player_battlelog`; `raw_seasons` returns the current season ID as a string passed downstream
- **`assets/__init__.py`** — Collects all asset modules via `load_assets_from_modules`

### Lakehouse Layers

| Layer  | Storage    | Content                    |
|--------|------------|----------------------------|
| Bronze | MinIO      | Raw JSON from Supercell API |
| Silver | MinIO      | Cleaned/normalized data     |
| Gold   | PostgreSQL | Aggregated, query-ready data|

### Adding a New Asset

1. Add a function decorated with `@asset(group_name="bronze"|"silver"|"gold")` in the appropriate layer file under `assets/`
2. Import resource types from `resources/` as function parameters — Dagster injects them automatically
3. If creating a new layer file, add it to `assets/__init__.py` via `load_assets_from_modules`

### Environment Variables (`data-pipeline/.env`)

| Variable               | Description                        |
|------------------------|------------------------------------|
| `CLASH_ROYALE_API_KEY` | Supercell API token                |
| `CLASH_ROYALE_BASE_URL`| `https://api.clashroyale.com/v1`   |
| `MINIO_ENDPOINT`       | `http://localhost:9000`            |
| `MINIO_ACCESS_KEY`     | MinIO access key                   |
| `MINIO_SECRET_KEY`     | MinIO secret key                   |
| `DUCKDB_PATH`          | DuckDB file path (`:memory:` for in-memory) |
