import asyncio
import hashlib
import json
import time
from datetime import datetime, timezone

import aiohttp
from dagster import (
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue,
    asset,
)

from resources.minio_storage import MinioStorageResource
from resources.supercell_api import SupercellAPIResource

BRONZE_BUCKET = "bronze"


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Lista completa de cartas do Clash Royale (tabela dimensão).",
)
def raw_cards(
    context: AssetExecutionContext,
    supercell_api: SupercellAPIResource,
    minio_storage: MinioStorageResource,
) -> MaterializeResult:
    context.log.info("Iniciando a busca pelas cartas na API...")

    async def fetch_data():
        async with aiohttp.ClientSession() as session:
            return await supercell_api.fetch_endpoint(session, "/cards")

    started_at = time.monotonic()
    try:
        cards_data = asyncio.run(fetch_data())
    except Exception as e:
        context.log.error(f"Falha ao buscar dados da API: {e}")
        raise

    items = cards_data.get("items", [])
    if not isinstance(items, list):
        raise ValueError(f"'items' não é uma lista: {type(items).__name__}")
    if not items:
        raise ValueError("Nenhuma carta retornada pela API.")

    elapsed_ms = round((time.monotonic() - started_at) * 1000)
    context.log.info(f"Sucesso! {len(items)} cartas recuperadas em {elapsed_ms}ms.")

    ts = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H-%M-%S")
    file_key = f"cards/{ts}_cards.json"

    minio_storage.create_bucket(BRONZE_BUCKET)
    context.log.info(f"Salvando JSON em: {BRONZE_BUCKET}/{file_key}")
    minio_storage.put_json(bucket=BRONZE_BUCKET, key=file_key, data=cards_data)

    json_bytes = json.dumps(cards_data, ensure_ascii=True).encode("utf-8")
    payload_md5 = hashlib.md5(json_bytes).hexdigest()

    return MaterializeResult(
        metadata={
            "total_cards": MetadataValue.int(len(items)),
            "file_size_kb": MetadataValue.float(round(len(json_bytes) / 1024, 2)),
            "storage_path": MetadataValue.text(f"s3://{BRONZE_BUCKET}/{file_key}"),
            "ingestion_duration_ms": MetadataValue.int(elapsed_ms),
            "payload_md5": MetadataValue.text(payload_md5),
        }
    )


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Lista de seasons do Clash Royale. Retorna o ID da season atual.",
)
def raw_seasons(
    context: AssetExecutionContext,
    supercell_api: SupercellAPIResource,
    minio_storage: MinioStorageResource,
) -> str:
    context.log.info("Iniciando a busca pelas seasons na API...")

    async def fetch_data():
        async with aiohttp.ClientSession() as session:
            return await supercell_api.fetch_endpoint(
                session, "/locations/global/seasons"
            )

    started_at = time.monotonic()
    try:
        seasons_data = asyncio.run(fetch_data())
    except Exception as e:
        context.log.error(f"Falha ao buscar dados da API: {e}")
        raise

    items = seasons_data.get("items", [])
    if not isinstance(items, list):
        raise ValueError(f"'items' não é uma lista: {type(items).__name__}")
    if not items:
        raise ValueError("Nenhuma season retornada pela API.")

    current_season_id = items[-1]["id"]

    elapsed_ms = round((time.monotonic() - started_at) * 1000)
    context.log.info(f"Season atual: {current_season_id} | total: {len(items)}.")

    ts = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H-%M-%S")
    file_key = f"seasons/{ts}_seasons.json"

    minio_storage.create_bucket(BRONZE_BUCKET)
    context.log.info(f"Salvando JSON em: {BRONZE_BUCKET}/{file_key}")
    minio_storage.put_json(bucket=BRONZE_BUCKET, key=file_key, data=seasons_data)

    json_bytes = json.dumps(seasons_data, ensure_ascii=True).encode("utf-8")

    context.add_output_metadata({
        "total_seasons": MetadataValue.int(len(items)),
        "current_season": MetadataValue.text(current_season_id),
        "storage_path": MetadataValue.text(f"s3://{BRONZE_BUCKET}/{file_key}"),
        "ingestion_duration_ms": MetadataValue.int(elapsed_ms),
        "file_size_kb": MetadataValue.float(round(len(json_bytes) / 1024, 2)),
    })

    return current_season_id


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Top 10 ranking de jogadores da season atual (Path of Legend).",
)
def raw_player_ranking(
    context: AssetExecutionContext,
    raw_seasons: str,
    supercell_api: SupercellAPIResource,
    minio_storage: MinioStorageResource,
) -> list[str]:
    context.log.info(f"Buscando ranking da season {raw_seasons}...")

    async def fetch_data():
        async with aiohttp.ClientSession() as session:
            return await supercell_api.fetch_endpoint(
                session,
                f"/locations/global/pathoflegend/{raw_seasons}/rankings/players?limit=10",
            )

    started_at = time.monotonic()
    try:
        ranking_data = asyncio.run(fetch_data())
    except Exception as e:
        context.log.error(f"Falha ao buscar ranking da API: {e}")
        raise

    items = ranking_data.get("items", [])
    if not isinstance(items, list):
        raise ValueError(f"'items' não é uma lista: {type(items).__name__}")
    if not items:
        raise ValueError("Nenhum jogador retornado pela API.")
    
    tags = [p["tag"] for p in items]

    elapsed_ms = round((time.monotonic() - started_at) * 1000)
    context.log.info(f"{len(items)} jogadores recuperados em {elapsed_ms}ms.")

    ts = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H-%M-%S")
    file_key = f"player_ranking/{raw_seasons}/{ts}_ranking.json"

    minio_storage.create_bucket(BRONZE_BUCKET)
    context.log.info(f"Salvando JSON em: {BRONZE_BUCKET}/{file_key}")
    minio_storage.put_json(bucket=BRONZE_BUCKET, key=file_key, data=ranking_data)

    json_bytes = json.dumps(ranking_data, ensure_ascii=True).encode("utf-8")
    payload_md5 = hashlib.md5(json_bytes).hexdigest()

    context.add_output_metadata({
        "season_id": MetadataValue.text(raw_seasons),
        "total_players": MetadataValue.int(len(items)),
        "file_size_kb": MetadataValue.float(round(len(json_bytes) / 1024, 2)),
        "storage_path": MetadataValue.text(f"s3://{BRONZE_BUCKET}/{file_key}"),
        "ingestion_duration_ms": MetadataValue.int(elapsed_ms),
        "payload_md5": MetadataValue.text(payload_md5),
    })

    return tags


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Battlelogs dos top jogadores ranqueados na season atual.",
)
def raw_player_battlelog(
    context: AssetExecutionContext,
    raw_seasons: str,
    raw_player_ranking: list[str],
    supercell_api: SupercellAPIResource,
    minio_storage: MinioStorageResource,
) -> MaterializeResult:
    context.log.info(f"Buscando battlelogs de {len(raw_player_ranking)} jogadores...")

    async def fetch_data():
        return await supercell_api.fetch_all_battlelogs(raw_player_ranking)

    started_at = time.monotonic()
    try:
        results = asyncio.run(fetch_data())
    except Exception as e:
        context.log.error(f"Falha ao buscar battlelogs: {e}")
        raise

    elapsed_ms = round((time.monotonic() - started_at) * 1000)

    failed = [r for r in results if "error" in r]
    succeeded = [r for r in results if "data" in r]

    for f in failed:
        context.log.warning(f"Falha ao buscar battlelog de {f['tag']}: {f['error']}")

    if not succeeded:
        raise ValueError("Nenhum battlelog obtido com sucesso.")

    ts = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H-%M-%S")
    minio_storage.create_bucket(BRONZE_BUCKET)

    total_bytes = 0
    for result in succeeded:
        clean_tag = result["tag"].replace("#", "")
        file_key = f"battlelogs/{raw_seasons}/{ts}/{clean_tag}.json"
        context.log.info(f"Salvando JSON em: {BRONZE_BUCKET}/{file_key}")
        minio_storage.put_json(bucket=BRONZE_BUCKET, key=file_key, data=result["data"])
        total_bytes += len(json.dumps(result["data"], ensure_ascii=True).encode("utf-8"))

    return MaterializeResult(
        metadata={
            "season_id": MetadataValue.text(raw_seasons),
            "total_players": MetadataValue.int(len(succeeded)),
            "failed_players": MetadataValue.int(len(failed)),
            "storage_path": MetadataValue.text(f"s3://{BRONZE_BUCKET}/battlelogs/{raw_seasons}/{ts}/"),
            "ingestion_duration_ms": MetadataValue.int(elapsed_ms),
            "total_size_kb": MetadataValue.float(round(total_bytes / 1024, 2)),
        }
    )
