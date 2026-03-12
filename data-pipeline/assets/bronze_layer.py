import asyncio
import hashlib
import json
import time
from datetime import datetime, timezone

import aiohttp
from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset

from resources.minio_storage import MinioStorageResource
from resources.supercell_api import SupercellAPIResource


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
        raise ValueError(
            f"'items' não é uma lista, tipo recebido: {type(items).__name__}"
        )

    elapsed_ms = round((time.monotonic() - started_at) * 1000)
    context.log.info(f"Sucesso! {len(items)} cartas recuperadas em {elapsed_ms}ms.")

    bucket_name = "bronze"
    date_path = datetime.now(timezone.utc).strftime("%Y/%m/%d")
    file_key = f"cards/{date_path}/cards.json"

    minio_storage.create_bucket(bucket_name)
    context.log.info(f"Salvando JSON em: {bucket_name}/{file_key}")
    minio_storage.put_json(bucket=bucket_name, key=file_key, data=cards_data)

    json_bytes = json.dumps(cards_data, ensure_ascii=True).encode("utf-8")
    payload_md5 = hashlib.md5(json_bytes).hexdigest()

    return MaterializeResult(
        metadata={
            "total_cards": MetadataValue.int(len(items)),
            "file_size_kb": MetadataValue.float(round(len(json_bytes) / 1024, 2)),
            "storage_path": MetadataValue.text(f"s3://{bucket_name}/{file_key}"),
            "ingestion_duration_ms": MetadataValue.int(elapsed_ms),
            "payload_md5": MetadataValue.text(payload_md5),
        }
    )