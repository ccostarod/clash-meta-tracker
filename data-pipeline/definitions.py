from dagster import Definitions, EnvVar

from assets import all_assets
from resources import DuckDBResource, MinioStorageResource, SupercellAPIResource

defs = Definitions(
    assets=all_assets,
    resources={
        "supercell_api": SupercellAPIResource(
            api_key=EnvVar("CLASH_ROYALE_API_KEY"),
            base_url=EnvVar("CLASH_ROYALE_BASE_URL"),
        ),
        "minio_storage": MinioStorageResource(
            endpoint_url=EnvVar("MINIO_ENDPOINT"),
            access_key=EnvVar("MINIO_ACCESS_KEY"),
            secret_key=EnvVar("MINIO_SECRET_KEY"),
        ),
        "duckdb": DuckDBResource(
            database_path=EnvVar("DUCKDB_PATH"),
        ),
    }
)