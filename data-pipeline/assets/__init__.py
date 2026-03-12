from dagster import load_assets_from_modules

from assets import bronze_layer

all_assets = load_assets_from_modules([bronze_layer])
