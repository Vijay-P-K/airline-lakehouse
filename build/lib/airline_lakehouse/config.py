import os
from dataclasses import dataclass
from importlib import resources

import yaml


@dataclass(frozen=True)
class Settings:
    env: str
    catalog: str | None
    landing: str
    checkpoints: str
    kafka_bootstrap: str = 'localhost:9092'

    def table(self, layer: str, name: str) -> str:
        return f'{self.catalog}.{layer}.{name}' if self.catalog else f'{layer}.{name}'   # UC vs local

    def checkpoint(self, rel: str) -> str:
        return f'{self.checkpoints.rstrip("/")}/{rel}'

    def sql_params(self) -> dict:
        prefix = f'{self.catalog}.' if self.catalog else ''
        params = {layer: f'{prefix}{layer}' for layer in ('bronze', 'silver', 'gold', 'ops')}
        params['tblprops'] = ''
        return params


def load_settings(env: str | None = None) -> Settings:
    env = env or os.environ.get('AIRLINE_ENV', 'local')
    raw = yaml.safe_load((resources.files('airline_lakehouse') / 'conf' / f'{env}.yml').read_text())
    return Settings(raw['env'], raw.get('catalog'), raw['storage']['landing'], raw['storage']['checkpoints'],
                    kafka_bootstrap=raw.get('kafka', {}).get('bootstrap_servers', 'localhost:9092'))
    return Settings(raw['env'], raw.get('catalog'), raw['storage']['landing'], raw['storage']['checkpoints'])
