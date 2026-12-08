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

    def table(self, layer: str, name: str) -> str:
        return f'{self.catalog}.{layer}.{name}' if self.catalog else f'{layer}.{name}'   # UC vs local


def load_settings(env: str | None = None) -> Settings:
    env = env or os.environ.get('AIRLINE_ENV', 'local')
    raw = yaml.safe_load((resources.files('airline_lakehouse') / 'conf' / f'{env}.yml').read_text())
    return Settings(raw['env'], raw.get('catalog'), raw['storage']['landing'], raw['storage']['checkpoints'])