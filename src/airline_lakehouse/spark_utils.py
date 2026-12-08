import re
from importlib import resources

_PH = re.compile(r'\$\{([a-z_]+)\}')

def render_sql(sql, params):
    missing = set(_PH.findall(sql)) - set(params)
    if missing:
        raise KeyError(f'unbound placeholders: {sorted(missing)}')
    return _PH.sub(lambda m: params[m.group(1)], sql)

def split_statements(sql):
    text = '\n'.join(l for l in sql.splitlines() if not l.strip().startswith('--'))
    return [s.strip() for s in re.split(r';[ \t]*(?:\n|$)', text) if s.strip()]


def list_sql_files(folder: str) -> list[str]:
    root = resources.files('airline_lakehouse') / 'sql' / folder
    return sorted(p.name for p in root.iterdir() if p.name.endswith('.sql'))


def read_sql(folder: str, fname: str) -> str:
    return (resources.files('airline_lakehouse') / 'sql' / folder / fname).read_text()