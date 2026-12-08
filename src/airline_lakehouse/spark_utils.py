import re

_PH = re.compile(r'\$\{([a-z_]+)\}')

def render_sql(sql, params):
    missing = set(_PH.findall(sql)) - set(params)
    if missing:
        raise KeyError(f'unbound placeholders: {sorted(missing)}')
    return _PH.sub(lambda m: params[m.group(1)], sql)

def split_statements(sql):
    text = '\n'.join(l for l in sql.splitlines() if not l.strip().startswith('--'))
    return [s.strip() for s in re.split(r';[ \t]*(?:\n|$)', text) if s.strip()]