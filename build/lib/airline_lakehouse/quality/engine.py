from dataclasses import dataclass, field
from importlib import resources

import yaml
from pyspark.sql import functions as F

RULE_TYPES = {'expression', 'not_null', 'accepted_values', 'regex', 'range'}
SEVERITIES = {'error', 'warn'}
_PARAM_KEYS = ('values', 'pattern', 'expr', 'min', 'max')


@dataclass(frozen=True)
class Rule:
    name: str
    type: str
    severity: str = 'error'          # error => quarantine, warn => count only
    column: str | None = None
    params: dict = field(default_factory=dict)

    def __post_init__(self):
        if self.type not in RULE_TYPES:
            raise ValueError(f'unknown rule type: {self.type}')
        if self.severity not in SEVERITIES:
            raise ValueError(f'unknown severity: {self.severity}')


def load_rules(dataset: str) -> list[Rule]:
    """Read quality/rules/{dataset}.yml; param keys may sit at the rule level for readability."""
    text = (resources.files('airline_lakehouse') / 'quality' / 'rules' / f'{dataset}.yml').read_text()
    rules = []
    for raw in yaml.safe_load(text)['rules']:
        raw = dict(raw)
        params = dict(raw.pop('params', {}) or {})
        for k in _PARAM_KEYS:
            if k in raw:
                params[k] = raw.pop(k)
        raw['params'] = params
        rules.append(Rule(**raw))
    return rules


def passes(rule):                      # True when the row satisfies the rule
    p = rule.params
    if rule.type == 'expression':
        return F.coalesce(F.expr(p['expr']), F.lit(False))
    c = F.col(rule.column)
    if rule.type == 'not_null':
        return c.isNotNull() & (F.trim(c.cast('string')) != '')
    if rule.type == 'accepted_values':
        return F.coalesce(c.isin(*p['values']), F.lit(True))
    if rule.type == 'regex':
        return F.coalesce(c.cast('string').rlike(p['pattern']), F.lit(True))
    cond = F.lit(True)                 # range
    if 'min' in p:
        cond = cond & (c >= F.lit(p['min']))
    if 'max' in p:
        cond = cond & (c <= F.lit(p['max']))
    return F.coalesce(cond, F.lit(True))


def _failed(rules):
    if not rules:
        return F.array().cast('array<string>')
    return F.filter(F.array(*[F.when(~passes(r), F.lit(r.name)) for r in rules]), lambda x: x.isNotNull())


def apply_rules(df, rules):
    return (df.withColumn('_dq_errors', _failed([r for r in rules if r.severity == 'error']))
              .withColumn('_dq_warnings', _failed([r for r in rules if r.severity == 'warn'])))


def split_valid_invalid(checked):
    return checked.where(F.size('_dq_errors') == 0), checked.where(F.size('_dq_errors') > 0)


def metrics(checked, rules) -> dict:
    """total / quarantined / per-rule failure counts, from a single pass over the checked rows."""
    aggs = [F.count(F.lit(1)).alias('total'),
            F.sum(F.when(F.size('_dq_errors') > 0, 1).otherwise(0)).alias('quarantined')]
    for r in rules:
        col = '_dq_errors' if r.severity == 'error' else '_dq_warnings'
        aggs.append(F.sum(F.when(F.array_contains(col, r.name), 1).otherwise(0)).alias(f'__{r.name}'))
    row = checked.agg(*aggs).first()
    return {'total': row['total'] or 0, 'quarantined': row['quarantined'] or 0,
            'rules': {r.name: (r.severity, row[f'__{r.name}'] or 0) for r in rules}}