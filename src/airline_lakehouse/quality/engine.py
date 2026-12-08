from dataclasses import dataclass, field
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    type: str
    severity: str = 'error'          # error => quarantine, warn => count only
    column: str | None = None
    params: dict = field(default_factory=dict)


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