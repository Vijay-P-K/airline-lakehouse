"""Post-load DQ gate: SQL checks in sql/tests -> ${ops}.dq_results; error violations fail the run."""
import argparse
import re
import uuid

from pyspark.sql import SparkSession

from ..config import load_settings
from ..quality.ops import DataQualityError, write_dq_results
from ..spark_utils import list_sql_files, read_sql, render_sql

_META = re.compile(r'^--\s*(severity|description):\s*(.+)$', re.MULTILINE)


def run_checks(spark, settings, run_id):
    """Run every sql/tests/*.sql; each file selects its own violating rows."""
    params = settings.sql_params()
    results = []
    for fname in list_sql_files('tests'):
        text = read_sql('tests', fname)
        meta = dict(_META.findall(text))
        check = fname.removesuffix('.sql')
        severity = meta.get('severity', 'error')
        violations = spark.sql(render_sql(text, params)).count()
        results.append({'check': check, 'severity': severity, 'violations': violations,
                        'description': meta.get('description', '')})
        m = {'total': violations, 'quarantined': violations, 'rules': {check: (severity, violations)}}
        write_dq_results(spark, settings, 'dq_checks', check, run_id, m)
    return results


def run(spark, settings, run_id=None):
    results = run_checks(spark, settings, run_id or uuid.uuid4().hex)
    for r in results:
        print(f"{r['severity']:>5} {r['check']}: {r['violations']} violations")
    blocking = [r for r in results if r['severity'] == 'error' and r['violations']]
    if blocking:
        raise DataQualityError('blocking DQ checks failed: ' + ', '.join(r['check'] for r in blocking))
    print(f'dq_checks: all {len(results)} checks passed')


def main(argv=None):
    p = argparse.ArgumentParser(prog='dq_checks')
    p.add_argument('--env')
    p.add_argument('--run-id', default=None)
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env), a.run_id)
