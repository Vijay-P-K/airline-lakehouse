"""Shared pytest fixtures: local Delta Spark session + per-run Settings.

Works in CI (pip-installed delta-spark), on a laptop, and inside a Databricks session
(where Delta and a live SparkSession are already available).
"""
import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from airline_lakehouse.config import Settings
from airline_lakehouse.pipelines.migrate import apply_migrations


@pytest.fixture(scope='session')
def spark():
    if os.environ.get('DATABRICKS_RUNTIME'):               # Databricks: Delta is native, session exists
        yield SparkSession.builder.getOrCreate()
    else:                                                 # CI / laptop: local Spark + pip-installed Delta
        from delta.pip_utils import configure_spark_with_delta_pip
        builder = (SparkSession.builder.appName('airline-lakehouse-tests')
                   .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                   .config('spark.sql.catalog.spark_catalog',
                           'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
        yield configure_spark_with_delta_pip(builder).getOrCreate()


@pytest.fixture(scope='session')
def settings(tmp_path_factory):
    """Two-part (local) table names + a throwaway landing/checkpoint root per test session.

    AIRLINE_TEST_ROOT overrides the root (e.g. a /Workspace path when running inside Databricks,
    where executors cannot read the driver's /tmp).
    """
    root = Path(os.environ.get('AIRLINE_TEST_ROOT') or tmp_path_factory.mktemp('airline'))
    landing, checkpoints = root / 'landing', root / 'checkpoints'
    landing.mkdir(parents=True, exist_ok=True)
    checkpoints.mkdir(parents=True, exist_ok=True)
    return Settings('test', None, str(landing), str(checkpoints))


@pytest.fixture(scope='session')
def migrated(spark, settings):
    """Create the four local schemas, then run the shipped DDL migrations (V001..V004)."""
    for layer in ('bronze', 'silver', 'gold', 'ops'):
        spark.sql(f'CREATE DATABASE IF NOT EXISTS {layer}')
    apply_migrations(spark, settings)
    return settings
