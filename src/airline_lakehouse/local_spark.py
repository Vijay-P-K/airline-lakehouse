"""Local (laptop) Spark session: Delta Lake jars via delta-spark, plus optional connector jars.

On Databricks the runtime already ships Delta and the Kafka connector — just getOrCreate().
"""
from pyspark.sql import SparkSession


def get_spark(app_name='airline_lakehouse', extra_packages=()):
    """extra_packages adds connector jars, e.g. the Kafka connector
    org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.2 for --source kafka."""
    from delta.pip_utils import configure_spark_with_delta_pip
    builder = (SparkSession.builder.appName(app_name)
                .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    return configure_spark_with_delta_pip(builder, extra_packages=list(extra_packages)).getOrCreate()