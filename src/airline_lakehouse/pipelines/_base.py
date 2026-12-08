def read_files(spark, settings, domain):
    path = f'{settings.landing.rstrip("/")}/{domain}_events/'
    r = spark.readStream.format('cloudFiles').option('cloudFiles.format', 'text') if on_databricks() \
        else spark.readStream.format('text')
    return r.load(path)

def files_to_bronze(df, topic, run_id):
    return df.select(F.lit(topic).alias('topic'), F.lit(0).alias('partition'),
                     F.monotonically_increasing_id().alias('offset'), F.current_timestamp().alias('kafka_ts'),
                     F.lit(None).cast('string').alias('key'), F.col('value'),
                     F.col('_metadata.file_path').alias('_source_file'),
                     F.current_timestamp().alias('_ingest_ts'), F.current_date().alias('_ingest_date'),
                     F.lit(run_id).alias('_run_id'))