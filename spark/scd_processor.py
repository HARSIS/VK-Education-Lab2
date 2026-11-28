"""Kafka -> Iceberg Bronze -> Iceberg Silver (SCD2), single writer, micro-batches."""
from collections import defaultdict
from datetime import timezone
from pyspark.sql import SparkSession, functions as F
from scd_logic import decode_event, build_history

BRONZE = 'lake.bronze.robot_events'
SILVER = 'lake.silver.robot_history'
BRONZE_SCHEMA = ('event_id string, source_id string, topic string, kafka_partition int, kafka_offset long, '
                 'robot_id int, op string, event_time timestamp, model string, workshop string, '
                 'responsible string, status string, raw_json string')
SILVER_SCHEMA = ('version_id string, robot_id int, model string, workshop string, responsible string, '
                 'status string, valid_from timestamp, valid_to timestamp, is_current boolean, '
                 'source_op string, kafka_offset long')


def merge(spark, table, rows, schema, key, update=False):
    if not rows:
        return
    df = spark.createDataFrame(rows, schema=schema)
    df.createOrReplaceTempView('incoming')
    fields = df.columns
    update_sql = ('WHEN MATCHED THEN UPDATE SET ' + ', '.join(f't.{f}=s.{f}' for f in fields if f != key)) if update else ''
    spark.sql(f'''MERGE INTO {table} t USING incoming s ON t.{key}=s.{key}
        {update_sql}
        WHEN NOT MATCHED THEN INSERT ({', '.join(fields)}) VALUES ({', '.join('s.'+f for f in fields)})''')
    spark.catalog.dropTempView('incoming')


def process_batch(df, batch_id):
    spark = df.sparkSession
    events = []
    for row in df.selectExpr('topic', 'partition', 'offset', 'CAST(key AS STRING) AS key',
                             'CAST(value AS STRING) AS value').collect():
        event = decode_event(row.topic, row.partition, row.offset, row.key, row.value)
        if event is not None:
            if event['kafka_partition'] != 0:
                raise ValueError('Demo requires one Kafka partition')
            events.append(event)
    if not events:
        return
    # 1. Идемпотентная запись сырых событий. Kafka offset — транспортный идентификатор.
    merge(spark, BRONZE, events, BRONZE_SCHEMA, 'event_id')
    # 2. Всегда заново материализуем затронутые ключи из Bronze, в т.ч. при replay после сбоя.
    ids = sorted({e['robot_id'] for e in events})
    spark.catalog.refreshTable(BRONZE)
    grouped = defaultdict(list)
    for row in spark.table(BRONZE).where(F.col("robot_id").isin(ids)).collect():
        event = row.asDict()
        # Spark возвращает naive datetime; TZ процесса UTC, явно возвращаем UTC.
        event['event_time'] = event['event_time'].replace(tzinfo=timezone.utc)
        grouped[event['robot_id']].append(event)
    versions = [v for group in grouped.values() for v in build_history(group)]
    # Один атомарный Iceberg MERGE: старые интервалы закрываются вместе с новыми версиями.
    merge(spark, SILVER, versions, SILVER_SCHEMA, 'version_id', update=True)
    print(f'BATCH {batch_id}: CDC={len(events)}, keys={ids}, history_versions={len(versions)}', flush=True)


def main():
    builder = SparkSession.builder.appName('Robots CDC SCD2')
    settings = {
        'spark.sql.extensions': 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
        'spark.sql.catalog.lake': 'org.apache.iceberg.spark.SparkCatalog',
        'spark.sql.catalog.lake.type': 'rest',
        'spark.sql.catalog.lake.uri': 'http://lakekeeper:8181/catalog',
        'spark.sql.catalog.lake.warehouse': 'robots',
        'spark.sql.catalog.lake.io-impl': 'org.apache.iceberg.aws.s3.S3FileIO',
        'spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation': 'vended-credentials',
        'spark.sql.catalog.lake.s3.endpoint': 'http://minio:9000',
        'spark.sql.catalog.lake.s3.path-style-access': 'true',
        'spark.sql.catalog.lake.client.region': 'local-01',
        'spark.sql.catalog.lake.cache-enabled': 'false',
        'spark.sql.session.timeZone': 'UTC',
        'spark.sql.shuffle.partitions': '2',
        'spark.ui.enabled': 'false',
    }
    for key, value in settings.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    for ns in ('bronze', 'silver'):
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS lake.{ns}')
    for table, schema in ((BRONZE, BRONZE_SCHEMA), (SILVER, SILVER_SCHEMA)):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({schema}) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')")
    stream = (spark.readStream.format('kafka')
              .option('kafka.bootstrap.servers', 'kafka:9092')
              .option('subscribe', 'factory.public.robots')
              .option('startingOffsets', 'earliest')
              .option('maxOffsetsPerTrigger', 500)
              .option('failOnDataLoss', 'true').load())
    query = (stream.writeStream.foreachBatch(process_batch)
             .option('checkpointLocation', '/state/checkpoint/robots')
             .trigger(processingTime='5 seconds').start())
    print('CDC STREAM STARTED', flush=True)
    query.awaitTermination()


if __name__ == '__main__':
    main()
