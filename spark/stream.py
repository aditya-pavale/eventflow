"""Kafka -> Spark Structured Streaming -> Postgres (idempotent upsert per micro-batch).

1-minute tumbling windows by (wiki, type). The sink is foreachBatch with
INSERT ... ON CONFLICT DO UPDATE on the window key, and the Kafka offsets are
checkpointed, so a replayed batch after a crash overwrites instead of duplicating.
"""
import os
import pyspark
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = os.getenv("KAFKA", "localhost:9092")
PG = dict(host=os.getenv("PGHOST", "/tmp/evpg"), port=int(os.getenv("PGPORT", 5433)), user="ev", dbname="ev")
CKPT = os.getenv("CKPT", "run/spark-ckpt")
TOPIC = os.getenv("TOPIC", "wiki.changes")
TABLE = os.getenv("TABLE", "wiki_window_counts")

spark = (SparkSession.builder.appName("eventflow")
         .master("local[4]")
         .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
         .config("spark.sql.shuffle.partitions", "6")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("wiki", T.StringType()), T.StructField("type", T.StringType()),
    T.StructField("bot", T.BooleanType()), T.StructField("ts", T.LongType()),
    T.StructField("delta", T.IntegerType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
       .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 200000).load())

ev = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
      .where(F.col("wiki").isNotNull())
      .withColumn("event_time", F.col("ts").cast("timestamp")))

agg = (ev.withWatermark("event_time", "2 minutes")
       .groupBy(F.window("event_time", "1 minute").alias("w"), "wiki", "type")
       .agg(F.count("*").alias("events"),
            F.sum(F.col("bot").cast("int")).alias("bot_events"),
            F.sum("delta").alias("bytes_delta"))
       .select(F.col("w.start").alias("window_start"), "wiki", "type", "events", "bot_events", "bytes_delta"))

UPSERT = f"""INSERT INTO {TABLE} (window_start,wiki,type,events,bot_events,bytes_delta)
VALUES (%s,%s,%s,%s,%s,%s)
ON CONFLICT (window_start,wiki,type) DO UPDATE SET
 events=EXCLUDED.events, bot_events=EXCLUDED.bot_events, bytes_delta=EXCLUDED.bytes_delta"""

def write(df, batch_id):
    import psycopg2
    from psycopg2.extras import execute_batch
    rows = [tuple(r) for r in df.collect()]  # one row per (window,wiki,type): small
    if not rows:
        return
    with psycopg2.connect(**PG) as c, c.cursor() as cur:
        execute_batch(cur, UPSERT, rows, page_size=1000)
    print(f"batch {batch_id}: upserted {len(rows)} rows", flush=True)

(agg.writeStream.outputMode("update").foreachBatch(write)
 .option("checkpointLocation", CKPT).trigger(processingTime="5 seconds").start().awaitTermination())
