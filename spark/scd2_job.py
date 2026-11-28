from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType

spark = SparkSession.builder.appName("accounts-scd2").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.dwh")
spark.sql("""
CREATE TABLE IF NOT EXISTS lake.dwh.accounts_changelog (
  id BIGINT, owner_name STRING, status STRING, city STRING,
  op STRING, source_ts TIMESTAMP, lsn BIGINT, ingested_at TIMESTAMP
) USING iceberg""")
spark.sql("""
CREATE TABLE IF NOT EXISTS lake.dwh.dim_account_scd2 (
  id BIGINT, owner_name STRING, status STRING, city STRING,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN
) USING iceberg""")

schema = StructType([
    StructField("id", LongType()),
    StructField("owner_name", StringType()),
    StructField("status", StringType()),
    StructField("city", StringType()),
    StructField("__op", StringType()),
    StructField("__source_ts_ms", LongType()),
    StructField("__source_lsn", LongType()),
    StructField("__deleted", StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribePattern", r"cdc\.public\.accounts")
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
             .where("d IS NOT NULL").select("d.*"))


def process(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    ev = (batch_df.select(
            "id", "owner_name", "status", "city",
            F.col("__op").alias("op"),
            (F.col("__source_ts_ms") / 1000).cast("timestamp").alias("source_ts"),
            F.col("__source_lsn").alias("lsn"))
          .dropDuplicates(["id", "lsn", "op"])
          .cache())

    (ev.withColumn("ingested_at", F.current_timestamp())
       .writeTo("lake.dwh.accounts_changelog").append())

    w = Window.partitionBy("id").orderBy("source_ts", "lsn")
    versions = (ev.withColumn("valid_to", F.lead("source_ts").over(w))
                  .withColumnRenamed("source_ts", "valid_from"))

    first_events = ev.groupBy("id").agg(F.min("source_ts").alias("first_ts")).collect()
    for event in first_events:
        first_ts = event["first_ts"].strftime("%Y-%m-%d %H:%M:%S.%f")
        spark.sql(f"""
            MERGE INTO lake.dwh.dim_account_scd2 t
            USING (SELECT CAST({event["id"]} AS BIGINT) AS id,
                          CAST('{first_ts}' AS TIMESTAMP) AS first_ts) s
            ON t.id = s.id AND t.is_current = true
            WHEN MATCHED THEN UPDATE SET t.valid_to = s.first_ts, t.is_current = false
        """)

    (versions.where("op <> 'd'")
        .select("id", "owner_name", "status", "city", "valid_from", "valid_to",
                F.col("valid_to").isNull().alias("is_current"))
        .writeTo("lake.dwh.dim_account_scd2").append())
    ev.unpersist()


(parsed.writeStream
    .foreachBatch(process)
    .trigger(processingTime="10 seconds")
    .option("checkpointLocation", "/checkpoints/accounts_scd2")
    .start()
    .awaitTermination())
