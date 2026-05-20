from __future__ import annotations

"""
Spark Structured Streaming Consumer
=====================================
Reads from Kafka → parses JSON → applies watermark →
computes moving average, price % change, volume spikes →
writes processed data to PostgreSQL via foreachBatch.
"""

import logging
import os
from datetime import datetime

from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel

load_dotenv()

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("spark-streaming")


# ─── Configuration ────────────────────────────────────────────────────────────
class Config:
    KAFKA_BROKER      = os.getenv("KAFKA_BROKER",      "kafka:9092")
    KAFKA_TOPIC       = os.getenv("KAFKA_TOPIC",       "stock-events")
    KAFKA_GROUP_ID    = os.getenv("KAFKA_GROUP_ID",    "spark-consumer-group")
    CHECKPOINT_DIR    = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")

    PG_HOST     = os.getenv("POSTGRES_HOST",     "postgres")
    PG_PORT     = os.getenv("POSTGRES_PORT",     "5432")
    PG_DB       = os.getenv("POSTGRES_DB",       "stockdb")
    PG_USER     = os.getenv("POSTGRES_USER",     "stockuser")
    PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "stockpass123")

    @classmethod
    def pg_url(cls) -> str:
        return f"jdbc:postgresql://{cls.PG_HOST}:{cls.PG_PORT}/{cls.PG_DB}"

    @classmethod
    def pg_props(cls) -> dict:
        return {
            "user":     cls.PG_USER,
            "password": cls.PG_PASSWORD,
            "driver":   "org.postgresql.Driver",
        }

    # Streaming tuning
    TRIGGER_INTERVAL     = "10 seconds"   # micro-batch interval
    WATERMARK_DELAY      = "10 minutes"   # tolerate late data up to 10 min
    MA_WINDOW_DURATION   = "5 minutes"    # moving average window
    MA_SLIDE_DURATION    = "1 minute"     # how often window slides
    VOLUME_SPIKE_FACTOR  = 2.0            # flag if volume > 2× rolling avg
    VOLATILITY_WINDOW    = "15 minutes"   # stddev window for volatility


def _pg_conn():
    return psycopg2.connect(
        host=Config.PG_HOST,
        port=Config.PG_PORT,
        dbname=Config.PG_DB,
        user=Config.PG_USER,
        password=Config.PG_PASSWORD,
    )


def _iter_rows(
    df: DataFrame,
    columns: list[str],
    batch_size: int = 1000,
):
    buffer: list[tuple] = []
    for row in df.toLocalIterator():
        buffer.append(tuple(row[column] for column in columns))
        if len(buffer) >= batch_size:
            yield buffer
            buffer = []
    if buffer:
        yield buffer


# ─── JSON Schema (mirrors Phase 3 producer exactly) ───────────────────────────
STOCK_SCHEMA = StructType([
    StructField("event_id",   StringType(),    nullable=True),
    StructField("symbol",     StringType(),    nullable=False),
    StructField("price",      DoubleType(),    nullable=False),
    StructField("open",       DoubleType(),    nullable=True),
    StructField("high",       DoubleType(),    nullable=True),
    StructField("low",        DoubleType(),    nullable=True),
    StructField("volume",     LongType(),      nullable=True),
    StructField("prev_close", DoubleType(),    nullable=True),
    StructField("change_pct", DoubleType(),    nullable=True),
    StructField("timestamp",  StringType(),    nullable=False),
    StructField("source",     StringType(),    nullable=True),
])


# ─── SparkSession ─────────────────────────────────────────────────────────────
def create_spark_session() -> SparkSession:
    """
    Create SparkSession with Kafka + PostgreSQL JDBC connectors.
    In Docker the JARs are pre-installed; in local dev pass --packages.
    """
    return (
        SparkSession.builder
        .appName("StockMarketStreamingPipeline")
        .config("spark.sql.shuffle.partitions", "5")          # 1 per symbol
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        # Serialization optimization
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # Memory tuning for local mode
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .getOrCreate()
    )


# ─── Kafka Reader ─────────────────────────────────────────────────────────────
def read_kafka_stream(spark: SparkSession) -> DataFrame:
    """
    Read raw bytes from Kafka. Returns DataFrame with Kafka metadata columns.
    key   = stock symbol (bytes)
    value = JSON event   (bytes)
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", Config.KAFKA_BROKER)
        .option("subscribe",               Config.KAFKA_TOPIC)
        .option("startingOffsets",         "latest")
        .option("kafka.group.id",          Config.KAFKA_GROUP_ID)
        .option("failOnDataLoss",          "false")  # tolerate topic deletion in dev
        .option("maxOffsetsPerTrigger",    "10000")  # backpressure control
        .load()
    )


# ─── Schema Parsing + Validation ──────────────────────────────────────────────
def parse_and_validate(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    1. Cast Kafka binary value → UTF-8 string
    2. Parse JSON against known schema
    3. Split into valid_df and bad_records_df

    Bad records (null symbol, null price, parse failures) are separated
    to a dead-letter log — they never block the pipeline.

    Returns: (valid_df, bad_records_df)
    """
    # Parse JSON: from_json silently returns nulls for malformed rows
    parsed = (
        raw_df
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(
                F.col("value").cast("string"),
                STOCK_SCHEMA
            ).alias("data"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select(
            "kafka_key",
            "kafka_timestamp",
            "kafka_partition",
            "kafka_offset",
            "data.*",
        )
    )

    # Convert ISO timestamp string → proper TimestampType for windowing
    parsed = parsed.withColumn(
        "event_time",
        F.to_timestamp(F.col("timestamp"))
    )

    # Validate: flag malformed rows (null required fields)
    is_valid = (
        F.col("symbol").isNotNull() &
        F.col("price").isNotNull() &
        F.col("price").cast(DoubleType()).isNotNull() &
        (F.col("price") > 0) &
        F.col("event_time").isNotNull()
    )

    valid_df       = parsed.filter(is_valid)
    bad_records_df = parsed.filter(~is_valid).withColumn(
        "error_reason",
        F.when(F.col("symbol").isNull(),     "null_symbol")
        .when(F.col("price").isNull(),       "null_price")
        .when(F.col("price") <= 0,           "invalid_price")
        .when(F.col("event_time").isNull(),  "invalid_timestamp")
        .otherwise("unknown")
    )

    return valid_df, bad_records_df


# ─── Watermark ────────────────────────────────────────────────────────────────
def apply_watermark(df: DataFrame) -> DataFrame:
    """
    Watermark tells Spark: "wait up to 10 minutes for late-arriving data,
    then discard anything older."

    Without watermark, Spark keeps state forever → OOM on long-running jobs.
    With watermark, state for closed windows is safely discarded.

    Interview point: watermark is the trade-off between correctness
    (waiting longer = more complete windows) and memory (shorter = less state).
    """
    return df.withWatermark("event_time", Config.WATERMARK_DELAY)


# ─── Transformation 1: Moving Average ─────────────────────────────────────────
def compute_moving_average(df: DataFrame) -> DataFrame:
    """
    5-minute sliding window, slides every 1 minute, per symbol.

    window("event_time", "5 minutes", "1 minute") creates overlapping buckets:
      [09:00-09:05], [09:01-09:06], [09:02-09:07] ...

    avg(price) across all events in each bucket = rolling MA.

    avg(volume) is used later for spike threshold comparison.
    """
    return (
        df
        .groupBy(
            F.window("event_time", Config.MA_WINDOW_DURATION, Config.MA_SLIDE_DURATION),
            F.col("symbol"),
        )
        .agg(
            F.avg("price").alias("moving_avg_price"),
            F.avg("volume").alias("moving_avg_volume"),
            F.count("*").alias("event_count"),
            F.min("price").alias("window_low"),
            F.max("price").alias("window_high"),
            F.last("price").alias("last_price"),
        )
        .select(
            F.col("symbol"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.round("moving_avg_price", 4).alias("moving_avg_price"),
            F.round("moving_avg_volume", 0).cast(LongType()).alias("moving_avg_volume"),
            F.round("window_low", 4).alias("window_low"),
            F.round("window_high", 4).alias("window_high"),
            F.round("last_price", 4).alias("last_price"),
            F.col("event_count"),
        )
    )


# ─── Transformation 2: Price Change % + Volatility ────────────────────────────
def compute_price_metrics(df: DataFrame) -> DataFrame:
    """
    Uses lag() over a per-symbol time-ordered window to compute:

    1. price_change_pct: ((current - previous) / previous) × 100
       This is the tick-by-tick momentum signal.

    2. volatility: standard deviation of price over a 15-min rolling window.
       High stddev = high volatility — used by the Streamlit anomaly alert.

    Note: Window functions in Structured Streaming require watermarking
    AND must be combined with aggregation or foreachBatch — you cannot
    write an unbounded window directly to a streaming sink.
    We compute these per micro-batch using foreachBatch below.
    """
    # Per-symbol window ordered by event time
    symbol_window = (
        Window
        .partitionBy("symbol")
        .orderBy("event_time")
    )

    # 15-minute rolling window for volatility (rows-based approximation)
    # In foreachBatch this is applied to the batch DataFrame (not streaming window)
    volatility_window = (
        Window
        .partitionBy("symbol")
        .orderBy("event_time")
        .rowsBetween(-180, 0)   # ~180 ticks × 5s ≈ 15 min
    )

    return (
        df
        .withColumn("prev_price", F.lag("price", 1).over(symbol_window))
        .withColumn(
            "price_change_pct",
            F.when(
                F.col("prev_price").isNotNull() & (F.col("prev_price") > 0),
                F.round(
                    ((F.col("price") - F.col("prev_price")) / F.col("prev_price")) * 100,
                    4
                )
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "volatility",
            F.round(F.stddev("price").over(volatility_window), 6)
        )
        .drop("prev_price")
    )


# ─── Transformation 3: Volume Spike Detection ─────────────────────────────────
def detect_volume_spikes(df: DataFrame) -> DataFrame:
    """
    Flag events where volume exceeds 2× the symbol's rolling average volume.

    Strategy: join enriched stream with moving average to get avg_volume,
    then apply threshold. In foreachBatch this is a simple column comparison.

    is_volume_spike = (volume > VOLUME_SPIKE_FACTOR × rolling_avg_volume)
    spike_magnitude = volume / avg_volume  (how many × above average)
    """
    # Rolling average for current batch (approximation per micro-batch)
    avg_vol_window = (
        Window
        .partitionBy("symbol")
        .orderBy("event_time")
        .rowsBetween(-60, 0)    # ~60 ticks × 5s ≈ 5-min average
    )

    return (
        df
        .withColumn("rolling_avg_volume", F.avg("volume").over(avg_vol_window))
        .withColumn(
            "is_volume_spike",
            F.when(
                F.col("rolling_avg_volume").isNotNull() &
                (F.col("rolling_avg_volume") > 0),
                F.col("volume") > (F.col("rolling_avg_volume") * Config.VOLUME_SPIKE_FACTOR)
            ).otherwise(F.lit(False))
        )
        .withColumn(
            "spike_magnitude",
            F.when(
                F.col("rolling_avg_volume").isNotNull() & (F.col("rolling_avg_volume") > 0),
                F.round(F.col("volume") / F.col("rolling_avg_volume"), 2)
            ).otherwise(F.lit(1.0))
        )
    )


# ─── PostgreSQL Writer ────────────────────────────────────────────────────────
def write_to_postgres(
    df: DataFrame,
    table: str,
    mode: str = "append",
    conflict_columns: list[str] | None = None,
    row_count: int | None = None,
) -> None:
    """
    Write a static DataFrame (inside foreachBatch) to PostgreSQL via JDBC.
    Uses append mode — never overwrites existing data.
    """
    if conflict_columns:
        columns = df.columns
        column_sql = ", ".join(f'"{column}"' for column in columns)
        conflict_sql = ", ".join(f'"{column}"' for column in conflict_columns)
        insert_sql = (
            f"INSERT INTO {table} ({column_sql}) VALUES %s "
            f"ON CONFLICT ({conflict_sql}) DO NOTHING"
        )

        rows_written = 0

        try:
            with _pg_conn() as conn:
                with conn.cursor() as cursor:
                    for rows in _iter_rows(df, columns, batch_size=1000):
                        execute_values(cursor, insert_sql, rows, page_size=1000)
                        rows_written += len(rows)
                conn.commit()
            if rows_written:
                logger.info("Wrote %d rows to %s", rows_written, table)
            else:
                logger.debug("Empty batch for table %s — skipping write.", table)
            return
        except Exception as e:
            logger.exception("Failed to write to %s: %s", table, e)
            raise

    if row_count is None:
        row_count = df.count()
    if row_count == 0:
        logger.debug("Empty batch for table %s — skipping write.", table)
        return

    try:
        (
            df.write
            .format("jdbc")
            .option("url",      Config.pg_url())
            .option("dbtable",  table)
            .option("user",     Config.PG_USER)
            .option("password", Config.PG_PASSWORD)
            .option("driver",   "org.postgresql.Driver")
            # Batch JDBC writes for performance
            .option("batchsize",            1000)
            .option("numPartitions",        5)
            .option("isolationLevel",       "READ_COMMITTED")
            .mode(mode)
            .save()
        )
        logger.info("Wrote %d rows to %s", row_count, table)
    except Exception as e:
        logger.exception("Failed to write to %s: %s", table, e)
        raise   # re-raise so Spark can retry the micro-batch


# ─── foreachBatch Handler ─────────────────────────────────────────────────────
def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """
    Called by Spark for every micro-batch.

    foreachBatch is the key pattern for writing streaming data to
    non-streaming sinks like JDBC/PostgreSQL. Inside this function,
    batch_df is a regular static DataFrame — we can use any Spark
    operations, including Window functions that don't work on streams.

    Flow per batch:
      1. Cache batch (avoid recomputing for multiple writes)
      2. Write raw events → raw_stock_data
      3. Apply price metrics + spike detection
      4. Write processed events → processed_stock_data
      5. Compute windowed moving averages → moving_averages
      6. Log bad records
      7. Unpersist cache
    """
    # Cache: we read this DataFrame multiple times below
    batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
    batch_count = batch_df.count()
    logger.info("Processing batch_id=%d, rows=%d", batch_id, batch_count)
    if batch_count == 0:
        logger.info("Empty batch %d — skipping.", batch_id)
        batch_df.unpersist()
        return

    enriched_df = None
    try:
        # ── 1. Raw data ──────────────────────────────────────────────────────
        raw_cols = [
            "event_id", "symbol", "price", "open", "high", "low",
            "volume", "prev_close", "change_pct", "event_time", "source",
        ]
        raw_df = batch_df.select(raw_cols).withColumn(
            "ingested_at", F.current_timestamp()
        )
        write_to_postgres(
            raw_df,
            "raw_stock_data",
            conflict_columns=["event_id", "event_time"],
            row_count=batch_count,
        )

        # ── 2. Processed data (price metrics + spike detection) ──────────────
        enriched_df = (
            detect_volume_spikes(compute_price_metrics(batch_df))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        processed_cols = [
            "event_id", "symbol", "price", "open", "high", "low",
            "volume", "event_time", "source",
            "price_change_pct", "volatility",
            "rolling_avg_volume", "is_volume_spike", "spike_magnitude",
        ]
        processed_df = enriched_df.select(processed_cols).withColumn(
            "processed_at", F.current_timestamp()
        )
        write_to_postgres(
            processed_df,
            "processed_stock_data",
            conflict_columns=["event_id", "event_time"],
            row_count=batch_count,
        )

        # ── 3. Moving averages (windowed aggregation) ────────────────────────
        # We compute MA per batch as an approximation.
        # For exact windowed MA, use the streaming window query separately.
        ma_df = (
            batch_df
            .groupBy("symbol")
            .agg(
                F.avg("price").alias("batch_avg_price"),
                F.avg("volume").alias("batch_avg_volume"),
                F.count("*").alias("event_count"),
                F.min("event_time").alias("window_start"),
                F.max("event_time").alias("window_end"),
                F.last("price").alias("last_price"),
            )
            .withColumn(
                "window_end",
                F.when(
                    F.col("window_end") <= F.col("window_start"),
                    F.expr("window_start + INTERVAL 1 SECOND"),
                ).otherwise(F.col("window_end"))
            )
            .withColumn("computed_at", F.current_timestamp())
        )
        ma_count = ma_df.count()
        write_to_postgres(ma_df, "moving_averages", row_count=ma_count)

        # ── 4. Spike alerts ──────────────────────────────────────────────────
        spikes_df = enriched_df.filter(F.col("is_volume_spike") == True).select(
            "event_id", "symbol", "price", "volume",
            "rolling_avg_volume", "spike_magnitude", "event_time"
        ).withColumn("alert_at", F.current_timestamp())

        spike_count = spikes_df.count()
        if spike_count:
            logger.warning(
                "Batch %d: %d volume spike(s) detected!", batch_id, spike_count
            )
            write_to_postgres(
                spikes_df,
                "volume_spike_alerts",
                conflict_columns=["event_id"],
                row_count=spike_count,
            )

    finally:
        if enriched_df is not None:
            enriched_df.unpersist()
        batch_df.unpersist()


# ─── Streaming Moving Average Query (separate stream) ─────────────────────────
def start_ma_stream(valid_df: DataFrame, spark: SparkSession):
    """
    A SEPARATE streaming query using Spark's native window aggregation.
    This is the "correct" streaming MA — uses Spark's state store.
    Runs in parallel with the foreachBatch query above.
    """
    watermarked = apply_watermark(valid_df)
    ma_df = compute_moving_average(watermarked)

    return (
        ma_df.writeStream
        .outputMode("append")   # append: emit only finalized windows
        .foreachBatch(
            lambda batch, bid: write_to_postgres(
                batch.withColumn("computed_at", F.current_timestamp()),
                "moving_averages_windowed"
            )
        )
        .option("checkpointLocation", f"{Config.CHECKPOINT_DIR}/ma-stream")
        .trigger(processingTime=Config.TRIGGER_INTERVAL)
        .start()
    )


# ─── Bad Records Logger ───────────────────────────────────────────────────────
def start_bad_records_logger(bad_df: DataFrame):
    """
    Write malformed events to a dead-letter log file.
    Never loses data — corrupt events are preserved for debugging.
    """
    import os
    dead_letter_path = "/tmp/dead-letter-logs"
    checkpoint_path = f"{Config.CHECKPOINT_DIR}/bad-records"
    
    # Ensure directories exist and are clean
    os.makedirs(dead_letter_path, exist_ok=True)
    os.makedirs(checkpoint_path, exist_ok=True)
    
    return (
        bad_df.writeStream
        .outputMode("append")
        .format("json")
        .option("path",              dead_letter_path)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="30 seconds")
        .start()
    )


# ─── Main Query ───────────────────────────────────────────────────────────────
def start_main_stream(valid_df: DataFrame):
    """
    Main streaming query using foreachBatch.
    outputMode("update") because foreachBatch handles its own writes.
    """
    return (
        valid_df.writeStream
        .outputMode("update")
        .foreachBatch(process_batch)
        .option("checkpointLocation", f"{Config.CHECKPOINT_DIR}/main-stream")
        .trigger(processingTime=Config.TRIGGER_INTERVAL)
        .start()
    )


# ─── Entry Point ──────────────────────────────────────────────────────────────
def main():
    logger.info("=" * 60)
    logger.info("Spark Structured Streaming — Stock Market Pipeline")
    logger.info("Kafka : %s  Topic : %s", Config.KAFKA_BROKER, Config.KAFKA_TOPIC)
    logger.info("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")   # reduce Spark noise in logs

    # ── Read + Parse ──────────────────────────────────────────────────────────
    raw_df           = read_kafka_stream(spark)
    valid_df, bad_df  = parse_and_validate(raw_df)

    # ── Start all streaming queries ───────────────────────────────────────────
    main_query       = start_main_stream(valid_df)
    ma_query         = start_ma_stream(valid_df, spark)
    # Temporarily disabled bad_record_query due to checkpoint issues
    # bad_record_query = start_bad_records_logger(bad_df)

    logger.info("All streaming queries started. Awaiting termination...")
    logger.info("Main stream:       %s", main_query.id)
    logger.info("MA window stream:  %s", ma_query.id)
    # logger.info("Bad record stream: %s", bad_record_query.id)

    # Block until all queries stop (or fail)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Shutdown signal received. Stopping queries...")
        main_query.stop()
        ma_query.stop()
        # bad_record_query.stop()
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()