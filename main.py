
import os
import logging
from datetime import datetime

import pyspark.sql.functions as F
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, ArrayType, MapType
)

import util.config as cfg
from browser.browser import parse_browser_udf, parse_os_udf


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
log = logging.getLogger("UserBehaviorStreaming")

# ---------------------------------------------------------------------------
# Kafka message schema 
# ---------------------------------------------------------------------------
EVENT_SCHEMA = StructType([
    StructField("id",           StringType(), True),
    StructField("api_version",  StringType(), True),
    StructField("collection",   StringType(), True),
    StructField("current_url",  StringType(), True),
    StructField("device_id",    StringType(), True),
    StructField("email",        StringType(), True),
    StructField("ip",           StringType(), True),
    StructField("local_time",   StringType(), True),   # yyyy-MM-dd HH:mm:ss
    StructField("option",       ArrayType(MapType(StringType(), StringType())), True),
    StructField("product_id",   StringType(), True),
    StructField("referrer_url", StringType(), True),
    StructField("store_id",     StringType(), True),
    StructField("time_stamp",   LongType(),   True),
    StructField("user_agent",   StringType(), True),
])


# ---------------------------------------------------------------------------
# lấy country_code từ domain của URL
# ---------------------------------------------------------------------------
def extract_country_udf():
    """
    Trích xuất country code (TLD) từ domain của URL.
    Ví dụ: glamira.cl → cl,  glamira.com → com,  www.google.com → com
    """
    @F.udf(StringType())
    def extract_country(url: str) -> str:
        if not url:
            return "unknown"
        try:
            # Lấy phần host từ URL: https://www.glamira.cl/path → www.glamira.cl
            without_protocol = url.split("//")[-1]
            host = without_protocol.split("/")[0]          # www.glamira.cl
            host = host.split(":")[0]                       # remove port if any
            tld = host.rsplit(".", 1)[-1].lower()           # cl
            return tld if tld else "unknown"
        except Exception:
            return "unknown"
    return extract_country


# ---------------------------------------------------------------------------
# UPSERT vào PostgreSQL (INSERT ... ON CONFLICT DO UPDATE)
# ---------------------------------------------------------------------------
def write_upsert_partition(
    partition_iterator,
    table: str,
    pk_cols: list[str],
    update_cols: list[str],
    pg_conf_broadcast
):
    """Ghi một partition dữ liệu vào PostgreSQL dùng batch insert (execute_values)."""
    import psycopg2
    from psycopg2.extras import execute_values

    # pg_conf_broadcast.value là dict cấu hình
    pg_conf = pg_conf_broadcast.value
    jdbc_url = pg_conf["url"]
    user = pg_conf["user"]
    password = pg_conf["password"]

    # Parse host/port/dbname
    rest = jdbc_url.replace("jdbc:postgresql://", "")
    host_port, dbname = rest.split("/", 1)
    host, port = host_port.split(":") if ":" in host_port else (host_port, "5432")

    conn = psycopg2.connect(
        host=host, port=int(port), dbname=dbname,
        user=user, password=password
    )
    conn.autocommit = True  
    try:
        cursor = conn.cursor()
        all_cols = pk_cols + update_cols + ["updated_at"]
        col_names = ", ".join(all_cols)
        # Prepare SQL
        conflict_cols = ", ".join(pk_cols)
        update_set_parts = [f"{c} = {table}.{c} + EXCLUDED.{c}" if c == "view_count" else f"{c} = EXCLUDED.{c}" for c in update_cols]
        update_set_parts.append("updated_at = NOW()")
        update_set = ", ".join(update_set_parts)

        sql = (
            f"INSERT INTO {table} ({col_names}) "
            f"VALUES %s "
            f"ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_set}"
        )

        batch_data = []
        now = datetime.now()
        for row in partition_iterator:
            vals = tuple([row[c] for c in pk_cols + update_cols] + [now])
            batch_data.append(vals)
            
            if len(batch_data) >= 2000:
                execute_values(cursor, sql, batch_data)
                batch_data = []

        if batch_data:
            execute_values(cursor, sql, batch_data)

    except Exception as e:
        print(f"\n!!! [UPSERT ERROR] Table: {table}\nError: {e}\n")
        raise
    finally:
        conn.close()

def write_upsert(
    df: DataFrame,
    table: str,
    pk_cols: list[str],
    update_cols: list[str],
    pg_conf: dict,
    spark_session: SparkSession
):
    """Wrapper gọi foreachPartition để ghi song song từ nhiều worker."""
    # Thấy rows thì mới xử lý
    # Broadcast config để worker nào cũng đọc được
    sc = spark_session.sparkContext
    pg_broadcast = sc.broadcast(pg_conf)

    df.foreachPartition(lambda p: write_upsert_partition(
        p, table, pk_cols, update_cols, pg_broadcast
    ))



# ---------------------------------------------------------------------------
# foreachBatch handler — xử lý từng micro-batch
# ---------------------------------------------------------------------------
def process_batch(batch_df: DataFrame, batch_id: int, pg_conf: dict):
    log.info(f"===== Processing batch_id={batch_id} =====")

    if batch_df.rdd.isEmpty():
        log.info(f"Batch {batch_id} is empty, skipping.")
        return

    # Cache để tái dùng
    batch_df.cache()

    today = datetime.now().strftime("%Y-%m-%d")
    extract_country = extract_country_udf()

    # Enrich: thêm report_date, hour, country, browser, os
    enriched = batch_df \
        .withColumn("report_date", F.lit(today).cast("date")) \
        .withColumn("ts", F.to_timestamp(F.col("local_time"), "yyyy-MM-dd H:mm:ss")) \
        .withColumn("ts_alt", F.to_timestamp(F.col("local_time"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("ts_final", F.coalesce(F.col("ts"), F.col("ts_alt"))) \
        .withColumn("hour", F.hour(F.col("ts_final")).cast("short")) \
        .withColumn("country", extract_country(F.col("current_url"))) \
        .withColumn("browser_raw", parse_browser_udf(F.col("user_agent"))) \
        .withColumn("os_raw",      parse_os_udf(F.col("user_agent"))) \
        .withColumn("browser", F.substring(F.coalesce(F.col("browser_raw"), F.lit("Unknown")), 1, 100)) \
        .withColumn("os",      F.substring(F.coalesce(F.col("os_raw"), F.lit("Unknown")), 1, 100)) \
        .withColumn("product_id", F.substring(F.col("product_id"), 1, 50)) \
        .withColumn("store_id",   F.substring(F.col("store_id"), 1, 50)) \
        .filter(F.col("ts_final").isNotNull()) 

    enriched.cache()
    log.info(f"Enriched data for batch {batch_id} ready. Writing reports...")

    # ------------------------------------------------------------------
    # Report 1: Top 10 product_id có lượt view cao nhất trong ngày
    # ------------------------------------------------------------------
    report1 = enriched \
        .filter(F.col("product_id").isNotNull()) \
        .groupBy("report_date", "product_id") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report1,
        table="top_products_daily",
        pk_cols=["report_date", "product_id"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    # ------------------------------------------------------------------
    # Report 2: Top 10 quốc gia có lượt view cao nhất trong ngày
    # ------------------------------------------------------------------
    report2 = enriched \
        .filter(F.col("country").isNotNull()) \
        .groupBy("report_date", "country") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report2,
        table="top_countries_daily",
        pk_cols=["report_date", "country"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    # ------------------------------------------------------------------
    # Report 3: Top 5 referrer_url có lượt view cao nhất trong ngày
    # ------------------------------------------------------------------
    report3 = enriched \
        .filter(F.col("referrer_url").isNotNull() & (F.col("referrer_url") != "")) \
        .withColumn("referrer_url", F.substring(F.col("referrer_url"), 1, 1000)) \
        .groupBy("report_date", "referrer_url") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report3,
        table="top_referrers_daily",
        pk_cols=["report_date", "referrer_url"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    # ------------------------------------------------------------------
    # Report 4: Với mỗi quốc gia: danh sách store_id + lượt view
    # ------------------------------------------------------------------
    report4 = enriched \
        .filter(
            F.col("country").isNotNull() &
            F.col("store_id").isNotNull()
        ) \
        .groupBy("report_date", "country", "store_id") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report4,
        table="store_views_by_country",
        pk_cols=["report_date", "country", "store_id"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    # ------------------------------------------------------------------
    # Report 5: View phân bổ theo giờ của từng product_id
    # ------------------------------------------------------------------
    report5 = enriched \
        .filter(
            F.col("product_id").isNotNull() &
            F.col("hour").isNotNull()
        ) \
        .groupBy("report_date", "product_id", "hour") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report5,
        table="product_views_by_hour",
        pk_cols=["report_date", "product_id", "hour"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    # ------------------------------------------------------------------
    # Report 6: View theo giờ của từng browser + os
    # ------------------------------------------------------------------
    report6 = enriched \
        .filter(
            F.col("browser").isNotNull() &
            F.col("os").isNotNull() &
            F.col("hour").isNotNull()
        ) \
        .groupBy("report_date", "browser", "os", "hour") \
        .agg(F.count("*").alias("view_count"))

    write_upsert(
        report6,
        table="browser_os_views_by_hour",
        pk_cols=["report_date", "browser", "os", "hour"],
        update_cols=["view_count"],
        pg_conf=pg_conf,
        spark_session=batch_df.sparkSession
    )

    enriched.unpersist()
    batch_df.unpersist()
    log.info(f"===== Batch {batch_id} completed =====")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    base_dir = os.path.dirname(os.path.abspath(__file__))
    conf_path = base_dir + "/spark.conf"

    config = cfg.Config(conf_path)

    spark_conf = config.spark_conf
    kafka_conf = config.kafka_conf
    pg_conf    = config.postgres_conf

    log.info(f"Kafka config: {kafka_conf}")
    log.info(f"Postgres config: { {k: v for k, v in pg_conf.items() if k != 'password'} }")

    # Build SparkSession
    spark = SparkSession.builder \
        .config(conf=spark_conf) \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    # Tắt các log WARNING Kafka consumer 
    spark.sparkContext.setLogLevel("ERROR")
    logger = spark._jvm.org.apache.log4j
    logger.LogManager.getLogger("org.apache.spark.streaming.kafka010.KafkaDataConsumer").setLevel(logger.Level.ERROR)

    log.info("SparkSession created. Starting stream...")

    # -----------------------------------------------------------------------
    # Đọc stream từ Kafka
    # -----------------------------------------------------------------------
    raw_stream = spark.readStream \
        .format("kafka") \
        .options(**kafka_conf) \
        .load()

    # -----------------------------------------------------------------------
    # Parse JSON từ Kafka value
    # -----------------------------------------------------------------------
    parsed_stream = raw_stream \
        .select(
            F.from_json(
                F.col("value").cast(StringType()),
                EVENT_SCHEMA
            ).alias("data")
        ) \
        .select("data.*")

    # -----------------------------------------------------------------------
    # Trigger mỗi 30 giây 
    # -----------------------------------------------------------------------
    query = parsed_stream.writeStream \
        .foreachBatch(lambda df, bid: process_batch(df, bid, pg_conf)) \
        .trigger(processingTime="30 seconds") \
        .option("checkpointLocation", "/spark/99-project/project_test/checkpoint/user_behavior") \
        .start()

    log.info("Stream query started. Awaiting termination...")
    query.awaitTermination()
