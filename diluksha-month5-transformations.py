from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_transactions(df: DataFrame) -> DataFrame:
    """Remove nulls, negatives, and duplicates from raw transactions."""
    return (
        df
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("quantity") > 0)
        .filter(F.col("unit_price") > 0)
        .dropDuplicates(["transaction_id"])
        .fillna({"discount_pct": 0.0, "payment_method": "UNKNOWN"})
    )


def enrich_transactions(df: DataFrame) -> DataFrame:
    """Add derived financial columns and metadata to transactions."""
    return (
        df
        .withColumn("line_total", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2))
        .withColumn("tax_amount", F.round(F.col("line_total") * F.lit(0.08), 2))
        .withColumn("total_with_tax", F.round(F.col("line_total") + F.col("tax_amount"), 2))
        .withColumn("date_key", F.date_format(F.col("transaction_date"), "yyyyMMdd").cast("int"))
        .withColumn("load_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit("POS"))
    )


def calculate_daily_aggregates(df: DataFrame) -> DataFrame:
    """Aggregate transactions by store, product, and date."""
    return (
        df
        .groupBy("store_id", "product_id", "transaction_date")
        .agg(
            F.sum("quantity").alias("total_quantity"),
            F.sum("line_total").alias("total_revenue"),
            F.sum("tax_amount").alias("total_tax"),
            F.count("transaction_id").alias("transaction_count"),
            F.avg("discount_pct").alias("avg_discount_pct"),
            F.min("unit_price").alias("min_price"),
            F.max("unit_price").alias("max_price"),
        )
    )


def add_running_totals(df: DataFrame) -> DataFrame:
    """Add window-based running totals, rankings, and day-over-day change."""
    store_window = Window.partitionBy("store_id").orderBy("transaction_date")
    category_window = Window.partitionBy("product_id").orderBy("transaction_date")
    return (
        df
        .withColumn("store_running_revenue", F.sum("total_revenue").over(store_window))
        .withColumn("store_revenue_rank", F.dense_rank().over(
            Window.partitionBy("transaction_date").orderBy(F.desc("total_revenue"))))
        .withColumn("prev_day_revenue", F.lag("total_revenue", 1).over(category_window))
        .withColumn("revenue_change_pct", F.when(
            F.col("prev_day_revenue").isNotNull() & (F.col("prev_day_revenue") != 0),
            F.round((F.col("total_revenue") - F.col("prev_day_revenue")) / F.col("prev_day_revenue") * 100, 2)
        ))
    )


def flatten_web_events(df: DataFrame) -> DataFrame:
    """Flatten nested JSON web events into a tabular structure."""
    return (
        df
        .select(
            F.col("event_id"),
            F.col("event_type"),
            F.col("timestamp").cast("timestamp").alias("event_timestamp"),
            F.col("user.user_id").alias("user_id"),
            F.col("user.session_id").alias("session_id"),
            F.col("user.device_type").alias("device_type"),
            F.col("page.url").alias("page_url"),
            F.col("page.referrer").alias("referrer"),
            F.col("product.product_id").alias("product_id"),
            F.col("product.category").alias("product_category"),
            F.col("metadata.ip_address").alias("ip_address"),
            F.col("metadata.user_agent").alias("user_agent"),
        )
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("event_hour", F.hour("event_timestamp"))
    )


def process_scd_type2(current_dim: DataFrame, updates: DataFrame, key_column: str, tracked_columns: list) -> DataFrame:
    """Process SCD Type 2 changes using hash-based change detection.
    Expires changed records, inserts new current records, preserves unchanged records.
    """
    updates_hashed = updates.withColumn(
        "row_hash", F.md5(F.concat_ws("|", *[F.col(c).cast("string") for c in tracked_columns]))
    )
    current_hashed = current_dim.withColumn(
        "row_hash", F.md5(F.concat_ws("|", *[F.col(c).cast("string") for c in tracked_columns]))
    )
    changes = (
        updates_hashed.alias("new")
        .join(
            current_hashed.filter(F.col("is_current") == True).alias("old"),
            F.col("new." + key_column) == F.col("old." + key_column),
            "left"
        )
        .filter(
            F.col("old." + key_column).isNull() |
            (F.col("new.row_hash") != F.col("old.row_hash"))
        )
        .select("new.*")
    )
    expired = (
        current_hashed
        .filter(F.col("is_current") == True)
        .join(changes, key_column, "inner")
        .select(current_hashed["*"])
        .withColumn("expiry_date", F.date_sub(F.current_date(), 1))
        .withColumn("is_current", F.lit(False))
    )
    new_current = (
        changes
        .withColumn("effective_date", F.current_date())
        .withColumn("expiry_date", F.lit("9999-12-31").cast("date"))
        .withColumn("is_current", F.lit(True))
    )
    unchanged = current_dim.join(expired.select(key_column), key_column, "left_anti")
    return (
        unchanged
        .unionByName(expired, allowMissingColumns=True)
        .unionByName(new_current, allowMissingColumns=True)
    )
