import logging
from pipeline.config import create_spark_session
from pipeline.readers import read_transactions, read_customer_updates, read_web_events, MINIO_BUCKET
from pipeline.transformations import clean_transactions, enrich_transactions, calculate_daily_aggregates, add_running_totals, flatten_web_events
from pipeline.optimizations import write_partitioned_delta, optimize_delta_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PROCESS_DATE = "2026-02-09"
CURATED = f"{MINIO_BUCKET}/curated"


def run_transactions_pipeline(spark):
    log.info("START transactions pipeline for %s", PROCESS_DATE)
    raw = read_transactions(spark, PROCESS_DATE)
    log.info("Read %d raw transaction rows", raw.count())
    cleaned = clean_transactions(raw)
    log.info("Cleaned: %d rows remain", cleaned.count())
    enriched = enrich_transactions(cleaned)
    aggregated = calculate_daily_aggregates(enriched)
    final = add_running_totals(aggregated)
    write_partitioned_delta(enriched, f"{CURATED}/fact_sales", ["transaction_date"])
    log.info("fact_sales written to Delta")
    write_partitioned_delta(final, f"{CURATED}/fact_sales_aggregated", ["transaction_date"])
    log.info("fact_sales_aggregated written to Delta")


def run_web_events_pipeline(spark):
    log.info("START web events pipeline for %s", PROCESS_DATE)
    raw = read_web_events(spark, PROCESS_DATE)
    flattened = flatten_web_events(raw)
    write_partitioned_delta(flattened, f"{CURATED}/fact_web_events", ["event_date"])
    log.info("fact_web_events written to Delta")


def run_customer_pipeline(spark):
    log.info("START customer dimension pipeline for %s", PROCESS_DATE)
    updates = read_customer_updates(spark, PROCESS_DATE)
    log.info("Read %d customer update rows", updates.count())
    write_partitioned_delta(updates, f"{CURATED}/dim_customer", ["country"], mode="overwrite")
    log.info("dim_customer written to Delta")


def main():
    spark = create_spark_session("RetailDataPipeline")
    try:
        run_transactions_pipeline(spark)
        run_web_events_pipeline(spark)
        run_customer_pipeline(spark)
        log.info("ALL pipelines completed successfully")
    except Exception as e:
        log.error("Pipeline failed: %s", str(e))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
