import pytest
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType
from pipeline.transformations import clean_transactions, enrich_transactions, calculate_daily_aggregates, flatten_web_events


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("store_id", StringType()),
    StructField("product_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DecimalType(10, 2)),
    StructField("discount_pct", DecimalType(5, 2)),
    StructField("transaction_date", StringType()),
    StructField("payment_method", StringType()),
])


@pytest.fixture
def sample_transactions(spark):
    data = [
        ("TXN001", "S001", "P001", "C001", 2, Decimal("10.00"), Decimal("5.00"), "2026-02-09", "CARD"),
        ("TXN002", "S001", "P002", "C002", 1, Decimal("25.00"), Decimal("0.00"), "2026-02-09", "CASH"),
        ("TXN003", "S002", "P001", None,   3, Decimal("10.00"), Decimal("10.00"), "2026-02-09", None),
        ("TXN001", "S001", "P001", "C001", 2, Decimal("10.00"), Decimal("5.00"), "2026-02-09", "CARD"),
        (None,     "S001", "P003", "C003", 1, Decimal("15.00"), Decimal("0.00"), "2026-02-09", "CARD"),
        ("TXN005", "S001", "P001", "C001", -1, Decimal("10.00"), Decimal("0.00"), "2026-02-09", "CARD"),
    ]
    return spark.createDataFrame(data, SCHEMA)


class TestCleanTransactions:

    def test_removes_null_transaction_ids(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        assert result.filter("transaction_id IS NULL").count() == 0

    def test_removes_negative_quantities(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        assert result.filter("quantity <= 0").count() == 0

    def test_removes_duplicates(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        assert result.filter("transaction_id = 'TXN001'").count() == 1

    def test_fills_default_payment_method(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        row = result.filter("transaction_id = 'TXN003'").collect()[0]
        assert row["payment_method"] == "UNKNOWN"

    def test_fills_default_discount(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        assert result.filter("discount_pct IS NULL").count() == 0

    def test_preserves_valid_record_count(self, sample_transactions):
        result = clean_transactions(sample_transactions)
        assert result.count() == 3


class TestEnrichTransactions:

    def _make_df(self, spark, data):
        return spark.createDataFrame(data, SCHEMA)

    def test_line_total_with_discount(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",2,Decimal("10.00"),Decimal("10.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert float(row["line_total"]) == 18.00

    def test_line_total_no_discount(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",3,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert float(row["line_total"]) == 30.00

    def test_tax_calculation(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",1,Decimal("100.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert float(row["tax_amount"]) == 8.00

    def test_total_with_tax(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",1,Decimal("100.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert float(row["total_with_tax"]) == 108.00

    def test_date_key_format(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert row["date_key"] == 20260209

    def test_load_timestamp_not_null(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert row["load_timestamp"] is not None

    def test_source_system_is_pos(self, spark):
        df = self._make_df(spark, [("T1","S1","P1","C1",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD")])
        row = enrich_transactions(df).collect()[0]
        assert row["source_system"] == "POS"


class TestDailyAggregates:

    def test_group_count(self, spark):
        data = [
            ("T1","S001","P001","C1",2,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
            ("T2","S001","P001","C2",3,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CASH"),
            ("T3","S002","P001","C1",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
        ]
        df = spark.createDataFrame(data, SCHEMA)
        result = calculate_daily_aggregates(enrich_transactions(df))
        assert result.count() == 2

    def test_quantity_sum(self, spark):
        data = [
            ("T1","S001","P001","C1",2,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
            ("T2","S001","P001","C2",3,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CASH"),
        ]
        df = spark.createDataFrame(data, SCHEMA)
        result = calculate_daily_aggregates(enrich_transactions(df))
        row = result.filter("store_id = 'S001'").collect()[0]
        assert row["total_quantity"] == 5

    def test_revenue_sum(self, spark):
        data = [
            ("T1","S001","P001","C1",2,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
            ("T2","S001","P001","C2",3,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CASH"),
        ]
        df = spark.createDataFrame(data, SCHEMA)
        result = calculate_daily_aggregates(enrich_transactions(df))
        row = result.filter("store_id = 'S001'").collect()[0]
        assert float(row["total_revenue"]) == 50.00

    def test_transaction_count(self, spark):
        data = [
            ("T1","S001","P001","C1",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
            ("T2","S001","P001","C2",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CASH"),
            ("T3","S001","P001","C3",1,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD"),
        ]
        df = spark.createDataFrame(data, SCHEMA)
        result = calculate_daily_aggregates(enrich_transactions(df))
        row = result.collect()[0]
        assert row["transaction_count"] == 3


class TestFlattenWebEvents:

    def test_extracts_user_fields(self, spark):
        from pyspark.sql.types import MapType
        data = [{
            "event_id": "E001",
            "event_type": "click",
            "timestamp": "2026-02-09T10:00:00",
            "user": {"user_id": "U001", "session_id": "S001", "device_type": "mobile"},
            "page": {"url": "http://example.com", "referrer": "google.com"},
            "product": {"product_id": "P001", "category": "electronics"},
            "metadata": {"ip_address": "1.2.3.4", "user_agent": "Mozilla"},
        }]
        df = spark.createDataFrame(data)
        result = flatten_web_events(df)
        row = result.collect()[0]
        assert row["user_id"] == "U001"
        assert row["device_type"] == "mobile"
        assert row["product_category"] == "electronics"

    def test_adds_event_date(self, spark):
        data = [{
            "event_id": "E001",
            "event_type": "view",
            "timestamp": "2026-02-09T14:30:00",
            "user": {"user_id": "U001", "session_id": "S001", "device_type": "desktop"},
            "page": {"url": "http://example.com", "referrer": None},
            "product": {"product_id": "P002", "category": "clothing"},
            "metadata": {"ip_address": "1.2.3.4", "user_agent": "Chrome"},
        }]
        df = spark.createDataFrame(data)
        result = flatten_web_events(df)
        row = result.collect()[0]
        assert str(row["event_date"]) == "2026-02-09"

    def test_adds_event_hour(self, spark):
        data = [{
            "event_id": "E001",
            "event_type": "view",
            "timestamp": "2026-02-09T14:30:00",
            "user": {"user_id": "U001", "session_id": "S001", "device_type": "desktop"},
            "page": {"url": "http://example.com", "referrer": None},
            "product": {"product_id": "P002", "category": "clothing"},
            "metadata": {"ip_address": "1.2.3.4", "user_agent": "Chrome"},
        }]
        df = spark.createDataFrame(data)
        result = flatten_web_events(df)
        row = result.collect()[0]
        assert row["event_hour"] == 14


class TestEdgeCases:

    def test_all_nulls_removed(self, spark):
        data = [
            (None, "S1", "P1", "C1", 1, Decimal("10.00"), Decimal("0.00"), "2026-02-09", "CARD"),
            (None, "S1", "P1", "C1", 1, Decimal("10.00"), Decimal("0.00"), "2026-02-09", "CARD"),
        ]
        df = spark.createDataFrame(data, SCHEMA)
        assert clean_transactions(df).count() == 0

    def test_zero_price_removed(self, spark):
        data = [("T1","S1","P1","C1",1,Decimal("0.00"),Decimal("0.00"),"2026-02-09","CARD")]
        df = spark.createDataFrame(data, SCHEMA)
        assert clean_transactions(df).count() == 0

    def test_zero_quantity_removed(self, spark):
        data = [("T1","S1","P1","C1",0,Decimal("10.00"),Decimal("0.00"),"2026-02-09","CARD")]
        df = spark.createDataFrame(data, SCHEMA)
        assert clean_transactions(df).count() == 0

    def test_hundred_pct_discount(self, spark):
        data = [("T1","S1","P1","C1",2,Decimal("10.00"),Decimal("100.00"),"2026-02-09","CARD")]
        df = spark.createDataFrame(data, SCHEMA)
        row = enrich_transactions(df).collect()[0]
        assert float(row["line_total"]) == 0.00

    def test_empty_dataframe_clean(self, spark):
        df = spark.createDataFrame([], SCHEMA)
        assert clean_transactions(df).count() == 0

    def test_empty_dataframe_enrich(self, spark):
        df = spark.createDataFrame([], SCHEMA)
        assert enrich_transactions(df).count() == 0

    def test_single_record_pipeline(self, spark):
        data = [("T1","S1","P1","C1",1,Decimal("50.00"),Decimal("10.00"),"2026-02-09","CARD")]
        df = spark.createDataFrame(data, SCHEMA)
        cleaned = clean_transactions(df)
        enriched = enrich_transactions(cleaned)
        row = enriched.collect()[0]
        assert float(row["line_total"]) == 45.00
        assert float(row["tax_amount"]) == 3.60
        assert float(row["total_with_tax"]) == 48.60

