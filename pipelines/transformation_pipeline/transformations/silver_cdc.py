from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

from utilities.helpers import bronze_table

# ---------------------------------------------------------------------------
# orders — SCD Type 2, report-only business rules
# ---------------------------------------------------------------------------

ORDERS_RULES = {
    "valid_order_status": "order_status IN ('pending','confirmed','shipped','delivered','cancelled','returned')",
    "discount_consistency": "(discount_code IS NULL AND discount_amount IS NULL) "
    "OR (discount_code IS NOT NULL AND discount_amount IS NOT NULL AND discount_amount > 0)",
}

# view that reads bronze table and cleans it 

@dp.view
def orders_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_orders_valid"))
            .filter(col("after").isNotNull())
            .select("after.*","op", "ts_ms")
            .withColumn("order_date", col("order_date").cast("timestamp"))
            .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )

# Set the target table
dp.create_streaming_table(
    name = "silver_orders",
    comment = "Orders, SCD Type 2: full history of status changes.",
    expect_all = ORDERS_RULES
)

dp.create_auto_cdc_flow(
    target = "silver_orders",
    source = "orders_change_feed",
    keys = ["order_id"],
    sequence_by = "ts_ms",
    stored_as_scd_type = 2,
    ignore_null_updates = True,
    except_column_list = ["op"]
)
'''---------------  Customers ------------------'''
CUSTOMERS_RULES = {
    "valid_loyalty_tier": "loyalty_tier IN ('bronze','silver','gold','platinum')",
    "registration_not_future": "registration_date <= current_timestamp()",
    "customer_min_age":"months_between(current_date(), date_of_birth) >= 18 * 12"
}

@dp.view
def customers_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_customers_valid"))
            .filter(col("after").isNotNull())
            .select("after.*", "op", "ts_ms")
            .withColumn("date_of_birth", col("date_of_birth").cast("date"))
            .withColumn("registration_date", col("registration_date").cast("timestamp"))
            .withColumn("updated_at", col("updated_at").cast("timestamp"))
            .withColumn("is_active", col("is_active").cast("boolean"))
    )

dp.create_streaming_table(
    name = "silver_customers",
    comment = "history of profile and loyalty-tier changes.",
    expect_all = CUSTOMERS_RULES
)

dp.create_auto_cdc_flow(
    target = "silver_customers",
    source = "customers_change_feed",
    keys = ["customer_id"],
    sequence_by = "ts_ms",
    stored_as_scd_type = 2,
    ignore_null_updates = True,
    except_column_list = ["op"]
)
'''----------------Order Items-------------------'''
ORDER_ITEMS_RULES = {
    "return_has_reason": "NOT (return_requested = true AND return_reason IS NULL)",
    "line_total_matches": "ABS(line_total - (quantity * unit_price)) < 0.01",
}

@dp.view
def order_items_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_order_items_valid"))
            .filter(col("after").isNotNull())
            .select("after.*", "op", "ts_ms")
    )

dp.create_streaming_table(
    name = "silver_order_items_all",
    comment = "All the order items, unfiltered",
    expect_all = ORDER_ITEMS_RULES
)

dp.create_auto_cdc_flow(
    target = "silver_order_items_all",
    source = "order_items_change_feed",
    keys = ["order_item_id"],
    sequence_by = "ts_ms",
    stored_as_scd_type = 1,
    except_column_list = ["op"]
)

@dp.table(private=True)
def silver_order_items_quality_check():
    return (
        spark.readStream.table("silver_order_items_all")
        .withColumn("line_total_matches", expr(ORDER_ITEMS_RULES["line_total_matches"]))
        .withColumn("is_quarantined", expr(f"NOT ({ORDER_ITEMS_RULES['line_total_matches']})"))
    )

@dp.table(
    name = "silver_order_items",
    comment = "Order items, current state, line total verified. Gold reads this")
def silver_order_items():
    return(
        spark.read.table("silver_order_items_quality_check")
        .filter("is_quarantined = false")
        .drop("line_total_matches", "is_quarantined")
    )

@dp.table(
    name = "silver_order_items_quarantine",
    comment = "Order items where line_total != quantity * unit_price."
)
def silver_order_items_quarantine():
    return(
        spark.read.table("silver_order_items_quality_check")
        .filter("is_quarantined = true")
        .drop("line_total_matches", "is_quarantined")
    )