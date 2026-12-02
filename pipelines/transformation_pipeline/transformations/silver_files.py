from pyspark import pipelines as dp
from pyspark.sql.functions import col

from utilities.helpers import bronze_table

PRODUCTS_RULES = {
    "retail_above_cost": "retail_price > cost_price",
}


@dp.view
def products_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_products_valid"))
        .withColumn("launch_date", col("launch_date").cast("date"))   
    )


dp.create_streaming_table(
    name="silver_products",
    comment="Products, current state only. Upserted by product_id, latest file wins.",
    expect_all=PRODUCTS_RULES,
    schema="""
        product_id STRING NOT NULL,
        sku STRING,
        product_name STRING,
        brand STRING,
        category_id STRING,
        gender_target STRING,
        size_uk DOUBLE,
        colour STRING,
        material STRING,
        cost_price DOUBLE,
        retail_price DOUBLE,
        is_active BOOLEAN,
        launch_date DATE,
        CONSTRAINT pk_silver_products PRIMARY KEY (product_id)
    """,
)

dp.create_auto_cdc_flow(
    target="silver_products",
    source="products_change_feed",                      
    keys=["product_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,             
    except_column_list=["_ingested_at", "_source_file", "is_quarantined"],
)