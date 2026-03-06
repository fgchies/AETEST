import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config import (
    BRONZE_PURCHASE,
    BRONZE_PRODUCT_ITEM,
    BRONZE_PURCHASE_EXTRA_INFO,
    SILVER_PURCHASE_STATE,
    SILVER_ITEM_STATE,
    SILVER_EXTRA_STATE,
)


# latest state per key
def get_latest_asof(df, keys, asof_date):
    df_upto = df.where(F.col("transaction_date") <= asof_date)

    w_latest = Window.partitionBy(*keys).orderBy(
        F.col("transaction_datetime").desc(),
        F.col("transaction_date").desc(),
    )

    return (
        df_upto.withColumn("row_num", F.row_number().over(w_latest))
              .where(F.col("row_num") == 1)
              .drop("row_num")
    )


# prevent duplicate snapshot date
def fail_if_snapshot_exists(table_name, run_date_str):
    run_date = F.to_date(F.lit(run_date_str))
    exists = (
        spark.table(table_name)
             .where(F.col("snapshot_date") == run_date)
             .limit(1)
             .count() > 0
    )
    if exists:
        raise RuntimeError(f"snapshot_date={run_date_str} already exists in {table_name}")


def main(run_date_str):

    run_date = F.to_date(F.lit(run_date_str))

    # prevent overwriting snapshots
    fail_if_snapshot_exists(SILVER_PURCHASE_STATE, run_date_str)

    purchase_src = spark.table(BRONZE_PURCHASE)
    item_src = spark.table(BRONZE_PRODUCT_ITEM)
    extra_src = spark.table(BRONZE_PURCHASE_EXTRA_INFO)

    purchase_state = get_latest_asof(purchase_src, ["purchase_id"], run_date).select(
        run_date.alias("snapshot_date"),
        "purchase_id",
        "purchase_partition",
        "prod_item_id",
        "prod_item_partition",
        "order_date",
        "release_date",
        "producer_id",
        F.col("purchase_total_value").cast("decimal(38,2)").alias("purchase_total_value"),
        "purchase_status",
        "transaction_datetime",
        "transaction_date",
    )

    item_state = get_latest_asof(item_src, ["prod_item_id", "prod_item_partition"], run_date).select(
        run_date.alias("snapshot_date"),
        "prod_item_id",
        "prod_item_partition",
        "product_id",
        "item_quantity",
        F.col("purchase_value").cast("decimal(38,2)").alias("purchase_value"),
        "transaction_datetime",
        "transaction_date",
    )

    extra_state = get_latest_asof(extra_src, ["purchase_id", "purchase_partition"], run_date).select(
        run_date.alias("snapshot_date"),
        "purchase_id",
        "purchase_partition",
        "subsidiary",
        "transaction_datetime",
        "transaction_date",
    )

    # write snapshot
    purchase_state.write.format("delta").mode("append").saveAsTable(SILVER_PURCHASE_STATE)
    item_state.write.format("delta").mode("append").saveAsTable(SILVER_ITEM_STATE)
    extra_state.write.format("delta").mode("append").saveAsTable(SILVER_EXTRA_STATE)


if __name__ == "__main__":
    main(sys.argv[1])