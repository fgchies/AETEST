import sys
from pyspark.sql import functions as F

from config import (
    SILVER_PURCHASE_STATE,
    SILVER_ITEM_STATE,
    SILVER_EXTRA_STATE,
    GOLD_GMV,
)

# prevent duplicate snapshot date
def fail_if_snapshot_exists(run_date_str: str):
    run_date = F.to_date(F.lit(run_date_str))
    exists = (
        spark.table(GOLD_GMV)
             .where(F.col("snapshot_date") == run_date)
             .limit(1)
             .count() > 0
    )
    if exists:
        raise RuntimeError(f"snapshot_date={run_date_str} already exists in {GOLD_GMV}")

def main(run_date_str: str):
    run_date = F.to_date(F.lit(run_date_str))
    fail_if_snapshot_exists(run_date_str)

    purchase_state = spark.table(SILVER_PURCHASE_STATE).where(F.col("snapshot_date") == run_date)
    item_state = spark.table(SILVER_ITEM_STATE).where(F.col("snapshot_date") == run_date)
    extra_state = spark.table(SILVER_EXTRA_STATE).where(F.col("snapshot_date") == run_date)

    # Considering release date as necessary for invoiced
    paid = (
        purchase_state.where(F.col("release_date").isNotNull())
                      .where(F.col("purchase_status") == F.lit("APROVADA"))
    )

    # join item and subsidiary info
    enriched = (
        paid.alias("p")
            .join(
                extra_state.alias("e"),
                (F.col("p.purchase_id") == F.col("e.purchase_id")) &
                (F.col("p.purchase_partition") == F.col("e.purchase_partition")),
                "left",
            )
            .join(
                item_state.alias("i"),
                (F.col("p.prod_item_id") == F.col("i.prod_item_id")) &
                (F.col("p.prod_item_partition") == F.col("i.prod_item_partition")),
                "left",
            )
            .withColumn("subsidiary", F.coalesce(F.col("e.subsidiary"), F.lit("unknown")))
            .withColumn("gmv_date", F.col("p.order_date")) 
            .withColumn("missing_item", F.when(F.col("i.prod_item_id").isNull(), F.lit(1)).otherwise(F.lit(0)))
            .withColumn("missing_subsidiary", F.when(F.col("e.subsidiary").isNull(), F.lit(1)).otherwise(F.lit(0)))
    )

    # use purchase_total_value for GMV
    gmv_daily = (
        enriched.groupBy(F.col("p.snapshot_date").alias("snapshot_date"), "gmv_date", "subsidiary")
                .agg(
                    F.sum(F.col("p.purchase_total_value")).cast("decimal(38,2)").alias("gmv_value"),
                    F.countDistinct(F.col("p.purchase_id")).alias("purchase_cnt"),
                    F.sum("missing_item").cast("bigint").alias("dq_missing_item_cnt"),
                    F.sum("missing_subsidiary").cast("bigint").alias("dq_missing_subsidiary_cnt"),
                )
                .withColumn("updated_at", F.current_timestamp())
    )

    # append daily snapshot
    gmv_daily.write.format("delta").mode("append").saveAsTable(GOLD_GMV)

if __name__ == "__main__":
    main(sys.argv[1])