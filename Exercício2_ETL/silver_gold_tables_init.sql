CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS silver.purchase_state_daily (
  snapshot_date DATE,
  purchase_id BIGINT,
  purchase_partition BIGINT,
  prod_item_id BIGINT,
  prod_item_partition BIGINT,
  order_date DATE,
  release_date DATE,
  producer_id BIGINT,
  purchase_total_value DECIMAL(38,2),
  purchase_status STRING,
  transaction_datetime TIMESTAMP,
  transaction_date DATE
)
USING DELTA
PARTITIONED BY (snapshot_date);

CREATE TABLE IF NOT EXISTS silver.product_item_state_daily (
  snapshot_date DATE,
  prod_item_id BIGINT,
  prod_item_partition BIGINT,
  product_id BIGINT,
  item_quantity INT,
  purchase_value DECIMAL(38,2),
  transaction_datetime TIMESTAMP,
  transaction_date DATE
)
USING DELTA
PARTITIONED BY (snapshot_date);

CREATE TABLE IF NOT EXISTS silver.purchase_extra_info_state_daily (
  snapshot_date DATE,
  purchase_id BIGINT,
  purchase_partition BIGINT,
  subsidiary STRING,
  transaction_datetime TIMESTAMP,
  transaction_date DATE
)
USING DELTA
PARTITIONED BY (snapshot_date);

CREATE TABLE IF NOT EXISTS gold.gmv_daily_by_subsidiary_snapshot (
  snapshot_date DATE,
  gmv_date DATE,
  subsidiary STRING,
  gmv_value DECIMAL(38,2),
  purchase_cnt BIGINT,
  dq_missing_item_cnt BIGINT,
  dq_missing_subsidiary_cnt BIGINT,
  updated_at TIMESTAMP
)
USING DELTA
PARTITIONED BY (snapshot_date);