 -- GMV diário por subsidiária 
WITH last_snapshot AS (
  SELECT MAX(snapshot_date) AS snapshot_date
  FROM gold.gmv_daily_by_subsidiary_snapshot
)
SELECT
  gmv_date,
  subsidiary,
  gmv_value
FROM gold.gmv_daily_by_subsidiary_snapshot
WHERE snapshot_date = (SELECT snapshot_date FROM last_snapshot)
ORDER BY gmv_date, subsidiary;

-- Time travel - Ajustar DATE conforme necessidade
SELECT
  gmv_date,
  subsidiary,
  gmv_value
FROM gold.gmv_daily_by_subsidiary_snapshot
WHERE snapshot_date = DATE '2023-03-31'
ORDER BY gmv_date, subsidiary;

--Ambas podem ser VIEWS para facilitar a consulta do usuário final