-- Quais são os 50 maiores produtores em faturamento ($) de 2021?

SELECT
  producer_id,
  SUM(COALESCE(purchase_total_value, 0)) AS faturamento
FROM purchase
WHERE order_date >= DATE '2021-01-01'
  AND order_date <  DATE '2022-01-01'
  AND release_date IS NOT NULL --Considerando que release date null seria pagamento não confirmado e por consequência não faturado
  AND purchase_status = 'APROVADA'
GROUP BY producer_id
ORDER BY faturamento DESC
FETCH FIRST 50 ROWS ONLY;


-- Quais são os 2 produtos que mais faturaram ($) de cada produtor?

WITH product_faturado AS (
  SELECT
    p.producer_id,
    pi.product_id,
    SUM(COALESCE(pi.item_quantity, 0) * COALESCE(pi.purchase_value, 0)) AS faturado --Coalesce para não quebrar em nulos
  FROM purchase p
  JOIN product_item pi
    ON  p.prod_item_id = pi.prod_item_id
    AND p.prod_item_partition = pi.prod_item_partition
    AND p.release_date IS NOT NULL --Seguindo a mesma lógica do release para faturado
    AND p.purchase_status = 'APROVADA'
  GROUP BY p.producer_id, pi.product_id
),
rank AS (
  SELECT
    producer_id,
    product_id,
    faturado,
    DENSE_RANK() OVER ( --Dense Rank para permitir empate no ranking
      PARTITION BY producer_id
      ORDER BY faturado DESC
    ) AS d_rank
  FROM product_faturado
)
SELECT
  producer_id,
  product_id,
  faturado
FROM rank
WHERE d_rank <= 2
ORDER BY producer_id, faturado DESC;