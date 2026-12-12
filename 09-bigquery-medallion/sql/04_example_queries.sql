-- =====================================================================
-- Example analytics on the star schema (partition-filtered throughout).
-- Replace YOUR_GCP_PROJECT_ID.
-- =====================================================================

-- Q1: denial rate and paid ratio by payer, trailing 6 months of data
SELECT
  p.payer_name,
  p.payer_segment,
  COUNT(*)                                   AS claims,
  COUNTIF(f.is_denied)                       AS denied,
  SAFE_DIVIDE(COUNTIF(f.is_denied), COUNT(*)) AS denial_rate,
  SUM(f.billed_amount)                       AS billed,
  SUM(f.paid_amount)                         AS paid,
  SAFE_DIVIDE(SUM(f.paid_amount), SUM(f.billed_amount)) AS paid_ratio
FROM `YOUR_GCP_PROJECT_ID.marts.fct_claims` f
JOIN `YOUR_GCP_PROJECT_ID.marts.dim_payer` p
  ON f.payer_key = p.payer_key
WHERE f.service_date BETWEEN DATE '2025-07-01' AND DATE '2025-12-31'
GROUP BY p.payer_name, p.payer_segment
ORDER BY denial_rate DESC;

-- Q2: slowest submitters — average days from service to submission
SELECT
  pr.specialty,
  COUNT(*)              AS claims,
  ROUND(AVG(f.days_to_submit), 1) AS avg_days_to_submit
FROM `YOUR_GCP_PROJECT_ID.marts.fct_claims` f
JOIN `YOUR_GCP_PROJECT_ID.marts.dim_provider` pr
  ON f.provider_key = pr.provider_key AND pr.is_current
WHERE f.service_date >= DATE '2025-01-01'
GROUP BY pr.specialty
ORDER BY avg_days_to_submit DESC;

-- Q3: monthly trend from the pre-aggregated daily mart (cheap BI query)
SELECT
  DATE_TRUNC(service_date, MONTH) AS month,
  SUM(encounters)                 AS encounters,
  SUM(paid_amount)                AS paid
FROM `YOUR_GCP_PROJECT_ID.marts.fct_encounters_daily`
WHERE service_date >= DATE '2025-01-01'
GROUP BY month
ORDER BY month;
