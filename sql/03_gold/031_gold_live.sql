USE CATALOG IDENTIFIER(:catalog);

CREATE OR REPLACE VIEW gold.fact_live_news AS
WITH base AS (
  SELECT e.hk_article, l.hk_security, e.published_utc, e.available_utc, e.session_type,
         e.sentiment_score, e.sentiment_label, e.category, e.cluster_size,
         e.load_ts AS scored_utc, e.model_version AS sentiment_model_version,
         a.headline, left(a.summary, 500) AS summary, a.url, a.source_name
  FROM business_vault.bv_article_enriched e
  JOIN vault.link_article_security l USING (hk_article)
  JOIN vault.v_article_latest a USING (hk_article)
  WHERE e.is_first AND a.headline NOT LIKE 'TEST-%'
),
car60 AS (
  SELECT hk_article, hk_security,
         max(CASE WHEN window_end_min = 60 THEN car END) AS car,
         max(CASE WHEN window_end_min = 60 THEN p_value END) AS p_value,
         max(load_ts) AS computed_utc
  FROM business_vault.bv_event_car
  WHERE model_version = (SELECT max(model_version) FROM business_vault.bv_event_car)
  GROUP BY hk_article, hk_security
)
SELECT b.*, s.symbol, s.name AS security_name, s.sector,
       c.car, c.p_value, c.computed_utc,
       CASE
         WHEN c.car IS NOT NULL THEN 'calculé'
         WHEN b.session_type = 'pendant'
              AND dayofweek(to_date(from_utc_timestamp(b.published_utc, 'America/New_York'))) BETWEEN 2 AND 6
              AND hour(from_utc_timestamp(b.published_utc, 'America/New_York')) * 60
                  + minute(from_utc_timestamp(b.published_utc, 'America/New_York')) BETWEEN 570 AND 900
           THEN 'en attente'
         WHEN b.session_type = 'pendant' THEN 'fin de séance'
         ELSE 'hors séance'
       END AS impact_status
FROM base b
LEFT JOIN gold.dim_security s USING (hk_security)
LEFT JOIN car60 c USING (hk_article, hk_security)
WHERE b.published_utc >= (SELECT max(published_utc) FROM base) - INTERVAL 2 DAYS;

-- Nouvelles de seance sans prediction : memes variables que v_training_set.
CREATE OR REPLACE VIEW gold.v_scoring_set AS
WITH base AS (
  SELECT e.hk_article, l.hk_security, e.published_utc,
         CASE WHEN lower(a.source_name) = 'benzinga' THEN 'Benzinga'
              ELSE a.source_name END AS source,
         e.sentiment_label, e.sentiment_score, e.category,
         e.session_type, e.is_first, e.cluster_size
  FROM business_vault.bv_article_enriched e
  JOIN vault.link_article_security l USING (hk_article)
  JOIN vault.v_article_latest a USING (hk_article)
  WHERE e.is_first AND e.session_type = 'pendant'
    AND a.headline NOT LIKE 'TEST-%'
    AND e.published_utc >= (
      SELECT max(published_utc) FROM business_vault.bv_article_enriched
    ) - INTERVAL 3 DAYS
),
bar_lag AS (
  SELECT hk_security, bar_ts, close,
         lag(bar_ts) OVER (PARTITION BY hk_security ORDER BY bar_ts) AS prev_ts,
         lag(close) OVER (PARTITION BY hk_security ORDER BY bar_ts) AS prev_close
  FROM gold.fact_bar_1m
  WHERE close > 0
    AND bar_ts >= (SELECT min(published_utc) FROM base) - INTERVAL 1 DAY
),
bar_returns AS (
  SELECT hk_security, bar_ts,
         CASE WHEN prev_ts = bar_ts - INTERVAL 1 MINUTE AND prev_close > 0
              THEN ln(close / prev_close) END AS log_return
  FROM bar_lag
),
ticker_counts AS (
  SELECT hk_article, count(DISTINCT hk_security) AS n_tickers
  FROM vault.link_article_security
  GROUP BY hk_article
),
pre_volatility AS (
  SELECT f.hk_article, f.hk_security,
         stddev_samp(r.log_return) AS pre_vol_15m,
         count(r.log_return) AS n_pre_returns
  FROM base f
  LEFT JOIN bar_returns r
    ON r.hk_security = f.hk_security
   AND r.bar_ts >= date_trunc('minute', f.published_utc) - INTERVAL 15 MINUTES
   AND r.bar_ts < date_trunc('minute', f.published_utc)
  GROUP BY f.hk_article, f.hk_security
)
SELECT f.hk_article, f.hk_security, f.published_utc, f.source,
       f.sentiment_label, f.sentiment_score, f.category, f.session_type,
       f.is_first, f.cluster_size,
       coalesce(tc.n_tickers, 1) AS n_tickers,
       v.pre_vol_15m, v.n_pre_returns
FROM base f
LEFT JOIN ticker_counts tc ON tc.hk_article = f.hk_article
LEFT JOIN pre_volatility v
  ON v.hk_article = f.hk_article AND v.hk_security = f.hk_security
WHERE NOT EXISTS (
  SELECT 1 FROM gold.model_predictions p
  WHERE p.hk_article = f.hk_article AND p.hk_security = f.hk_security
);

-- Fil en direct avec la derniere reaction predite par evenement.
CREATE OR REPLACE VIEW gold.fact_live_feed AS
SELECT n.*,
       p.predicted_magnitude,
       p.predicted_proba_high,
       p.model_name AS prediction_model_name,
       p.model_version AS prediction_model_version,
       p.scored_utc AS prediction_scored_utc
FROM gold.fact_live_news n
LEFT JOIN (
  SELECT * FROM (
    SELECT *, row_number() OVER (
             PARTITION BY hk_article, hk_security
             ORDER BY scored_utc DESC) AS rn
    FROM gold.model_predictions
  ) WHERE rn = 1
) p
  ON p.hk_article = n.hk_article AND p.hk_security = n.hk_security;
