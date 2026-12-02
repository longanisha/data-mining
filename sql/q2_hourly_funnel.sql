-- Cohort is visits starting on November 17, 2019 (peak multi-month e-commerce day).
SELECT hour(s.start_ts) AS start_hour, g.group_name,
       count(DISTINCT f.session_key) AS observed_visits,
       count(DISTINCT f.session_key) FILTER (WHERE t.event_type = 'cart') AS cart_visits,
       count(DISTINCT f.session_key) FILTER (WHERE t.event_type = 'purchase') AS purchase_visits
FROM fact_event f
JOIN dim_session s USING (session_key)
JOIN dim_product p USING (product_key)
JOIN dim_category c USING (category_key)
JOIN dim_category_group g USING (group_key)
JOIN dim_event_type t USING (event_type_key)
WHERE f.event_date >= DATE '2019-11-17' AND f.event_date < DATE '2019-11-19'
  AND s.start_ts >= TIMESTAMP '2019-11-17' AND s.start_ts < TIMESTAMP '2019-11-18'
GROUP BY 1, 2
ORDER BY 1, 2;
