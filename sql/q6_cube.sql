-- Cube across calendar year, month, and category group (including grand totals).
SELECT d.year, d.month, g.group_name,
       count(*) AS event_count,
       count(*) FILTER (WHERE t.event_type = 'purchase') AS purchase_events,
       grouping(d.year, d.month, g.group_name) AS grouping_level
FROM fact_event f
JOIN dim_date d USING (date_key)
JOIN dim_product p USING (product_key)
JOIN dim_category c USING (category_key)
JOIN dim_category_group g USING (group_key)
JOIN dim_event_type t USING (event_type_key)
WHERE f.event_date >= DATE '2019-10-01' AND f.event_date < DATE '2019-12-01'
GROUP BY CUBE (d.year, d.month, g.group_name)
ORDER BY grouping_level, d.year, d.month, g.group_name;
