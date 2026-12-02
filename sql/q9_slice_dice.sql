-- Dice to a two-day period and selected event types, then slice by category group.
SELECT d.iso_week, g.group_name,
       count(*) AS selected_events,
       count(*) FILTER (WHERE t.event_type = 'purchase') AS purchases
FROM fact_event f
JOIN dim_date d USING (date_key)
JOIN dim_product p USING (product_key)
JOIN dim_category c USING (category_key)
JOIN dim_category_group g USING (group_key)
JOIN dim_event_type t USING (event_type_key)
WHERE f.event_date >= DATE '2019-11-17' AND f.event_date < DATE '2019-11-19'
  AND t.event_type IN ('view', 'purchase')
  AND g.group_name IN (
      SELECT DISTINCT g2.group_name
      FROM dim_category_group g2
      JOIN dim_category c2 USING (group_key)
      WHERE c2.category_code <> 'Unknown'
      ORDER BY g2.group_name
      LIMIT 5
  )
GROUP BY d.iso_week, g.group_name
ORDER BY d.iso_week, g.group_name;
