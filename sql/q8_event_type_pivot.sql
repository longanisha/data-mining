-- Pivot event types into measures for each day and category group.
SELECT f.event_date, g.group_name,
       count(*) FILTER (WHERE t.event_type = 'view') AS view_events,
       count(*) FILTER (WHERE t.event_type = 'cart') AS cart_events,
       count(*) FILTER (WHERE t.event_type = 'purchase') AS purchase_events,
       count(*) FILTER (WHERE t.event_type = 'remove_from_cart') AS remove_events
FROM fact_event f
JOIN dim_product p USING (product_key)
JOIN dim_category c USING (category_key)
JOIN dim_category_group g USING (group_key)
JOIN dim_event_type t USING (event_type_key)
WHERE f.event_date >= DATE '2019-11-17' AND f.event_date < DATE '2019-11-19'
GROUP BY f.event_date, g.group_name
ORDER BY f.event_date, g.group_name;
