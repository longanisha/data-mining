-- Drill from category group to category code to product for a selected day.
SELECT g.group_name, c.category_code, p.product_id,
       count(*) AS event_count,
       count(*) FILTER (WHERE t.event_type = 'purchase') AS purchase_events,
       grouping(g.group_name, c.category_code, p.product_id) AS grouping_level
FROM fact_event f
JOIN dim_product p USING (product_key)
JOIN dim_category c USING (category_key)
JOIN dim_category_group g USING (group_key)
JOIN dim_event_type t USING (event_type_key)
WHERE f.event_date = DATE '2019-11-17'
GROUP BY GROUPING SETS (
    (g.group_name),
    (g.group_name, c.category_code),
    (g.group_name, c.category_code, p.product_id)
)
ORDER BY g.group_name, c.category_code, p.product_id;
