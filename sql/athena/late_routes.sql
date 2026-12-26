-- Routes with the most late deliveries, and how late they were on average.
SELECT route_id,
       count(*) AS late_deliveries,
       round(avg(date_diff('hour', CAST(promised_date AS timestamp) + INTERVAL '1' DAY, delivered_at)), 1)
           AS avg_hours_late
FROM fact_delivery
WHERE ship_date >= DATE '2025-03-03'
  AND on_time = false
GROUP BY route_id
ORDER BY late_deliveries DESC, route_id
LIMIT 5;
