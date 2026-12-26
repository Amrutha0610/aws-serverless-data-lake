-- On-time performance by destination depot. The date filter limits the data that Athena reads.
SELECT d.name AS depot,
       d.region,
       sum(p.shipments) AS shipments,
       sum(p.delivered) AS delivered,
       CAST(100.0 * sum(p.delivered_on_time) / nullif(sum(p.delivered), 0) AS decimal(4, 1))
           AS on_time_pct,
       sum(p.failed_attempts) AS failed_attempts
FROM depot_daily p
JOIN dim_depot d ON d.depot_id = p.destination_depot
WHERE p.ship_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-05'
GROUP BY d.name, d.region
ORDER BY on_time_pct, depot;
