-- Why rows were rejected, by arrival date.
SELECT ingest_date,
       source,
       reason,
       count(*) AS row_count
FROM rejected_rows
CROSS JOIN UNNEST(split(reasons, ',')) AS t (reason)
WHERE ingest_date >= DATE '2025-03-03'
GROUP BY ingest_date, source, reason
ORDER BY ingest_date, source, reason;
