WITH status_counts AS (
  SELECT
    count(*) FILTER (WHERE status = 'pending')::bigint AS pending,
    count(*) FILTER (WHERE status = 'delivered')::bigint AS delivered,
    count(*) FILTER (WHERE status = 'dead')::bigint AS dead
  FROM deliveries
),
delivery_metrics AS (
  SELECT
    avg(d.attempt_count) FILTER (WHERE d.status = 'delivered') AS average_attempts_per_delivered,
    percentile_cont(0.95) WITHIN GROUP (
      ORDER BY extract(epoch FROM (last_attempt.attempted_at - e.created_at))
    ) FILTER (WHERE d.status = 'delivered') AS p95_time_to_delivery_seconds
  FROM deliveries d
  JOIN events e ON e.id = d.event_id
  LEFT JOIN LATERAL (
    SELECT max(attempted_at) AS attempted_at
    FROM delivery_attempts
    WHERE delivery_id = d.id
  ) AS last_attempt ON true
)
SELECT
  status_counts.pending,
  status_counts.delivered,
  status_counts.dead,
  coalesce(
    status_counts.delivered::numeric /
      nullif(status_counts.delivered + status_counts.dead, 0),
    0
  ) AS success_rate,
  delivery_metrics.average_attempts_per_delivered,
  delivery_metrics.p95_time_to_delivery_seconds
FROM status_counts
CROSS JOIN delivery_metrics;
