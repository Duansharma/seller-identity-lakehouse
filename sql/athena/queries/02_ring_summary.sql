-- Suspicious rings by type: how many, how big, and how fast they signed up.
SELECT
    ring_reason,
    COUNT(*)                              AS rings,
    SUM(ring_size)                        AS accounts,
    SUM(ring_people)                      AS people,
    MAX(ring_people)                      AS largest_ring,
    ROUND(AVG(ring_signup_span_hours), 1) AS avg_signup_span_hours
FROM seller_identity.gold_fraud_rings
WHERE is_suspicious_ring
GROUP BY ring_reason
ORDER BY rings DESC;
