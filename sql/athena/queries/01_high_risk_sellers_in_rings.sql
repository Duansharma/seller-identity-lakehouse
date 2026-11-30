-- High risk sellers that belong to a suspicious fraud ring, biggest rings first.
-- The reviewer queue: who to look at today, and why.
SELECT
    r.seller_id,
    r.risk_score,
    r.risk_reasons,
    f.ring_id,
    f.ring_people,
    f.ring_addresses,
    f.ring_signup_span_hours,
    f.ring_reason
FROM seller_identity.gold_seller_risk_features AS r
JOIN seller_identity.gold_fraud_rings AS f
    ON r.ring_id = f.ring_id
WHERE r.risk_tier = 'high'
  AND f.is_suspicious_ring
ORDER BY f.ring_people DESC, r.risk_score DESC, r.seller_id
LIMIT 100;
