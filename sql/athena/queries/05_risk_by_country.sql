-- Share of sellers flagged for review in each country.
SELECT
    country,
    COUNT(*)                                                         AS sellers,
    SUM(CASE WHEN risk_tier IN ('medium', 'high') THEN 1 ELSE 0 END) AS flagged,
    ROUND(AVG(CASE WHEN risk_tier IN ('medium', 'high') THEN 1.0 ELSE 0.0 END), 4) AS flagged_share
FROM seller_identity.gold_seller_risk_features
GROUP BY country
ORDER BY flagged_share DESC;
