-- People with more than one seller account, and how their names vary.
-- Several spellings for one person is the near duplicate identity pattern.
SELECT
    entity_id,
    COUNT(*)                                             AS accounts,
    array_join(array_sort(array_agg(seller_id)), ', ')   AS seller_ids,
    MAX(match_evidence)                                  AS match_evidence,
    MAX(matched_on)                                      AS matched_on
FROM seller_identity.silver_seller_entities
WHERE accounts_per_entity > 1
GROUP BY entity_id
ORDER BY accounts DESC, entity_id
LIMIT 100;
