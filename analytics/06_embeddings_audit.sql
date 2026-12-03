DESCRIBE item_embeddings;

SELECT *
FROM item_embeddings
LIMIT 3;

WITH Tracks AS (
    SELECT DISTINCT item_id
    FROM v_listens
)
SELECT
    COUNT(*) AS total_tracks,
    COUNT(DISTINCT e.item_id) AS tracks_with_embeddings,
    COUNT(*) FILTER (
        WHERE e.item_id IS NULL
    ) AS tracks_without_embeddings,
    ROUND(
        100.0 * COUNT(DISTINCT e.item_id) / COUNT(*),
        2
    ) AS coverage_pct
FROM Tracks t
LEFT JOIN item_embeddings e
    ON t.item_id = e.item_id;







SELECT
    ARRAY_LENGTH(normalized_embed) AS vector_size,
    COUNT(*) AS tracks_count
FROM item_embeddings
GROUP BY vector_size;





SELECT
    COUNT(*) AS total_embeddings,
    COUNT(*) - COUNT(DISTINCT item_id)
        AS duplicate_ids,
    COUNT(*) FILTER (
        WHERE normalized_embed IS NULL
    ) AS missing_vectors,
    COUNT(*) FILTER (
        WHERE ARRAY_LENGTH(normalized_embed) <> 128
    ) AS wrong_size,
    COUNT(*) FILTER (
        WHERE ARRAY_LENGTH(
            LIST_FILTER(
                normalized_embed,
                lambda x: x IS NULL OR NOT ISFINITE(x)
            )
        ) > 0
    ) AS invalid_vectors,
    COUNT(*) FILTER (
        WHERE LIST_INNER_PRODUCT(
            normalized_embed, normalized_embed
        ) = 0
    ) AS zero_vectors
FROM item_embeddings;


SELECT
    l.is_organic,
    COUNT(*) AS total_listens,
    COUNT(e.item_id) AS covered_listens,
    ROUND(
        100.0 * COUNT(e.item_id) / COUNT(*),
        2
    ) AS coverage_pct
FROM v_listens l
LEFT JOIN item_embeddings e
    ON l.item_id = e.item_id
WHERE l.timestamp >= 7800000
GROUP BY l.is_organic
ORDER BY l.is_organic;

