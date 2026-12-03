SELECT *
FROM v_listens
LIMIT 10;

DESCRIBE v_listens;
DESCRIBE user_item_first_listen;
DESCRIBE user_source_history;
DESCRIBE item_embeddings;

SELECT
    COUNT(*) AS total_listens,
    COUNT(DISTINCT uid) AS total_users,
    COUNT(DISTINCT item_id) AS total_tracks,
    MIN(timestamp) AS min_time,
    MAX(timestamp) AS max_time
FROM v_listens;


SELECT
    is_organic,
    COUNT(*) AS total_listens,
    ROUND(
        100.0 * COUNT(*) /
        SUM(COUNT(*)) OVER (), 2
    ) AS share_pct
FROM v_listens
GROUP BY is_organic;












