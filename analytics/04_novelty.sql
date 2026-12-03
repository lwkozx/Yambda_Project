SELECT
    uid,
    item_id,
    MIN(timestamp) AS first_listen_time
FROM v_listens
GROUP BY uid, item_id
LIMIT 20;

WITH UserActivity AS (
    SELECT
        uid,
        COUNT(*) FILTER (
            WHERE timestamp < 7800000
        ) AS history_listens,
        COUNT(*) FILTER (
            WHERE timestamp >= 7800000
            AND is_organic = 0
        ) AS rec_listens,
        COUNT(*) FILTER (
            WHERE timestamp >= 7800000
            AND is_organic = 1
        ) AS organic_listens
    FROM v_listens
    GROUP BY uid
),
EligibleUsers AS (
    SELECT uid
    FROM UserActivity
    WHERE history_listens >= 20
      AND rec_listens >= 20
      AND organic_listens >= 20
),
FirstListens AS (
    SELECT
        l.uid,
        l.item_id,
        MIN(l.timestamp) AS first_time
    FROM v_listens l
    JOIN EligibleUsers u ON l.uid = u.uid
    GROUP BY l.uid, l.item_id
),
MarkedListens AS (
    SELECT
        l.uid,
        l.is_organic,
        l.timestamp,
        f.first_time,
        COUNT(*) OVER (
            PARTITION BY l.uid, l.item_id, l.timestamp
        ) AS same_time_count
    FROM v_listens l
    JOIN FirstListens f
        ON l.uid = f.uid
        AND l.item_id = f.item_id
    WHERE l.timestamp >= 7800000
),
UserNovelty AS (
    SELECT
        uid,
        is_organic,
        COUNT(*) AS total_listens,
        COUNT(*) FILTER (
            WHERE timestamp = first_time
        ) AS new_listens
    FROM MarkedListens
    WHERE timestamp > first_time
       OR same_time_count = 1
    GROUP BY uid, is_organic
),
PairedUsers AS (
    SELECT uid
    FROM UserNovelty
    WHERE total_listens >= 20
    GROUP BY uid
    HAVING COUNT(*) = 2
)
SELECT
    n.is_organic,
    COUNT(*) AS users_count,
    SUM(total_listens) AS total_listens,
    SUM(new_listens) AS new_listens,
    ROUND(
        AVG(100.0 * new_listens / total_listens),
        2
    ) AS avg_novelty_pct
FROM UserNovelty n
JOIN PairedUsers p ON n.uid = p.uid
GROUP BY n.is_organic
ORDER BY n.is_organic;