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
    SELECT
        uid,
        LEAST(rec_listens, organic_listens, 100)
            AS sample_size
    FROM UserActivity
    WHERE history_listens >= 20
      AND rec_listens >= 20
      AND organic_listens >= 20
),
NumberedListens AS (
    SELECT
        l.uid,
        l.item_id,
        l.is_organic,
        u.sample_size,
        ROW_NUMBER() OVER (
            PARTITION BY l.uid, l.is_organic
            ORDER BY HASH(l.uid, l.item_id, l.timestamp),
                     l.timestamp, l.item_id
        ) AS rn
    FROM v_listens l
    JOIN EligibleUsers u ON l.uid = u.uid
    WHERE l.timestamp >= 7800000
      AND l.is_organic IN (0, 1)
),
UserDiversity AS (
    SELECT
        uid,
        is_organic,
        COUNT(*) AS total_listens,
        COUNT(DISTINCT item_id) AS unique_tracks,
        100.0 * COUNT(DISTINCT item_id)
            / COUNT(*) AS diversity_pct
    FROM NumberedListens
    WHERE rn <= sample_size
    GROUP BY uid, is_organic
)
SELECT
    is_organic,
    COUNT(*) AS users_count,
    SUM(total_listens) AS total_listens,
    SUM(unique_tracks) AS unique_tracks_sum,
    ROUND(AVG(diversity_pct), 2)
        AS avg_diversity_pct
FROM UserDiversity
GROUP BY is_organic
ORDER BY is_organic;