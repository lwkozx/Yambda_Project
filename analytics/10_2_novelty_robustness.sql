-- Проверка устойчивости Novelty
-- Исторический период: 20%, 30% и 40%
WITH Periods AS (
    SELECT 20 AS history_pct, 5200000 AS split_time
    UNION ALL
    SELECT 30, 7800000
    UNION ALL
    SELECT 40, 10400000
),
UserActivity AS (
    SELECT
        p.history_pct,
        p.split_time,
        l.uid,
        COUNT(*) FILTER (
            WHERE l.timestamp < p.split_time
        ) AS history_listens,
        COUNT(*) FILTER (
            WHERE l.timestamp >= p.split_time
            AND l.is_organic = 0
        ) AS rec_listens,
        COUNT(*) FILTER (
            WHERE l.timestamp >= p.split_time
            AND l.is_organic = 1
        ) AS organic_listens
    FROM v_listens l
    CROSS JOIN Periods p
    GROUP BY p.history_pct, p.split_time, l.uid
),
EligibleUsers AS (
    SELECT
        history_pct,
        split_time,
        uid
    FROM UserActivity
    WHERE history_listens >= 20
      AND rec_listens >= 20
      AND organic_listens >= 20
),
FirstListens AS (
    SELECT
        uid,
        item_id,
        MIN(timestamp) AS first_time
    FROM v_listens
    GROUP BY uid, item_id
),
MarkedListens AS (
    SELECT
        l.uid,
        l.item_id,
        l.timestamp,
        l.is_organic,
        f.first_time,
        COUNT(*) OVER (
            PARTITION BY l.uid, l.item_id, l.timestamp
        ) AS same_time_count
    FROM v_listens l
    JOIN FirstListens f
        ON l.uid = f.uid
        AND l.item_id = f.item_id
    WHERE l.timestamp >= 5200000
),
UserNovelty AS (
    SELECT
        u.history_pct,
        l.uid,
        l.is_organic,
        COUNT(*) AS total_listens,
        COUNT(*) FILTER (
            WHERE l.timestamp = l.first_time
        ) AS new_listens
    FROM MarkedListens l
    JOIN EligibleUsers u
        ON l.uid = u.uid
    WHERE l.timestamp >= u.split_time
      AND (
          l.timestamp > l.first_time
          OR l.same_time_count = 1
      )
    GROUP BY
        u.history_pct,
        l.uid,
        l.is_organic
),
Comparison AS (
    SELECT
        history_pct,
        uid,
        MAX(100.0 * new_listens / total_listens)
            FILTER (WHERE is_organic = 0)
            AS rec_novelty,
        MAX(100.0 * new_listens / total_listens)
            FILTER (WHERE is_organic = 1)
            AS organic_novelty
    FROM UserNovelty
    WHERE total_listens >= 20
    GROUP BY history_pct, uid
    HAVING COUNT(*) = 2
)
SELECT
    history_pct,
    COUNT(*) AS users_count,
    ROUND(AVG(rec_novelty), 2)
        AS rec_novelty_pct,
    ROUND(AVG(organic_novelty), 2)
        AS organic_novelty_pct,
    ROUND(
        AVG(organic_novelty - rec_novelty),
        2
    ) AS difference,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE organic_novelty > rec_novelty
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS support_pct
FROM Comparison
GROUP BY history_pct
ORDER BY history_pct;