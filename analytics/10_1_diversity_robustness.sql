-- Проверка устойчивости Diversity
-- Сравнение выборок с ограничениями 50, 100 и 200

WITH SampleSizes AS (
    SELECT 50 AS sample_limit
    UNION ALL
    SELECT 100
    UNION ALL
    SELECT 200
),
UserActivity AS (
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
        rec_listens,
        organic_listens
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
        u.rec_listens,
        u.organic_listens,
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
        s.sample_limit,
        l.uid,
        l.is_organic,
        100.0 * COUNT(DISTINCT l.item_id)
            / COUNT(*) AS diversity_pct
    FROM NumberedListens l
    CROSS JOIN SampleSizes s
    WHERE l.rn <= LEAST(
        l.rec_listens,
        l.organic_listens,
        s.sample_limit
    )
    GROUP BY
        s.sample_limit,
        l.uid,
        l.is_organic
),
Comparison AS (
    SELECT
        sample_limit,
        uid,
        MAX(diversity_pct) FILTER (
            WHERE is_organic = 0
        ) AS rec_diversity,
        MAX(diversity_pct) FILTER (
            WHERE is_organic = 1
        ) AS organic_diversity
    FROM UserDiversity
    GROUP BY sample_limit, uid
    HAVING COUNT(*) = 2
)
SELECT
    sample_limit,
    COUNT(*) AS users_count,
    ROUND(AVG(rec_diversity), 2)
        AS rec_diversity_pct,
    ROUND(AVG(organic_diversity), 2)
        AS organic_diversity_pct,
    ROUND(
        AVG(organic_diversity - rec_diversity),
        2
    ) AS difference,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE organic_diversity > rec_diversity
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS support_pct
FROM Comparison
GROUP BY sample_limit
ORDER BY sample_limit;