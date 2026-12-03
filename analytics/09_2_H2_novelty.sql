-- H2: Проверка гипотезы о новизне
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
),
Differences AS (
    SELECT
        n.uid,
        MAX(100.0 * new_listens / total_listens)
            FILTER (WHERE is_organic = 1)
        -
        MAX(100.0 * new_listens / total_listens)
            FILTER (WHERE is_organic = 0)
        AS diff
    FROM UserNovelty n
    JOIN PairedUsers p ON n.uid = p.uid
    GROUP BY n.uid
)
SELECT
    COUNT(*) AS users_count,
    ROUND(AVG(diff), 4) AS avg_difference,
    ROUND(MEDIAN(diff), 4) AS median_difference,
    COUNT(*) FILTER (WHERE diff > 0) AS support_h2,
    COUNT(*) FILTER (WHERE diff < 0) AS opposite_h2,
    COUNT(*) FILTER (WHERE diff = 0) AS equal_users,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE diff > 0)
        / NULLIF(COUNT(*), 0), 2
    ) AS support_pct,
    ROUND(STDDEV_SAMP(diff), 6) AS std_deviation,
    ROUND(
        STDDEV_SAMP(diff) / SQRT(NULLIF(COUNT(*), 0)),
        6
    ) AS standard_error,
    ROUND(
        AVG(diff) - 1.96 *
        STDDEV_SAMP(diff) / SQRT(NULLIF(COUNT(*), 0)),
        6
    ) AS ci_lower,
    ROUND(
        AVG(diff) + 1.96 *
        STDDEV_SAMP(diff) / SQRT(NULLIF(COUNT(*), 0)),
        6
    ) AS ci_upper
FROM Differences;