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
)
SELECT
    COUNT(*) AS total_users,
    COUNT(*) FILTER (
        WHERE history_listens >= 20
        AND rec_listens >= 20
        AND organic_listens >= 20
    ) AS eligible_users
FROM UserActivity;