SELECT
    MIN(timestamp) AS start_time,
    MAX(timestamp) AS end_time,
    MAX(timestamp) - MIN(timestamp) AS duration,
    FLOOR(
        MIN(timestamp) +
        (MAX(timestamp) - MIN(timestamp)) * 0.3
    ) AS split_time
FROM v_listens;

SELECT
    CASE
        WHEN timestamp < 7800000
        THEN 'History'
        ELSE 'Research'
    END AS period,
    COUNT(*) AS total_listens,
    COUNT(DISTINCT uid) AS total_users,
    COUNT(DISTINCT item_id) AS unique_tracks
FROM v_listens
GROUP BY period;