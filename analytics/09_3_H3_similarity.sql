-- H3: Проверка гипотезы о сходстве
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
ValidEmbeddings AS (
    SELECT
        item_id,
        CAST(normalized_embed AS DOUBLE[]) AS embed
    FROM item_embeddings
    WHERE normalized_embed IS NOT NULL
      AND ARRAY_LENGTH(normalized_embed) = 128
      AND ARRAY_LENGTH(LIST_FILTER(
          normalized_embed,
          lambda x: x IS NULL OR NOT ISFINITE(x)
      )) = 0
      AND LIST_INNER_PRODUCT(
          normalized_embed, normalized_embed
      ) > 0
),
FirstTracks AS (
    SELECT
        l.uid,
        l.item_id,
        MIN(l.timestamp) AS first_time
    FROM v_listens l
    JOIN EligibleUsers u ON l.uid = u.uid
    GROUP BY l.uid, l.item_id
),
HistorySample AS (
    SELECT f.uid, f.item_id
    FROM FirstTracks f
    JOIN ValidEmbeddings e
        ON f.item_id = e.item_id
    WHERE f.first_time < 7800000
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY f.uid
        ORDER BY HASH(f.item_id), f.item_id
    ) <= 100
),
HistoryUsers AS (
    SELECT uid
    FROM HistorySample
    GROUP BY uid
    HAVING COUNT(*) >= 20
),
Coordinates AS (
    SELECT
        h.uid,
        UNNEST(e.embed) AS value,
        GENERATE_SUBSCRIPTS(
            e.embed, 1
        ) AS coordinate
    FROM HistorySample h
    JOIN HistoryUsers u ON h.uid = u.uid
    JOIN ValidEmbeddings e
        ON h.item_id = e.item_id
),
AverageCoordinates AS (
    SELECT
        uid,
        coordinate,
        AVG(value) AS avg_value
    FROM Coordinates
    GROUP BY uid, coordinate
),
UserProfiles AS (
    SELECT
        uid,
        LIST(avg_value ORDER BY coordinate)
            AS profile
    FROM AverageCoordinates
    GROUP BY uid
),
NewTracks AS (
    SELECT
        f.uid,
        f.item_id,
        MIN(l.is_organic) AS is_organic
    FROM FirstTracks f
    JOIN v_listens l
        ON f.uid = l.uid
        AND f.item_id = l.item_id
        AND f.first_time = l.timestamp
    WHERE f.first_time >= 7800000
    GROUP BY f.uid, f.item_id
    HAVING COUNT(*) = 1
),
NewSample AS (
    SELECT n.*
    FROM NewTracks n
    JOIN ValidEmbeddings e
        ON n.item_id = e.item_id
    JOIN UserProfiles p ON n.uid = p.uid
    WHERE n.is_organic IN (0, 1)
      AND LIST_INNER_PRODUCT(
          p.profile, p.profile
      ) > 0.000000000001
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY n.uid, n.is_organic
        ORDER BY HASH(n.item_id), n.item_id
    ) <= 100
),
SimilarityScores AS (
    SELECT
        n.uid,
        n.is_organic,
        LIST_COSINE_SIMILARITY(
            e.embed, p.profile
        ) AS similarity
    FROM NewSample n
    JOIN ValidEmbeddings e
        ON n.item_id = e.item_id
    JOIN UserProfiles p ON n.uid = p.uid
),
UserSimilarity AS (
    SELECT
        uid,
        is_organic,
        COUNT(*) AS tracks_count,
        AVG(similarity) AS avg_similarity
    FROM SimilarityScores
    WHERE ISFINITE(similarity)
    GROUP BY uid, is_organic
    HAVING COUNT(*) >= 10
),
PairedUsers AS (
    SELECT uid
    FROM UserSimilarity
    GROUP BY uid
    HAVING COUNT(*) = 2
),
Differences AS (
    SELECT
        s.uid,
        MAX(avg_similarity) FILTER (
            WHERE is_organic = 0
        ) -
        MAX(avg_similarity) FILTER (
            WHERE is_organic = 1
        ) AS diff
    FROM UserSimilarity s
    JOIN PairedUsers p ON s.uid = p.uid
    GROUP BY s.uid
)
SELECT
    COUNT(*) AS users_count,
    ROUND(AVG(diff), 4) AS avg_difference,
    ROUND(MEDIAN(diff), 4) AS median_difference,
    COUNT(*) FILTER (WHERE diff > 0) AS support_h3,
    COUNT(*) FILTER (WHERE diff < 0) AS opposite_h3,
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