-- Проверка устойчивости Similarity
-- Размер исторического профиля: до 50, 100 и 200 треков

WITH ProfileLimits AS (
    SELECT 50 AS history_limit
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
HistoryRanked AS (
    SELECT
        f.uid,
        f.item_id,
        ROW_NUMBER() OVER (
            PARTITION BY f.uid
            ORDER BY HASH(f.item_id), f.item_id
        ) AS rn
    FROM FirstTracks f
    JOIN ValidEmbeddings e
        ON f.item_id = e.item_id
    WHERE f.first_time < 7800000
    QUALIFY rn <= 200
),
HistoryUsers AS (
    SELECT uid
    FROM HistoryRanked
    GROUP BY uid
    HAVING COUNT(*) >= 20
),
Coordinates AS (
    SELECT
        h.uid,
        CASE
            WHEN h.rn <= 50 THEN 50
            WHEN h.rn <= 100 THEN 100
            ELSE 200
        END AS history_group,
        UNNEST(e.embed) AS value,
        GENERATE_SUBSCRIPTS(
            e.embed, 1
        ) AS coordinate
    FROM HistoryRanked h
    JOIN HistoryUsers u ON h.uid = u.uid
    JOIN ValidEmbeddings e
        ON h.item_id = e.item_id
),
CoordinateSums AS (
    SELECT
        uid,
        history_group,
        coordinate,
        SUM(value) AS value_sum,
        COUNT(*) AS value_count
    FROM Coordinates
    GROUP BY uid, history_group, coordinate
),
AverageCoordinates AS (
    SELECT
        p.history_limit,
        c.uid,
        c.coordinate,
        SUM(c.value_sum) / SUM(c.value_count)
            AS avg_value
    FROM CoordinateSums c
    JOIN ProfileLimits p
        ON c.history_group <= p.history_limit
    GROUP BY
        p.history_limit,
        c.uid,
        c.coordinate
),
UserProfiles AS (
    SELECT
        history_limit,
        uid,
        LIST(avg_value ORDER BY coordinate)
            AS profile
    FROM AverageCoordinates
    GROUP BY history_limit, uid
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
    JOIN HistoryUsers u
        ON n.uid = u.uid
    WHERE n.is_organic IN (0, 1)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY n.uid, n.is_organic
        ORDER BY HASH(n.item_id), n.item_id
    ) <= 100
),
SimilarityScores AS (
    SELECT
        p.history_limit,
        n.uid,
        n.is_organic,
        LIST_COSINE_SIMILARITY(
            e.embed, p.profile
        ) AS similarity
    FROM NewSample n
    JOIN ValidEmbeddings e
        ON n.item_id = e.item_id
    JOIN UserProfiles p
        ON n.uid = p.uid
    WHERE LIST_INNER_PRODUCT(
        p.profile, p.profile
    ) > 0.000000000001
),
UserSimilarity AS (
    SELECT
        history_limit,
        uid,
        is_organic,
        COUNT(*) AS tracks_count,
        AVG(similarity) AS avg_similarity
    FROM SimilarityScores
    WHERE ISFINITE(similarity)
    GROUP BY history_limit, uid, is_organic
    HAVING COUNT(*) >= 10
),
Comparison AS (
    SELECT
        history_limit,
        uid,
        MAX(avg_similarity) FILTER (
            WHERE is_organic = 0
        ) AS rec_similarity,
        MAX(avg_similarity) FILTER (
            WHERE is_organic = 1
        ) AS organic_similarity
    FROM UserSimilarity
    GROUP BY history_limit, uid
    HAVING COUNT(*) = 2
)
SELECT
    history_limit,
    COUNT(*) AS users_count,
    ROUND(AVG(rec_similarity), 4)
        AS rec_similarity,
    ROUND(AVG(organic_similarity), 4)
        AS organic_similarity,
    ROUND(
        AVG(rec_similarity - organic_similarity),
        4
    ) AS difference,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE rec_similarity > organic_similarity
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS support_pct
FROM Comparison
GROUP BY history_limit
ORDER BY history_limit;