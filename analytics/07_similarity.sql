WITH SampleTracks AS (
    SELECT
        item_id,
        normalized_embed
    FROM item_embeddings
    WHERE normalized_embed IS NOT NULL
    ORDER BY item_id
    LIMIT 3
)
SELECT
    a.item_id AS track_1,
    b.item_id AS track_2,
    ROUND(
        LIST_COSINE_SIMILARITY(
            a.normalized_embed,
            b.normalized_embed
        ), 4
    ) AS similarity
FROM SampleTracks a
CROSS JOIN SampleTracks b
WHERE a.item_id < b.item_id;




WITH SampleUsers AS (
    SELECT uid
    FROM v_listens
    WHERE timestamp < 7800000
    GROUP BY uid
    HAVING COUNT(*) >= 20
    ORDER BY uid
    LIMIT 5
),
HistoryTracks AS (
    SELECT DISTINCT l.uid, l.item_id
    FROM v_listens l
    JOIN SampleUsers u ON l.uid = u.uid
    WHERE l.timestamp < 7800000
),
HistoryEmbeddings AS (
    SELECT
        h.uid,
        h.item_id,
        e.normalized_embed
    FROM HistoryTracks h
    JOIN item_embeddings e
        ON h.item_id = e.item_id
    WHERE e.normalized_embed IS NOT NULL
      AND ARRAY_LENGTH(e.normalized_embed) = 128
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY h.uid
        ORDER BY HASH(h.item_id), h.item_id
    ) <= 100
),
Coordinates AS (
    SELECT
        uid,
        UNNEST(normalized_embed) AS value,
        GENERATE_SUBSCRIPTS(
            normalized_embed, 1
        ) AS coordinate
    FROM HistoryEmbeddings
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
)
SELECT
    uid,
    ARRAY_LENGTH(profile) AS profile_size,
    profile[1:5] AS first_5_coordinates
FROM UserProfiles
ORDER BY uid;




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
)
SELECT
    s.is_organic,
    COUNT(*) AS users_count,
    SUM(tracks_count) AS total_tracks,
    ROUND(AVG(avg_similarity), 4)
        AS avg_similarity,
    ROUND(MEDIAN(avg_similarity), 4)
        AS median_similarity
FROM UserSimilarity s
JOIN PairedUsers p ON s.uid = p.uid
GROUP BY s.is_organic
ORDER BY s.is_organic;









