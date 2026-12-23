-- check-085-generic-topics.sql
-- TMDB-MOVIE-PREPROCESS-085, T_WC_T2S_MOVIE_LIKE (process 87).
-- How common are the generic plot and family topics (kidnapping, car accident, rescue,
-- mission, death, family, daughter, father daughter relationship) that bring weak films
-- into the lists of Inception, Parasite and Amelie? Counts are taken over the candidate
-- pool of process 87 (films with 5,000 IMDb votes or more, not deleted, not adult), the
-- same pool the topic weight LN(pool / count) is computed on. Today a topic is skipped
-- only above 5 % of the pool; this shows what a tighter cap would catch.
-- Read-only: SELECT and temporary tables.

CREATE TEMPORARY TABLE tmp_pool (ID_MOVIE INT PRIMARY KEY)
SELECT ID_MOVIE FROM T_WC_T2S_MOVIE
WHERE IMDB_VOTES >= 5000 AND COALESCE(DELETED, 0) = 0 AND COALESCE(ADULT, 0) = 0;

SET @pool = (SELECT COUNT(*) FROM tmp_pool);

CREATE TEMPORARY TABLE tmp_topic_count (ID_TOPIC INT PRIMARY KEY, POOL_COUNT INT)
SELECT mt.ID_TOPIC, COUNT(DISTINCT mt.ID_MOVIE) AS POOL_COUNT
FROM T_WC_T2S_MOVIE_TOPIC mt
JOIN tmp_pool p ON p.ID_MOVIE = mt.ID_MOVIE
JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC AND COALESCE(t.DELETED, 0) = 0
WHERE COALESCE(mt.DELETED, 0) = 0
GROUP BY mt.ID_TOPIC;

-- Rows of T_WC_T2S_MOVIE_LIKE where a topic is among the 3 shared topics that weigh most.
CREATE TEMPORARY TABLE tmp_top3 (ID_TOPIC INT PRIMARY KEY, TOP3_ROWS INT)
SELECT c.ID_TOPIC, COUNT(*) AS TOP3_ROWS
FROM tmp_topic_count c
JOIN T_WC_T2S_MOVIE_LIKE l ON FIND_IN_SET(c.ID_TOPIC, l.TOP_TOPIC_IDS)
WHERE c.POOL_COUNT >= 200
GROUP BY c.ID_TOPIC;

SELECT '1. Pool and caps' AS SECTION;
SELECT @pool AS POOL,
       ROUND(@pool * 0.05) AS CAP_5_PCT, ROUND(@pool * 0.04) AS CAP_4_PCT,
       ROUND(@pool * 0.03) AS CAP_3_PCT, ROUND(@pool * 0.02) AS CAP_2_PCT,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_LIKE) AS LIKE_ROWS;

SELECT '2. The generic topics seen in the lists' AS SECTION;
SELECT t.ID_TOPIC, t.TOPIC_NAME, t.TOPIC_SOURCE, c.POOL_COUNT,
       ROUND(100 * c.POOL_COUNT / @pool, 2) AS PCT_POOL,
       ROUND(LN(@pool / c.POOL_COUNT), 2) AS WEIGHT,
       COALESCE(x.TOP3_ROWS, 0) AS TOP3_ROWS
FROM T_WC_T2S_TOPIC t
JOIN tmp_topic_count c ON c.ID_TOPIC = t.ID_TOPIC
LEFT JOIN tmp_top3 x ON x.ID_TOPIC = t.ID_TOPIC
WHERE t.TOPIC_NAME IN ('kidnapping', 'car accident', 'rescue', 'mission', 'death', 'family',
                       'daughter', 'father daughter relationship', 'memory', 'dreams',
                       'airplane', 'spy', 'manipulation', 'love triangle', 'romance',
                       'dark comedy', 'crime family', 'birthday party', 'magic', 'anime',
                       'robbery', 'betrayal', 'heist')
ORDER BY c.POOL_COUNT DESC;

SELECT '3. The 50 most common topics still weighted (under the 5 % cap)' AS SECTION;
SELECT t.ID_TOPIC, t.TOPIC_NAME, t.TOPIC_SOURCE, c.POOL_COUNT,
       ROUND(100 * c.POOL_COUNT / @pool, 2) AS PCT_POOL,
       ROUND(LN(@pool / c.POOL_COUNT), 2) AS WEIGHT,
       COALESCE(x.TOP3_ROWS, 0) AS TOP3_ROWS,
       COALESCE(k.CLASSIFIER_CATEGORY, '') AS KEYWORD_CATEGORY
FROM tmp_topic_count c
JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = c.ID_TOPIC
LEFT JOIN tmp_top3 x ON x.ID_TOPIC = c.ID_TOPIC
LEFT JOIN T_WC_TMDB_KEYWORD k ON t.TOPIC_SOURCE = 'keyword' AND k.ID_KEYWORD = t.ID_RECORD
WHERE c.POOL_COUNT <= @pool * 0.05
ORDER BY c.POOL_COUNT DESC
LIMIT 50;

SELECT '4. The topics skipped today (above the 5 % cap)' AS SECTION;
SELECT t.TOPIC_NAME, t.TOPIC_SOURCE, c.POOL_COUNT, ROUND(100 * c.POOL_COUNT / @pool, 2) AS PCT_POOL
FROM tmp_topic_count c
JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = c.ID_TOPIC
WHERE c.POOL_COUNT > @pool * 0.05
ORDER BY c.POOL_COUNT DESC;

SELECT '5. Topics a tighter cap would add to the skipped ones' AS SECTION;
SELECT SUM(POOL_COUNT > @pool * 0.04 AND POOL_COUNT <= @pool * 0.05) AS NEW_AT_4_PCT,
       SUM(POOL_COUNT > @pool * 0.03 AND POOL_COUNT <= @pool * 0.05) AS NEW_AT_3_PCT,
       SUM(POOL_COUNT > @pool * 0.02 AND POOL_COUNT <= @pool * 0.05) AS NEW_AT_2_PCT,
       SUM(POOL_COUNT > @pool * 0.01 AND POOL_COUNT <= @pool * 0.05) AS NEW_AT_1_PCT
FROM tmp_topic_count;

DROP TEMPORARY TABLE tmp_top3;
DROP TEMPORARY TABLE tmp_topic_count;
DROP TEMPORARY TABLE tmp_pool;
