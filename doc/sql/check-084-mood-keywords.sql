-- TMDB-MOVIE-PREPROCESS-084: how to find the mood keywords that became T2S topics, and what
-- removing them would cost. READ-ONLY (voie 1; temporary tables only).
-- Hypothesis to test: TMDb's mood or tone words ("insecure", "thoughtful", "cautionary") sit
-- almost only on well-known films, because TMDb's contributors add them to popular titles.
-- So the share of a keyword's films that have 10,000 IMDb votes or more could single them
-- out, measured against the "adjective" keywords the March classification already refused.
-- 1. baseline: share of all keyword links that land on well-known films;
-- 2. that share per classifier category and topic decision;
-- 3. the refused "adjective" keywords (the reference set): top 60 by use;
-- 4. where the reference set sits in the TMDb id space (a batch added at once?);
-- 5. candidates: one-word keywords kept as topics whose share is 0.4 or more (first run: 0.8 found 5, none a mood);
-- 6. what removing the candidates of 5 would cost: topics, links, pool films left with few topics;
-- 7. the TMDb tone batch, ids 325700 to 325899.

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TEMPORARY TABLE tmp_kw_stats (
  ID_KEYWORD int NOT NULL PRIMARY KEY,
  N int NOT NULL,
  N_KNOWN int NOT NULL
);
INSERT INTO tmp_kw_stats (ID_KEYWORD, N, N_KNOWN)
SELECT mk.ID_KEYWORD, COUNT(*), SUM(COALESCE(m.IMDB_VOTES, 0) >= 10000)
FROM T_WC_TMDB_MOVIE_KEYWORD mk
JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = mk.ID_MOVIE AND COALESCE(m.DELETED, 0) = 0
GROUP BY mk.ID_KEYWORD;

SELECT '1. Baseline' AS SECTION;
SELECT SUM(N) AS LINKS, SUM(N_KNOWN) AS LINKS_ON_KNOWN, ROUND(SUM(N_KNOWN) / SUM(N), 3) AS SHARE_KNOWN
FROM tmp_kw_stats;

SELECT '2. Share on well-known films, per category (keywords on 20 films or more)' AS SECTION;
SELECT k.CLASSIFIER_CATEGORY, COALESCE(k.USED_FOR_T2S_TOPIC, -1) AS TOPIC, COUNT(*) AS KEYWORDS,
       ROUND(AVG(s.N_KNOWN / s.N), 3) AS AVG_SHARE,
       SUM(s.N_KNOWN / s.N >= 0.8) AS SHARE_80_PLUS
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD AND s.N >= 20
GROUP BY k.CLASSIFIER_CATEGORY, COALESCE(k.USED_FOR_T2S_TOPIC, -1)
ORDER BY KEYWORDS DESC
LIMIT 60;

SELECT '3. Reference set: refused adjective keywords, top 60' AS SECTION;
SELECT k.ID_KEYWORD, k.NAME, k.TOPIC_DECISION_SOURCE AS SRC, s.N, ROUND(s.N_KNOWN / s.N, 2) AS SHARE
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD
WHERE k.CLASSIFIER_CATEGORY = 'adjective'
ORDER BY s.N DESC
LIMIT 60;

SELECT '4. TMDb id ranges: adjective keywords and high-share one-word topics, by bucket of 5,000 ids' AS SECTION;
SELECT FLOOR(k.ID_KEYWORD / 5000) * 5000 AS ID_FROM,
       SUM(k.CLASSIFIER_CATEGORY = 'adjective') AS ADJECTIVES,
       SUM(k.USED_FOR_T2S_TOPIC > 0 AND k.NAME_WORD_COUNT = 1 AND s.N >= 20 AND s.N_KNOWN / s.N >= 0.8) AS TOPIC_1WORD_SHARE80,
       SUM(k.USED_FOR_T2S_TOPIC > 0) AS TOPICS
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD
GROUP BY ID_FROM
HAVING ADJECTIVES > 0 OR TOPIC_1WORD_SHARE80 > 0
ORDER BY ID_FROM;

SELECT '5. Candidates: one-word topics on 20 films or more, share 0.4 or more (2.5 times the baseline; the refused adjectives sit at 0.45 to 0.68)' AS SECTION;
SELECT k.ID_KEYWORD, k.NAME, k.CLASSIFIER_CATEGORY AS CATEGORY, k.TOPIC_DECISION_SOURCE AS SRC,
       k.USE_FOR_TAGGING AS TAGGING, s.N, ROUND(s.N_KNOWN / s.N, 2) AS SHARE
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD
WHERE (k.USED_FOR_T2S_TOPIC > 0 OR k.USE_FOR_TAGGING > 0)
  AND k.NAME_WORD_COUNT = 1 AND s.N >= 20 AND s.N_KNOWN / s.N >= 0.4
ORDER BY s.N_KNOWN / s.N DESC, s.N DESC
LIMIT 600;

SELECT '6. Cost of removing the candidates of section 5' AS SECTION;
CREATE TEMPORARY TABLE tmp_candidate_topic (ID_TOPIC int NOT NULL PRIMARY KEY);
INSERT INTO tmp_candidate_topic (ID_TOPIC)
SELECT t.ID_TOPIC
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD
JOIN T_WC_T2S_TOPIC t ON t.ID_RECORD = k.ID_KEYWORD AND t.TOPIC_SOURCE = 'keyword'
WHERE (k.USED_FOR_T2S_TOPIC > 0 OR k.USE_FOR_TAGGING > 0)
  AND k.NAME_WORD_COUNT = 1 AND s.N >= 20 AND s.N_KNOWN / s.N >= 0.4;
SELECT (SELECT COUNT(*) FROM tmp_candidate_topic) AS TOPICS_REMOVED,
       (SELECT COUNT(*) FROM T_WC_T2S_TOPIC WHERE COALESCE(DELETED, 0) = 0) AS TOPICS_TOTAL,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_TOPIC mt JOIN tmp_candidate_topic c ON c.ID_TOPIC = mt.ID_TOPIC
         WHERE COALESCE(mt.DELETED, 0) = 0) AS MOVIE_LINKS_REMOVED,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_TOPIC WHERE COALESCE(DELETED, 0) = 0) AS MOVIE_LINKS_TOTAL;
-- Films of the movie-like pool (5,000 votes or more): topics before and after.
SELECT SUM(BEFORE_N >= 2) AS POOL_FILMS_2PLUS_BEFORE, SUM(AFTER_N >= 2) AS POOL_FILMS_2PLUS_AFTER,
       SUM(BEFORE_N > 0 AND AFTER_N = 0) AS POOL_FILMS_LEFT_WITH_NONE,
       ROUND(AVG(BEFORE_N), 1) AS AVG_TOPICS_BEFORE, ROUND(AVG(AFTER_N), 1) AS AVG_TOPICS_AFTER
FROM (
    SELECT m.ID_MOVIE,
           COUNT(DISTINCT mt.ID_TOPIC) AS BEFORE_N,
           COUNT(DISTINCT CASE WHEN c.ID_TOPIC IS NULL THEN mt.ID_TOPIC END) AS AFTER_N
    FROM T_WC_T2S_MOVIE m
    LEFT JOIN T_WC_T2S_MOVIE_TOPIC mt ON mt.ID_MOVIE = m.ID_MOVIE AND COALESCE(mt.DELETED, 0) = 0
    LEFT JOIN tmp_candidate_topic c ON c.ID_TOPIC = mt.ID_TOPIC
    WHERE m.IMDB_VOTES >= 5000 AND COALESCE(m.DELETED, 0) = 0
    GROUP BY m.ID_MOVIE
) x;

SELECT '7. The TMDb tone batch (ids 325700 to 325899): every keyword, its decision and share' AS SECTION;
SELECT k.ID_KEYWORD, k.NAME, k.CLASSIFIER_CATEGORY AS CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC,
       k.USE_FOR_TAGGING AS TAGGING, s.N, ROUND(s.N_KNOWN / s.N, 2) AS SHARE
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN tmp_kw_stats s ON s.ID_KEYWORD = k.ID_KEYWORD
WHERE k.ID_KEYWORD BETWEEN 325700 AND 325899
ORDER BY k.ID_KEYWORD;
