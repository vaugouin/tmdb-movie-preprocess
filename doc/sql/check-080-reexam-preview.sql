-- check-080-reexam-preview.sql: read-only preview of the one-off of
-- migration-080-topic-decision-usage.sql (TMDB-MOVIE-PREPROCESS-080). Writes nothing but a
-- temporary table. Shows the rejected keywords the migration makes due at once: live, rejected
-- (USED_FOR_T2S_TOPIC = 0), used on 10 or more live movies and series, outside the categories
-- that stay rejected whatever their usage (places, adjectives, genres, technical elements of a
-- film, film movements, production terms) and not a real person. Process 81 sends them to
-- Claude again in the first nightly run after the migration, behind the new keywords.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

CREATE TEMPORARY TABLE tmp_keyword_usage (ID_KEYWORD int(11) NOT NULL PRIMARY KEY, N int(11) NOT NULL)
SELECT ID_KEYWORD, COUNT(*) AS N FROM (
    SELECT ID_KEYWORD FROM T_WC_TMDB_MOVIE_KEYWORD WHERE COALESCE(DELETED, 0) = 0
    UNION ALL
    SELECT ID_KEYWORD FROM T_WC_TMDB_SERIE_KEYWORD WHERE COALESCE(DELETED, 0) = 0
) l GROUP BY ID_KEYWORD;

-- 1. Size of the one-off, by category.
SELECT COALESCE(k.CLASSIFIER_CATEGORY, '(none)') AS CATEGORY, COUNT(*) AS DUE,
       MIN(u.N) AS MIN_N, MAX(u.N) AS MAX_N
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_keyword_usage u ON u.ID_KEYWORD = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC = 0
  AND k.NAME IS NOT NULL AND k.NAME <> ''
  AND COALESCE(k.CLASSIFIER_CATEGORY, '') NOT IN ('location', 'adjective', 'genre', 'film_technical', 'film_movement', 'production_meta')
  AND COALESCE(k.IS_PERSON, 0) = 0
  AND u.N >= 10
GROUP BY CATEGORY WITH ROLLUP;

-- 2. New keywords process 81 would classify tonight anyway (NULL flag, 5 works or more).
SELECT COUNT(*) AS NEW_DUE
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_keyword_usage u ON u.ID_KEYWORD = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC IS NULL
  AND k.NAME IS NOT NULL AND k.NAME <> '' AND u.N >= 5;

-- 3. The one-off list, most used first.
SELECT k.ID_KEYWORD, k.NAME, k.NAME_FR, k.CLASSIFIER_CATEGORY, u.N
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_keyword_usage u ON u.ID_KEYWORD = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC = 0
  AND k.NAME IS NOT NULL AND k.NAME <> ''
  AND COALESCE(k.CLASSIFIER_CATEGORY, '') NOT IN ('location', 'adjective', 'genre', 'film_technical', 'film_movement', 'production_meta')
  AND COALESCE(k.IS_PERSON, 0) = 0
  AND u.N >= 10
ORDER BY u.N DESC, k.ID_KEYWORD
LIMIT 600;

DROP TEMPORARY TABLE tmp_keyword_usage;
