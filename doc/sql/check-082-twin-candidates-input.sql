-- check-082-twin-candidates-input.sql: read-only (TMDB-MOVIE-PREPROCESS-082). The rows process 84
-- reads to propose its candidate pairs (the same SELECT as f_topictwinrun), so the number of
-- pairs and the cost of the first night can be computed on the PC with f_topictwincandidates
-- before the run. Also checks that migration-082-topic-twins.sql is applied.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

SELECT
  (SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
     AND TABLE_NAME = 'T_WC_TMDB_KEYWORD' AND COLUMN_NAME = 'TOPIC_MAIN_ID_KEYWORD') AS COLUMN_ADDED,
  (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
     AND TABLE_NAME = 'T_WC_T2S_TOPIC_TWIN') AS TABLE_CREATED,
  (SELECT COUNT(*) FROM T_WC_T2S_TOPIC_TWIN) AS VERDICTS;

SELECT k.ID_KEYWORD, k.NAME,
       CASE WHEN BINARY k.NAME_FR_FROM = BINARY k.NAME THEN k.NAME_FR END AS NAME_FR,
       COALESCE(t.MOVIE_COUNT, 0) + COALESCE(t.SERIE_COUNT, 0) AS WORKS
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = k.ID_KEYWORD
     AND COALESCE(t.DELETED, 0) = 0
WHERE COALESCE(k.DELETED, 0) = 0 AND k.NAME IS NOT NULL AND k.NAME <> ''
  AND (t.ID_TOPIC IS NOT NULL OR k.TOPIC_MAIN_ID_KEYWORD IS NOT NULL)
ORDER BY k.ID_KEYWORD;
