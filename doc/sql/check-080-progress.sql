-- TMDB-MOVIE-PREPROCESS-080: light progress poll of the keywords scope (processes 81, 80, 78).
-- Read-only. The run is over when the process 78 summary carries a time later than its start.
SELECT SUM(NAME_FR IS NOT NULL AND NAME_FR <> '') AS N_NAME_FR,
       SUM(USED_FOR_T2S_TOPIC = 1) AS N_TOPIC_1,
       SUM(USED_FOR_T2S_TOPIC IS NULL) AS N_TOPIC_NULL
FROM T_WC_TMDB_KEYWORD WHERE COALESCE(DELETED, 0) = 0;

SELECT COUNT(*) AS N_TOPICS, SUM(TOPIC_NAME_FR IS NOT NULL AND TOPIC_NAME_FR <> '') AS N_TOPIC_NAME_FR
FROM T_WC_T2S_TOPIC;

SELECT VAR_NAME, LEFT(VAR_VALUE, 250) AS VAR_VALUE
FROM T_WC_SERVER_VARIABLE
WHERE DELETED = 0 AND VAR_NAME IN ('strtmdbmoviepreprocesskeywordtopicsummary', 'strtmdbmoviepreprocesskeywordtopicskipreason',
  'strtmdbmoviepreprocesskeywordfrsummary', 'strtmdbmoviepreprocesskeywordfrskipreason',
  'strtmdbmoviepreprocesstopicfrsummary', 'strtmdbmoviepreprocesstopicfrskipreason');
