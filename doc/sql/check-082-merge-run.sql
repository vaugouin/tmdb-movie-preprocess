-- check-082-merge-run.sql: read-only check of a nightly run with TOPIC_TWIN_MERGE=1
-- (TMDB-MOVIE-PREPROCESS-082). Writes nothing.
-- Process 84 points each twin keyword to its group's main keyword (TOPIC_MAIN_ID_KEYWORD) and
-- resets the main's TIM_T2S_TOPIC_REFRESH so process 3 rebuilds it first. Process 3 then builds
-- the main's topic from the works of the whole group and deletes the twin's topic, but only once
-- the main has been rebuilt: process 3 works by daily batch, so mains not yet reached keep a NULL
-- refresh time and their twins keep their own topic until a later night.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 1. The run: start, end, processes, process 84 summary and skip reason.
SELECT VAR_NAME, VAR_VALUE, TIM_UPDATED
FROM T_WC_SERVER_VARIABLE
WHERE VAR_NAME IN ('strtmdbmoviepreprocessstartdatetime', 'strtmdbmoviepreprocessenddatetime',
                   'strtmdbmoviepreprocessprocessesexecuted', 'strtmdbmoviepreprocesstotalruntime',
                   'strtmdbmoviepreprocessprocessesexecutedprevious', 'strtmdbmoviepreprocesstotalruntimeprevious',
                   'strtmdbmoviepreprocesscurrentsubprocess', 'strtmdbmoviepreprocesspagedetailserror',
                   'strtmdbmoviepreprocesstopictwinsummary', 'strtmdbmoviepreprocesstopictwinskipreason')
ORDER BY VAR_NAME;

-- 2. Keywords pointed to a main, and how many mains.
SELECT COUNT(*) AS TWIN_KEYWORDS, COUNT(DISTINCT TOPIC_MAIN_ID_KEYWORD) AS MAIN_KEYWORDS
FROM T_WC_TMDB_KEYWORD
WHERE TOPIC_MAIN_ID_KEYWORD IS NOT NULL AND COALESCE(DELETED, 0) = 0;

-- 3. Mains rebuilt by process 3 (refresh time set) or still waiting (NULL).
SELECT CASE WHEN mk.TIM_T2S_TOPIC_REFRESH IS NULL THEN 'waiting' ELSE 'rebuilt' END AS MAIN_STATE,
       COUNT(*) AS MAINS, MIN(mk.TIM_T2S_TOPIC_REFRESH) AS FIRST_REFRESH, MAX(mk.TIM_T2S_TOPIC_REFRESH) AS LAST_REFRESH
FROM T_WC_TMDB_KEYWORD mk
WHERE mk.ID_KEYWORD IN (SELECT TOPIC_MAIN_ID_KEYWORD FROM T_WC_TMDB_KEYWORD WHERE TOPIC_MAIN_ID_KEYWORD IS NOT NULL)
GROUP BY MAIN_STATE;

-- 4. Twins whose topic still exists, split by the state of their main. A twin of a rebuilt
-- main that still has a topic means the cleanup of process 3 missed it.
SELECT CASE WHEN mk.TIM_T2S_TOPIC_REFRESH IS NULL THEN 'main waiting' ELSE 'main rebuilt' END AS MAIN_STATE,
       COUNT(*) AS TWINS, SUM(t.ID_TOPIC IS NOT NULL) AS TWINS_WITH_TOPIC
FROM T_WC_TMDB_KEYWORD tw
INNER JOIN T_WC_TMDB_KEYWORD mk ON mk.ID_KEYWORD = tw.TOPIC_MAIN_ID_KEYWORD
LEFT JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = tw.ID_KEYWORD
WHERE COALESCE(tw.DELETED, 0) = 0
GROUP BY MAIN_STATE;

-- 5. Links left pointing to a topic that no longer exists (should be 0 for the merge; older
-- orphans from process 3 deletions may show up here too).
SELECT 'movie' AS KIND, COUNT(*) AS ORPHAN_LINKS
FROM T_WC_T2S_MOVIE_TOPIC mt LEFT JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC
WHERE t.ID_TOPIC IS NULL
UNION ALL
SELECT 'serie', COUNT(*)
FROM T_WC_T2S_SERIE_TOPIC st LEFT JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = st.ID_TOPIC
WHERE t.ID_TOPIC IS NULL;

-- 6. Live keyword topics now.
SELECT COUNT(*) AS KEYWORD_TOPICS
FROM T_WC_T2S_TOPIC
WHERE TOPIC_SOURCE = 'keyword' AND COALESCE(DELETED, 0) = 0;

-- 7. A sample of merged groups: main topic, its works now, and its twins.
SELECT mk.ID_KEYWORD AS MAIN_ID, mk.NAME AS MAIN_NAME, mk.TIM_T2S_TOPIC_REFRESH AS MAIN_REFRESH,
       t.ID_TOPIC AS MAIN_TOPIC, t.MOVIE_COUNT AS TOPIC_MOVIES, t.SERIE_COUNT AS TOPIC_SERIES,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_TOPIC mt WHERE mt.ID_TOPIC = t.ID_TOPIC) AS MOVIE_LINKS,
       GROUP_CONCAT(CONCAT(tw.NAME, ' [', tw.ID_KEYWORD, ', ', COALESCE(tw.MOVIE_COUNT, 0), ']')
                    ORDER BY tw.MOVIE_COUNT DESC SEPARATOR '; ') AS TWINS
FROM T_WC_TMDB_KEYWORD mk
INNER JOIN T_WC_TMDB_KEYWORD tw ON tw.TOPIC_MAIN_ID_KEYWORD = mk.ID_KEYWORD AND COALESCE(tw.DELETED, 0) = 0
LEFT JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = mk.ID_KEYWORD
WHERE mk.NAME IN ('hitman', 'world war ii', 'revenge', 'boxing', 'serial killer', 'zombie',
                  'shootout', 'con man', 'gun battle', 'crook', 'grief & loss', 'insect', 'video game', 'teenager')
GROUP BY mk.ID_KEYWORD, mk.NAME, mk.TIM_T2S_TOPIC_REFRESH, t.ID_TOPIC, t.MOVIE_COUNT, t.SERIE_COUNT
ORDER BY mk.NAME;

-- 8. The two keywords named "grief & loss" (365525, 375576) after the name repair of -081.
SELECT k.ID_KEYWORD, k.NAME, k.NAME_FR, k.TOPIC_MAIN_ID_KEYWORD, k.TIM_T2S_TOPIC_REFRESH,
       t.ID_TOPIC, t.TOPIC_NAME, t.TOPIC_NAME_FR
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = k.ID_KEYWORD
WHERE k.ID_KEYWORD IN (365525, 375576);

-- 9. Tonight's batch of process 3: its size (the qualifying keywords times 1.3, over the 30-day
-- cycle, rounded up, as the code computes it) against the keywords waiting with a NULL refresh
-- time, which come first. MAINS_WAITING fits in the batch when it is below BATCH_SIZE.
SELECT q.QUALIFYING, CEILING(q.QUALIFYING * 13 / 300) AS BATCH_SIZE,
       (SELECT COUNT(*) FROM T_WC_TMDB_KEYWORD
        WHERE (USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0) AND TIM_T2S_TOPIC_REFRESH IS NULL) AS NULL_REFRESH_DUE,
       (SELECT COUNT(*) FROM T_WC_TMDB_KEYWORD mk
        WHERE mk.TIM_T2S_TOPIC_REFRESH IS NULL
          AND mk.ID_KEYWORD IN (SELECT TOPIC_MAIN_ID_KEYWORD FROM T_WC_TMDB_KEYWORD WHERE TOPIC_MAIN_ID_KEYWORD IS NOT NULL)) AS MAINS_WAITING
FROM (SELECT COUNT(*) AS QUALIFYING FROM T_WC_TMDB_KEYWORD WHERE USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0) q;

-- 10. Names still damaged by the eaten escape of TMDB-MOVIE-PREPROCESS-081 ("u0026" for "&"):
-- live keyword topics in English and French, and keyword names. All three should be 0 once
-- process 3 has rebuilt the topics of the repaired keywords and process 80 retranslated them.
SELECT
  (SELECT COUNT(*) FROM T_WC_T2S_TOPIC WHERE TOPIC_SOURCE = 'keyword' AND COALESCE(DELETED, 0) = 0
      AND TOPIC_NAME REGEXP 'u00[0-9a-f]{2}') AS TOPIC_NAME_DAMAGED,
  (SELECT COUNT(*) FROM T_WC_T2S_TOPIC WHERE TOPIC_SOURCE = 'keyword' AND COALESCE(DELETED, 0) = 0
      AND TOPIC_NAME_FR REGEXP 'u00[0-9a-f]{2}') AS TOPIC_NAME_FR_DAMAGED,
  (SELECT COUNT(*) FROM T_WC_TMDB_KEYWORD WHERE COALESCE(DELETED, 0) = 0
      AND NAME REGEXP 'u00[0-9a-f]{2}') AS KEYWORD_NAME_DAMAGED,
  (SELECT COUNT(*) FROM T_WC_TMDB_KEYWORD WHERE COALESCE(DELETED, 0) = 0
      AND NAME_FR REGEXP 'u00[0-9a-f]{2}') AS KEYWORD_NAME_FR_DAMAGED;
SELECT ID_TOPIC, ID_RECORD, TOPIC_NAME, TOPIC_NAME_FR
FROM T_WC_T2S_TOPIC
WHERE TOPIC_SOURCE = 'keyword' AND COALESCE(DELETED, 0) = 0
  AND (TOPIC_NAME REGEXP 'u00[0-9a-f]{2}' OR TOPIC_NAME_FR REGEXP 'u00[0-9a-f]{2}')
LIMIT 40;
