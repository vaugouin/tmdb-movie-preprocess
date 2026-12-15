-- fix-escape-damage-keyword-orphans.sql: repair the damaged TMDb keyword names that the
-- daily ID export can no longer heal (TMDB-MOVIE-PREPROCESS-081, follow-up). Writes
-- T_WC_TMDB_KEYWORD: route 2, Philippe runs it with runsqlvaugouindb.sh.
--
-- Why: until tmdb-crawler 1.0.26 (2026-12-14), LOAD DATA used the backslash as its escape
-- character, so the JSON escape of "&" lost its backslash and the name was stored as
-- "u0026". fix-escape-damage-keyword-names.sql copied the clean name back from the import of
-- the fixed loader (166 keywords on 2026-12-15), but 27 damaged keywords have no row in the
-- export any more (TMDb dropped them), so there is no clean name to copy. Here the escapes
-- are decoded in place instead: u0026 is "&", u0027 is "'", u0022 is a double quote,
-- u003c is "<", u003e is ">". The damaged names of 2026-12-15 only carry u0026, u003c and
-- u003e (HTML-safe JSON escapes); the two quotes are decoded too, at no cost. The keywords whose name is NULL (id 0 and three others) have nothing to
-- decode and stay as they are.
--
-- What follows by itself, as for the main repair: TIM_T2S_TOPIC_REFRESH = NULL puts a topic
-- keyword first in process 81's next batch, process 80 re-translates the name (NAME_FR_FROM
-- no longer equals NAME), process 78 copies the French name onto the topic.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 1. Before: the rows the repair will touch, with their topic use and work counts.
SELECT k.ID_KEYWORD, k.NAME AS OLD_NAME,
       REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(k.NAME,
           'u0026', '&'), 'u0027', ''''), 'u0022', '"'), 'u003c', '<'), 'u003e', '>') AS NEW_NAME,
       k.NAME_FR, k.USED_FOR_T2S_TOPIC, k.USE_FOR_TAGGING, k.MOVIE_COUNT, k.SERIE_COUNT
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_TMDB_KEYWORD_ID_IMPORT i ON i.id = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0
  AND k.NAME REGEXP 'u00(26|27|22|3c|3e)'
  AND (i.id IS NULL OR i.name IS NULL OR i.name = '')
ORDER BY COALESCE(k.MOVIE_COUNT, 0) + COALESCE(k.SERIE_COUNT, 0) DESC, k.ID_KEYWORD;

-- 2. The repair.
UPDATE T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_TMDB_KEYWORD_ID_IMPORT i ON i.id = k.ID_KEYWORD
SET k.NAME = REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(k.NAME,
        'u0026', '&'), 'u0027', ''''), 'u0022', '"'), 'u003c', '<'), 'u003e', '>'),
    k.TIM_T2S_TOPIC_REFRESH = NULL
WHERE COALESCE(k.DELETED, 0) = 0
  AND k.NAME REGEXP 'u00(26|27|22|3c|3e)'
  AND (i.id IS NULL OR i.name IS NULL OR i.name = '');
SELECT ROW_COUNT() AS KEYWORDS_DECODED;

-- 3. After: expected STILL_DAMAGED = 0 and STILL_EMPTY = 4 (the NULL names, left alone).
SELECT COUNT(*) AS LIVE_KEYWORDS,
       SUM(NAME REGEXP 'u00[0-9a-f]{2}') AS STILL_DAMAGED,
       SUM(NAME IS NULL OR NAME = '') AS STILL_EMPTY,
       SUM(NAME_FR REGEXP 'u00[0-9a-f]{2}') AS NAME_FR_STILL_DAMAGED,
       SUM(TIM_T2S_TOPIC_REFRESH IS NULL AND (USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0)) AS DUE_FOR_PROCESS_81
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0;

SELECT k.ID_KEYWORD, k.NAME, k.NAME_FR
FROM T_WC_TMDB_KEYWORD k
WHERE COALESCE(k.DELETED, 0) = 0
  AND (k.NAME IS NULL OR k.NAME = '' OR k.NAME REGEXP 'u00[0-9a-f]{2}')
ORDER BY k.ID_KEYWORD;
