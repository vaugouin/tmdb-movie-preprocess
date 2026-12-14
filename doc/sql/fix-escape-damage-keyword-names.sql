-- fix-escape-damage-keyword-names.sql: repair the TMDb keyword names damaged by the old
-- loader of the daily ID files (TMDB-MOVIE-PREPROCESS-081). Writes T_WC_TMDB_KEYWORD:
-- route 2, Philippe runs it with runsqlvaugouindb.sh.
--
-- Why: until tmdb-crawler 1.0.26 (2026-12-14), LOAD DATA used the backslash as its escape
-- character, so JSON escapes lost their backslash before JSON_VALUE read the line: "&"
-- (&) was stored as "u0026", and a line with an escaped quote no longer parsed, so its name
-- came out NULL. Count of 2026-12-14: 179 live keywords with "u00" + two hex digits, 19 with
-- a NULL name. A keyword name is written only once, when the keyword is new, so the fixed
-- loader alone does not heal them.
--
-- WHEN: only after the first daily run of tmdb-crawler 1.0.26 has reloaded
-- T_WC_TMDB_KEYWORD_ID_IMPORT. Run earlier, it is a no-op: the old import still carries the
-- damaged names, and the WHERE clause never copies a damaged or empty name. Step 0 shows
-- which import you have (DAMAGED_IN_IMPORT must be 0 before the repair means anything).
--
-- What follows by itself, no other step needed:
-- - TIM_T2S_TOPIC_REFRESH = NULL puts each repaired keyword first in the next rolling batch
--   of process 81, which renames its topic (TOPIC_NAME) and blanks TOPIC_NAME_FR;
-- - process 80 re-translates the keyword, since NAME_FR_FROM no longer equals NAME (this
--   also heals the 73 French names that had copied "u0026");
-- - process 78 then copies the new NAME_FR onto the topic and moves TIM_UPDATED, which makes
--   embedding-update re-embed the topic;
-- - process 76 rebuilds T_WC_T2S_KEYWORD in full at each run, from T_WC_TMDB_KEYWORD.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 0. Which import is loaded: with the fixed loader, no import name carries the damage.
SELECT COUNT(*) AS IMPORT_ROWS,
       SUM(name REGEXP 'u00[0-9a-f]{2}') AS DAMAGED_IN_IMPORT,
       SUM(name LIKE '%&%') AS AMPERSAND_IN_IMPORT,
       SUM(name IS NULL OR name = '') AS EMPTY_IN_IMPORT
FROM T_WC_TMDB_KEYWORD_ID_IMPORT;

-- 1. Before: the rows the repair will touch, old and new name side by side.
SELECT k.ID_KEYWORD, k.NAME AS OLD_NAME, i.name AS NEW_NAME, k.NAME_FR, k.USED_FOR_T2S_TOPIC,
       k.MOVIE_COUNT, k.SERIE_COUNT
FROM T_WC_TMDB_KEYWORD k
JOIN T_WC_TMDB_KEYWORD_ID_IMPORT i ON i.id = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0
  AND (k.NAME IS NULL OR k.NAME = '' OR k.NAME REGEXP 'u00[0-9a-f]{2}')
  AND i.name IS NOT NULL AND i.name <> '' AND i.name NOT REGEXP 'u00[0-9a-f]{2}'
  AND (k.NAME IS NULL OR BINARY k.NAME <> BINARY i.name)
ORDER BY COALESCE(k.MOVIE_COUNT, 0) + COALESCE(k.SERIE_COUNT, 0) DESC, k.ID_KEYWORD;

-- 2. The repair.
UPDATE T_WC_TMDB_KEYWORD k
JOIN T_WC_TMDB_KEYWORD_ID_IMPORT i ON i.id = k.ID_KEYWORD
SET k.NAME = i.name, k.TIM_T2S_TOPIC_REFRESH = NULL
WHERE COALESCE(k.DELETED, 0) = 0
  AND (k.NAME IS NULL OR k.NAME = '' OR k.NAME REGEXP 'u00[0-9a-f]{2}')
  AND i.name IS NOT NULL AND i.name <> '' AND i.name NOT REGEXP 'u00[0-9a-f]{2}'
  AND (k.NAME IS NULL OR BINARY k.NAME <> BINARY i.name);
SELECT ROW_COUNT() AS KEYWORDS_REPAIRED;

-- 3. After: what is left. Expected: no damaged name; NULL names only for ids that TMDb no
-- longer lists (id 0 among them), shown with their import row, if any.
SELECT COUNT(*) AS LIVE_KEYWORDS,
       SUM(NAME REGEXP 'u00[0-9a-f]{2}') AS STILL_DAMAGED,
       SUM(NAME IS NULL OR NAME = '') AS STILL_EMPTY,
       SUM(TIM_T2S_TOPIC_REFRESH IS NULL AND (USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0)) AS DUE_FOR_PROCESS_81
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0;

SELECT k.ID_KEYWORD, k.NAME, i.name AS IMPORT_NAME
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_TMDB_KEYWORD_ID_IMPORT i ON i.id = k.ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0
  AND (k.NAME IS NULL OR k.NAME = '' OR k.NAME REGEXP 'u00[0-9a-f]{2}')
ORDER BY k.ID_KEYWORD;
