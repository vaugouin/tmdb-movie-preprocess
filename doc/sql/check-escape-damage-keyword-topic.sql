-- check-escape-damage-keyword-topic.sql: read-only count of the names damaged by the
-- loader of the TMDb daily keyword file (TMDB-MOVIE-PREPROCESS-081). Writes nothing.
-- Until tmdb-crawler 1.0.26, LOAD DATA used the backslash as its escape character, so
-- a JSON escape lost its backslash before JSON_VALUE read the line: "&" (&) was
-- stored as "u0026", and a line with an escaped quote or backslash was no longer JSON,
-- so its name probably came out NULL. Damaged text = the pattern u00 + two hex digits.
-- T_WC_TMDB_KEYWORD.NAME is written once, from the import, when the keyword is new: a
-- damaged name does not heal by itself. The tables below copy or translate it.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 1. The import table, as loaded by the last daily run (still with the old loader).
SELECT 'T_WC_TMDB_KEYWORD_ID_IMPORT' AS TBL, COUNT(*) AS ROWS_ALL,
       SUM(name REGEXP 'u00[0-9a-f]{2}') AS NAME_U00XX,
       SUM(name IS NULL) AS NAME_NULL,
       SUM(name = '') AS NAME_EMPTY
FROM T_WC_TMDB_KEYWORD_ID_IMPORT;

-- 2. TMDb keywords, live and deleted apart.
SELECT 'T_WC_TMDB_KEYWORD' AS TBL, COALESCE(DELETED, 0) AS DELETED, COUNT(*) AS ROWS_ALL,
       SUM(NAME REGEXP 'u00[0-9a-f]{2}') AS NAME_U00XX,
       SUM(NAME_FR REGEXP 'u00[0-9a-f]{2}') AS NAME_FR_U00XX,
       SUM(NAME_FR_FROM REGEXP 'u00[0-9a-f]{2}') AS NAME_FR_FROM_U00XX,
       SUM(WIKIDATA_LABEL REGEXP 'u00[0-9a-f]{2}') AS WIKIDATA_LABEL_U00XX,
       SUM(NAME IS NULL) AS NAME_NULL,
       SUM(NAME = '') AS NAME_EMPTY,
       SUM(NAME REGEXP 'u00[0-9a-f]{2}' AND USED_FOR_T2S_TOPIC = 1) AS U00XX_USED_FOR_TOPIC
FROM T_WC_TMDB_KEYWORD
GROUP BY COALESCE(DELETED, 0);

-- 3. Which escapes were eaten, in live keyword names.
SELECT LOWER(REGEXP_SUBSTR(NAME, 'u00[0-9a-f]{2}')) AS ESCAPE_LEFT, COUNT(*) AS KEYWORDS
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND NAME REGEXP 'u00[0-9a-f]{2}'
GROUP BY ESCAPE_LEFT ORDER BY KEYWORDS DESC;

-- 4. Live keywords with no name: the lines the old loader could not parse, probably.
SELECT ID_KEYWORD, NAME, NAME_FR, MOVIE_COUNT, SERIE_COUNT, USED_FOR_T2S_TOPIC, DAT_CREAT
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND (NAME IS NULL OR NAME = '')
ORDER BY ID_KEYWORD LIMIT 200;

-- 5. The T2S copy of the keywords.
SELECT 'T_WC_T2S_KEYWORD' AS TBL, COUNT(*) AS ROWS_ALL,
       SUM(KEYWORD_NAME REGEXP 'u00[0-9a-f]{2}') AS NAME_U00XX,
       SUM(KEYWORD_NAME_FR REGEXP 'u00[0-9a-f]{2}') AS NAME_FR_U00XX,
       SUM(KEYWORD_NAME IS NULL OR KEYWORD_NAME = '') AS NAME_NULL_OR_EMPTY
FROM T_WC_T2S_KEYWORD;

-- 6. T2S topics: counts, then every damaged topic.
SELECT 'T_WC_T2S_TOPIC' AS TBL, COALESCE(DELETED, 0) AS DELETED, COUNT(*) AS ROWS_ALL,
       SUM(TOPIC_NAME REGEXP 'u00[0-9a-f]{2}') AS NAME_U00XX,
       SUM(TOPIC_NAME_FR REGEXP 'u00[0-9a-f]{2}') AS NAME_FR_U00XX,
       SUM(OVERVIEW REGEXP 'u00[0-9a-f]{2}') AS OVERVIEW_U00XX,
       SUM(TOPIC_NAME IS NULL OR TOPIC_NAME = '') AS NAME_NULL_OR_EMPTY
FROM T_WC_T2S_TOPIC
GROUP BY COALESCE(DELETED, 0);

SELECT ID_TOPIC, ID_RECORD, TOPIC_SOURCE, COALESCE(DELETED, 0) AS DELETED, MOVIE_COUNT, SERIE_COUNT,
       TOPIC_NAME, TOPIC_NAME_FR
FROM T_WC_T2S_TOPIC
WHERE TOPIC_NAME REGEXP 'u00[0-9a-f]{2}' OR TOPIC_NAME_FR REGEXP 'u00[0-9a-f]{2}'
   OR OVERVIEW REGEXP 'u00[0-9a-f]{2}'
ORDER BY MOVIE_COUNT DESC;

-- 7. Live damaged keywords, most used first (the repair list).
SELECT ID_KEYWORD, NAME, NAME_FR, MOVIE_COUNT, SERIE_COUNT, USED_FOR_T2S_TOPIC
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND NAME REGEXP 'u00[0-9a-f]{2}'
ORDER BY COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) DESC, ID_KEYWORD
LIMIT 300;
