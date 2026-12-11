-- check-077-song-match-measure.sql (TMDB-MOVIE-PREPROCESS-077), read only, route 1.
-- Measures how far the songs that Claude read on Wikipedia pages (T_WC_T2S_WIKIPEDIA_SONG,
-- title and performer as the page writes them) can be matched to Wikidata song items before the
-- matching step of the future process is written. Built from the Wikidata tables as they are now,
-- not from T_WC_T2S_SONG, which was loaded before the run that brought the seeded song items.
-- Matching rule measured:
--   1. normalised title against the English or French label of a song or single item;
--   2. one candidate: matched;
--   3. several candidates: the performer of the item (P175, label of the target) against the
--      performer the page gives, then the release year (P577 against SONG_YEAR);
--   4. still several, or none: left unmatched, never guessed.
-- Normalisation: lower case, every character that is not a letter, digit or space becomes a space,
-- spaces collapsed, a leading "the " dropped (for performers: "Beatles" and "The Beatles").

-- Song and single classes: the P279 closure under Q7366 and Q134556 (same CTE as migration-t2s-songs.sql).
CREATE TEMPORARY TABLE TMP_SONG_CLASS (ID_CLASS varchar(50) NOT NULL, KIND varchar(10) NOT NULL, PRIMARY KEY (ID_CLASS, KIND))
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_CLASS (ID_CLASS, KIND)
WITH RECURSIVE c (qid) AS (
  SELECT CAST('Q7366' AS CHAR(50)) COLLATE utf8mb4_unicode_ci
  UNION SELECT sc.ID_CHILD FROM T_WC_WIKIDATA_SUBCLASS sc JOIN c ON c.qid = sc.ID_PARENT WHERE sc.DELETED = 0
) SELECT qid, 'song' FROM c;
INSERT IGNORE INTO TMP_SONG_CLASS (ID_CLASS, KIND)
WITH RECURSIVE c (qid) AS (
  SELECT CAST('Q134556' AS CHAR(50)) COLLATE utf8mb4_unicode_ci
  UNION SELECT sc.ID_CHILD FROM T_WC_WIKIDATA_SUBCLASS sc JOIN c ON c.qid = sc.ID_PARENT WHERE sc.DELETED = 0
) SELECT qid, 'single' FROM c;
SELECT KIND, COUNT(*) AS CLASSES FROM TMP_SONG_CLASS GROUP BY KIND;

CREATE TEMPORARY TABLE TMP_SONG_ITEM (ID_WIKIDATA varchar(50) NOT NULL PRIMARY KEY, KIND varchar(10) NOT NULL)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_SONG_ITEM (ID_WIKIDATA, KIND)
SELECT st.ID_WIKIDATA, IF(MAX(c.KIND = 'single'), 'single', 'song')
FROM TMP_SONG_CLASS c
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_ITEM = c.ID_CLASS
JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_STATEMENT = v.ID_STATEMENT AND st.ID_PROPERTY = 'P31' AND st.DELETED = 0
GROUP BY st.ID_WIKIDATA;

-- 1. What today's Wikidata run brought: song items now against T_WC_T2S_SONG (loaded 2026-12-01),
--    and whether P175 arrived (it was added to the cached properties on 2026-12-02).
SELECT 'song or single items in Wikidata now' AS WHAT, COUNT(*) AS N FROM TMP_SONG_ITEM
UNION ALL SELECT 'of which with a label row', COUNT(*) FROM TMP_SONG_ITEM s JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = s.ID_WIKIDATA
UNION ALL SELECT 'rows of T_WC_T2S_SONG (last load)', COUNT(*) FROM T_WC_T2S_SONG
UNION ALL SELECT 'P175 statements, all entities', COUNT(*) FROM T_WC_WIKIDATA_STATEMENT WHERE ID_PROPERTY = 'P175' AND DELETED = 0
UNION ALL SELECT 'song items with a P175', COUNT(DISTINCT st.ID_WIKIDATA)
  FROM T_WC_WIKIDATA_STATEMENT st JOIN TMP_SONG_ITEM s ON s.ID_WIKIDATA = st.ID_WIKIDATA
  WHERE st.ID_PROPERTY = 'P175' AND st.DELETED = 0;

-- Song keys: normalised English and French labels.
CREATE TEMPORARY TABLE TMP_SONG_KEY (TKEY varchar(300) NOT NULL, ID_WIKIDATA varchar(50) NOT NULL,
  PRIMARY KEY (TKEY, ID_WIKIDATA)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_KEY
SELECT LEFT(TRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(x.LBL), '(*UCP)[^[:alnum:] ]+', ' '), ' +', ' ')), 300), x.ID_WIKIDATA
FROM (
  SELECT s.ID_WIKIDATA, i.LABEL_EN AS LBL FROM TMP_SONG_ITEM s JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = s.ID_WIKIDATA
  UNION ALL
  SELECT s.ID_WIKIDATA, JSON_UNQUOTE(JSON_EXTRACT(i.LABELS_JSON, '$.fr')) FROM TMP_SONG_ITEM s JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = s.ID_WIKIDATA
) x
WHERE x.LBL IS NOT NULL AND x.LBL <> 'null';

-- Song years (P577) and performer keys (P175 target, English and French label, person or item).
CREATE TEMPORARY TABLE TMP_SONG_YEAR (ID_WIKIDATA varchar(50) NOT NULL, YR smallint NOT NULL, PRIMARY KEY (ID_WIKIDATA, YR))
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_YEAR
SELECT st.ID_WIKIDATA, t.YEAR_VALUE FROM T_WC_WIKIDATA_STATEMENT st
JOIN TMP_SONG_ITEM s ON s.ID_WIKIDATA = st.ID_WIKIDATA
JOIN T_WC_WIKIDATA_TIME_VALUE t ON t.ID_STATEMENT = st.ID_STATEMENT
WHERE st.ID_PROPERTY = 'P577' AND st.DELETED = 0 AND t.YEAR_VALUE IS NOT NULL;

CREATE TEMPORARY TABLE TMP_SONG_PERF (ID_WIKIDATA varchar(50) NOT NULL, PKEY varchar(300) NOT NULL, PRIMARY KEY (ID_WIKIDATA, PKEY))
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_PERF
SELECT x.ID_WIKIDATA,
       LEFT(REGEXP_REPLACE(TRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(x.LBL), '(*UCP)[^[:alnum:] ]+', ' '), ' +', ' ')), '^the ', ''), 300)
FROM (
  SELECT st.ID_WIKIDATA, COALESCE(p.LABEL_EN, i.LABEL_EN) AS LBL
  FROM T_WC_WIKIDATA_STATEMENT st JOIN TMP_SONG_ITEM s ON s.ID_WIKIDATA = st.ID_WIKIDATA
  JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
  LEFT JOIN T_WC_WIKIDATA_PERSON p ON p.ID_WIKIDATA = v.ID_ITEM
  LEFT JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = v.ID_ITEM
  WHERE st.ID_PROPERTY = 'P175' AND st.DELETED = 0
  UNION ALL
  SELECT st.ID_WIKIDATA, JSON_UNQUOTE(JSON_EXTRACT(COALESCE(p.LABELS_JSON, i.LABELS_JSON), '$.fr'))
  FROM T_WC_WIKIDATA_STATEMENT st JOIN TMP_SONG_ITEM s ON s.ID_WIKIDATA = st.ID_WIKIDATA
  JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
  LEFT JOIN T_WC_WIKIDATA_PERSON p ON p.ID_WIKIDATA = v.ID_ITEM
  LEFT JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = v.ID_ITEM
  WHERE st.ID_PROPERTY = 'P175' AND st.DELETED = 0
) x
WHERE x.LBL IS NOT NULL AND x.LBL <> 'null';

SELECT 'title keys' AS WHAT, COUNT(*) AS N FROM TMP_SONG_KEY
UNION ALL SELECT 'distinct title keys', COUNT(DISTINCT TKEY) FROM TMP_SONG_KEY
UNION ALL SELECT 'songs with a year', COUNT(DISTINCT ID_WIKIDATA) FROM TMP_SONG_YEAR
UNION ALL SELECT 'songs with a performer label', COUNT(DISTINCT ID_WIKIDATA) FROM TMP_SONG_PERF;

-- The rows Claude read, with their keys.
CREATE TEMPORARY TABLE TMP_WS (ID_ROW int NOT NULL PRIMARY KEY, LANG varchar(2), TKEY varchar(300) NOT NULL, PKEY varchar(300),
  SONG_YEAR smallint, KEY (TKEY)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_WS
SELECT ID_ROW, LANG,
       LEFT(TRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(SONG_TITLE), '(*UCP)[^[:alnum:] ]+', ' '), ' +', ' ')), 300),
       NULLIF(LEFT(REGEXP_REPLACE(TRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(PERFORMER), '(*UCP)[^[:alnum:] ]+', ' '), ' +', ' ')), '^the ', ''), 300), ''),
       SONG_YEAR
FROM T_WC_T2S_WIKIPEDIA_SONG WHERE COALESCE(DELETED, 0) = 0;

-- Candidates per row.
CREATE TEMPORARY TABLE TMP_CAND (ID_ROW int NOT NULL, ID_WIKIDATA varchar(50) NOT NULL, PERF_OK tinyint NOT NULL, YEAR_OK tinyint NOT NULL,
  PRIMARY KEY (ID_ROW, ID_WIKIDATA)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_CAND
SELECT w.ID_ROW, k.ID_WIKIDATA,
       EXISTS (SELECT 1 FROM TMP_SONG_PERF p WHERE p.ID_WIKIDATA = k.ID_WIKIDATA AND p.PKEY = w.PKEY),
       EXISTS (SELECT 1 FROM TMP_SONG_YEAR y WHERE y.ID_WIKIDATA = k.ID_WIKIDATA AND y.YR = w.SONG_YEAR)
FROM TMP_WS w JOIN TMP_SONG_KEY k ON k.TKEY = w.TKEY
GROUP BY w.ID_ROW, k.ID_WIKIDATA;

CREATE TEMPORARY TABLE TMP_ROWSTAT (ID_ROW int NOT NULL PRIMARY KEY, NCAND int NOT NULL, NPERF int NOT NULL, NPERF_YEAR int NOT NULL, NYEAR int NOT NULL)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_ROWSTAT
SELECT w.ID_ROW, COUNT(c.ID_WIKIDATA), COALESCE(SUM(c.PERF_OK), 0), COALESCE(SUM(c.PERF_OK AND c.YEAR_OK), 0), COALESCE(SUM(c.YEAR_OK), 0)
FROM TMP_WS w LEFT JOIN TMP_CAND c ON c.ID_ROW = w.ID_ROW
GROUP BY w.ID_ROW;

-- 2. Outcome of the rule, per language of the page.
SELECT w.LANG,
       CASE WHEN r.NCAND = 0 THEN '1 no song with that title'
            WHEN r.NCAND = 1 THEN '2 one candidate: matched'
            WHEN r.NPERF = 1 THEN '3 several, one with the performer: matched'
            WHEN r.NPERF > 1 AND r.NPERF_YEAR = 1 THEN '4 several with the performer, one with the year: matched'
            WHEN r.NPERF = 0 AND r.NYEAR = 1 THEN '5 several, no performer match, one with the year: matched'
            ELSE '6 several, unresolved' END AS OUTCOME,
       COUNT(*) AS ROWS_
FROM TMP_WS w JOIN TMP_ROWSTAT r ON r.ID_ROW = w.ID_ROW
GROUP BY w.LANG, OUTCOME ORDER BY w.LANG, OUTCOME;

-- 3. Precision proxy for single-candidate matches: when both sides know a performer, do they agree?
SELECT CASE WHEN w.PKEY IS NULL THEN 'page gives no performer'
            WHEN NOT EXISTS (SELECT 1 FROM TMP_SONG_PERF p WHERE p.ID_WIKIDATA = c.ID_WIKIDATA) THEN 'item has no P175'
            WHEN c.PERF_OK = 1 THEN 'performers agree'
            ELSE 'performers differ' END AS CHECK_,
       COUNT(*) AS ROWS_
FROM TMP_WS w JOIN TMP_ROWSTAT r ON r.ID_ROW = w.ID_ROW AND r.NCAND = 1
JOIN TMP_CAND c ON c.ID_ROW = w.ID_ROW
GROUP BY CHECK_ ORDER BY CHECK_;

-- 4. Samples: single-candidate rows whose performers differ, most frequent titles left without a candidate,
--    and the most frequent unresolved titles.
SELECT ws.SONG_TITLE, ws.PERFORMER, c.ID_WIKIDATA, i.LABEL_EN AS ITEM_LABEL,
       (SELECT GROUP_CONCAT(p.PKEY SEPARATOR ' | ') FROM TMP_SONG_PERF p WHERE p.ID_WIKIDATA = c.ID_WIKIDATA) AS ITEM_PERFORMERS
FROM TMP_WS w JOIN TMP_ROWSTAT r ON r.ID_ROW = w.ID_ROW AND r.NCAND = 1
JOIN TMP_CAND c ON c.ID_ROW = w.ID_ROW AND c.PERF_OK = 0
JOIN T_WC_T2S_WIKIPEDIA_SONG ws ON ws.ID_ROW = w.ID_ROW
JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = c.ID_WIKIDATA
WHERE w.PKEY IS NOT NULL AND EXISTS (SELECT 1 FROM TMP_SONG_PERF p WHERE p.ID_WIKIDATA = c.ID_WIKIDATA)
ORDER BY ws.ID_ROW LIMIT 30;

SELECT w.TKEY, COUNT(*) AS ROWS_, MIN(ws.PERFORMER) AS A_PERFORMER
FROM TMP_WS w JOIN TMP_ROWSTAT r ON r.ID_ROW = w.ID_ROW AND r.NCAND = 0
JOIN T_WC_T2S_WIKIPEDIA_SONG ws ON ws.ID_ROW = w.ID_ROW
GROUP BY w.TKEY ORDER BY ROWS_ DESC LIMIT 30;

SELECT w.TKEY, COUNT(*) AS ROWS_, MAX(r.NCAND) AS CANDIDATES
FROM TMP_WS w JOIN TMP_ROWSTAT r ON r.ID_ROW = w.ID_ROW
WHERE r.NCAND > 1 AND NOT (r.NPERF = 1 OR (r.NPERF > 1 AND r.NPERF_YEAR = 1) OR (r.NPERF = 0 AND r.NYEAR = 1))
GROUP BY w.TKEY ORDER BY ROWS_ DESC LIMIT 30;
