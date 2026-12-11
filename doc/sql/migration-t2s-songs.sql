-- Songs used in movies and series as T2S entities (TMDB-MOVIE-PREPROCESS-077; data chain
-- WIKIDATA-CRAWLER-037, WIKIPEDIA-CRAWLER-036). DDL and first load: to be run by Philippe (route 2).
-- Rerunnable: the tables are created only once, and the load replaces the rows of source
-- 'wikipedia_link' and 'wikidata' each time, so it can be run again after each Wikidata import
-- (the song items arrive through the seed of step 106) until a preprocess process takes it over.
-- Since 1.1.108 process 77 (T2S_SONG, f_buildsongtables) does that load on every run, with a wider
-- song cone, the performers and the matched Wikipedia rows: do not run the load below again, it would
-- drop the llm links until the next run of the process. The CREATE TABLE part stays the reference.
--
--   T_WC_T2S_SONG         one row per song or single (an item whose P31 falls under Q7366 song or
--                         Q134556 single in T_WC_WIKIDATA_SUBCLASS): title EN and FR, year (P577)
--   T_WC_T2S_MOVIE_SONG   movie x song, with where the link comes from (SOURCE):
--                           wikipedia_link  a link of a music section of the movie's Wikipedia page
--                                           (Soundtrack, Music, Songs, Musique, Bande originale...)
--                                           to the song's article, English or French page
--                           wikidata        P942 theme music, P2550 recording or performance of, or
--                                           P10664 featured track on the movie's Wikidata item
--                           llm             a song named without a link, read by Claude (later,
--                                           WIKIPEDIA-CRAWLER-036 step 2), with EVIDENCE
--   T_WC_T2S_SERIE_SONG   the same for series
-- The performer (P175) is not loaded yet: wikidata-crawler does not keep that property for cached
-- items (adding one costs a replay of about 23 h of step 106; decision pending, WIKIDATA-CRAWLER-037).
-- Measured on 2026-12-01 before the seed (wikipedia-crawler check-songs-wikidata-coverage-20261201.txt):
-- 784 songs or singles we hold are linked from English movie pages, 440 from French ones, 379 and 110
-- from series; 17,478 link targets of English movie pages were in no Wikidata table yet.

CREATE TABLE IF NOT EXISTS `T_WC_T2S_SONG` (
  `ID_SONG` int(11) NOT NULL AUTO_INCREMENT,
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `TITLE` varchar(500) DEFAULT NULL COMMENT 'English label of the Wikidata item',
  `TITLE_FR` varchar(500) DEFAULT NULL COMMENT 'French label, NULL when Wikidata has none',
  `SONG_KIND` varchar(10) DEFAULT NULL COMMENT 'song or single (single wins when both)',
  `RELEASE_YEAR` smallint(6) DEFAULT NULL COMMENT 'year of P577 publication date',
  `MOVIE_COUNT` int(11) DEFAULT NULL,
  `SERIE_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_SONG`),
  UNIQUE KEY `ID_WIKIDATA` (`ID_WIKIDATA`),
  KEY `TITLE` (`TITLE`(191)),
  KEY `TITLE_FR` (`TITLE_FR`(191)),
  KEY `RELEASE_YEAR` (`RELEASE_YEAR`),
  KEY `MOVIE_COUNT` (`MOVIE_COUNT`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_SONG` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE',
  `MOVIE_ID_WIKIDATA` varchar(20) NOT NULL,
  `ID_SONG` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_SONG.ID_SONG',
  `SONG_ID_WIKIDATA` varchar(20) NOT NULL,
  `SOURCE` varchar(20) NOT NULL COMMENT 'wikipedia_link, wikidata or llm',
  `LANG` varchar(2) DEFAULT NULL COMMENT 'language of the Wikipedia page for wikipedia_link and llm',
  `EVIDENCE` text DEFAULT NULL COMMENT 'clause of the page, for llm',
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_MOVIE_SONG` (`MOVIE_ID_WIKIDATA`,`SONG_ID_WIKIDATA`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_SONG` (`ID_SONG`),
  KEY `SONG_ID_WIKIDATA` (`SONG_ID_WIKIDATA`),
  KEY `SOURCE` (`SOURCE`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_SERIE_SONG` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_SERIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_SERIE.ID_SERIE',
  `SERIE_ID_WIKIDATA` varchar(20) NOT NULL,
  `ID_SONG` int(11) DEFAULT NULL,
  `SONG_ID_WIKIDATA` varchar(20) NOT NULL,
  `SOURCE` varchar(20) NOT NULL,
  `LANG` varchar(2) DEFAULT NULL,
  `EVIDENCE` text DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_SERIE_SONG` (`SERIE_ID_WIKIDATA`,`SONG_ID_WIKIDATA`),
  KEY `ID_SERIE` (`ID_SERIE`),
  KEY `ID_SONG` (`ID_SONG`),
  KEY `SONG_ID_WIKIDATA` (`SONG_ID_WIKIDATA`),
  KEY `SOURCE` (`SOURCE`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------------------------
-- Load. The song and single classes: the P279 closure under Q7366 and Q134556 (recursive CTE, one
-- root per statement, CAST of the id: see wikidata-crawler AGENTS.md on recursive CTEs here).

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

-- Floor: about 860 song classes and 35 single classes on 2026-12-01. Far fewer means the subclass
-- graph is missing and the load below would find almost nothing.
SELECT KIND, COUNT(*) AS CLASSES FROM TMP_SONG_CLASS GROUP BY KIND;

CREATE TEMPORARY TABLE TMP_SONG_ITEM (ID_WIKIDATA varchar(50) NOT NULL PRIMARY KEY, KIND varchar(10) NOT NULL)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_SONG_ITEM (ID_WIKIDATA, KIND)
SELECT st.ID_WIKIDATA, IF(MAX(c.KIND = 'single'), 'single', 'song')
FROM TMP_SONG_CLASS c
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_ITEM = c.ID_CLASS
JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_STATEMENT = v.ID_STATEMENT AND st.ID_PROPERTY = 'P31' AND st.DELETED = 0
GROUP BY st.ID_WIKIDATA;

-- The songs, with their labels and year.
INSERT INTO T_WC_T2S_SONG (ID_WIKIDATA, TITLE, TITLE_FR, SONG_KIND, RELEASE_YEAR, DELETED, DAT_CREAT, TIM_UPDATED)
SELECT s.ID_WIKIDATA, i.LABEL_EN,
       NULLIF(JSON_UNQUOTE(JSON_EXTRACT(i.LABELS_JSON, '$.fr')), 'null'),
       s.KIND,
       (SELECT MIN(t.YEAR_VALUE) FROM T_WC_WIKIDATA_STATEMENT st JOIN T_WC_WIKIDATA_TIME_VALUE t ON t.ID_STATEMENT = st.ID_STATEMENT
        WHERE st.ID_WIKIDATA = s.ID_WIKIDATA AND st.ID_PROPERTY = 'P577' AND st.DELETED = 0),
       0, CURDATE(), NOW()
FROM TMP_SONG_ITEM s
JOIN T_WC_WIKIDATA_ITEM i ON i.ID_WIKIDATA = s.ID_WIKIDATA
ON DUPLICATE KEY UPDATE TITLE = VALUES(TITLE), TITLE_FR = VALUES(TITLE_FR), SONG_KIND = VALUES(SONG_KIND),
  RELEASE_YEAR = VALUES(RELEASE_YEAR), DELETED = 0, TIM_UPDATED = NOW();

-- The links of the music sections of the Wikipedia pages (English and French) to a song we hold.
CREATE TEMPORARY TABLE TMP_SONG_LINK (WORK_ID_WIKIDATA varchar(50) NOT NULL, ITEM_TYPE varchar(20) NOT NULL,
  SONG_ID_WIKIDATA varchar(50) NOT NULL, LANG varchar(10) NOT NULL, PRIMARY KEY (WORK_ID_WIKIDATA, SONG_ID_WIKIDATA))
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_LINK
SELECT s.ID_WIKIDATA, s.ITEM_TYPE, l.TARGET_ID_WIKIDATA, s.LANG
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = s.ID_WIKIDATA AND l.LANG = s.LANG AND l.SECTION_DISPLAY_ORDER = s.DISPLAY_ORDER
JOIN TMP_SONG_ITEM si ON si.ID_WIKIDATA = l.TARGET_ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE IN ('movie', 'serie') AND s.LANG IN ('en', 'fr')
  AND LOWER(s.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
  AND COALESCE(l.DELETED, 0) = 0
ORDER BY s.LANG;   -- English first: INSERT IGNORE keeps the English row when both pages link the song

DELETE FROM T_WC_T2S_MOVIE_SONG WHERE SOURCE IN ('wikipedia_link', 'wikidata');
DELETE FROM T_WC_T2S_SERIE_SONG WHERE SOURCE IN ('wikipedia_link', 'wikidata');

INSERT IGNORE INTO T_WC_T2S_MOVIE_SONG (MOVIE_ID_WIKIDATA, SONG_ID_WIKIDATA, SOURCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)
SELECT WORK_ID_WIKIDATA, SONG_ID_WIKIDATA, 'wikipedia_link', LANG, 0, CURDATE(), NOW() FROM TMP_SONG_LINK WHERE ITEM_TYPE = 'movie';
INSERT IGNORE INTO T_WC_T2S_SERIE_SONG (SERIE_ID_WIKIDATA, SONG_ID_WIKIDATA, SOURCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)
SELECT WORK_ID_WIKIDATA, SONG_ID_WIKIDATA, 'wikipedia_link', LANG, 0, CURDATE(), NOW() FROM TMP_SONG_LINK WHERE ITEM_TYPE = 'serie';

-- Wikidata's own statements from the work to a song: theme music, recording of, featured track.
INSERT IGNORE INTO T_WC_T2S_MOVIE_SONG (MOVIE_ID_WIKIDATA, SONG_ID_WIKIDATA, SOURCE, DELETED, DAT_CREAT, TIM_UPDATED)
SELECT st.ID_WIKIDATA, v.ID_ITEM, 'wikidata', 0, CURDATE(), NOW()
FROM T_WC_WIKIDATA_STATEMENT st
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
JOIN TMP_SONG_ITEM si ON si.ID_WIKIDATA = v.ID_ITEM
JOIN T_WC_WIKIDATA_MOVIE m ON m.ID_WIKIDATA = st.ID_WIKIDATA
WHERE st.ID_PROPERTY IN ('P942', 'P2550', 'P10664') AND st.DELETED = 0;
INSERT IGNORE INTO T_WC_T2S_SERIE_SONG (SERIE_ID_WIKIDATA, SONG_ID_WIKIDATA, SOURCE, DELETED, DAT_CREAT, TIM_UPDATED)
SELECT st.ID_WIKIDATA, v.ID_ITEM, 'wikidata', 0, CURDATE(), NOW()
FROM T_WC_WIKIDATA_STATEMENT st
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
JOIN TMP_SONG_ITEM si ON si.ID_WIKIDATA = v.ID_ITEM
JOIN T_WC_WIKIDATA_SERIE s ON s.ID_WIKIDATA = st.ID_WIKIDATA
WHERE st.ID_PROPERTY IN ('P942', 'P2550', 'P10664') AND st.DELETED = 0;

-- Ids and counts (every ID_WIKIDATA column is utf8mb4_unicode_ci since the collation migration of 2026-11-30: no COLLATE on the join (forcing the other collation there stops either index from being used and the load of 2026-12-01 hung for hours on it)).
UPDATE T_WC_T2S_MOVIE_SONG ms JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = ms.MOVIE_ID_WIKIDATA
SET ms.ID_MOVIE = m.ID_MOVIE;
UPDATE T_WC_T2S_SERIE_SONG ss JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = ss.SERIE_ID_WIKIDATA
SET ss.ID_SERIE = s.ID_SERIE;
UPDATE T_WC_T2S_MOVIE_SONG ms JOIN T_WC_T2S_SONG s ON s.ID_WIKIDATA = ms.SONG_ID_WIKIDATA SET ms.ID_SONG = s.ID_SONG;
UPDATE T_WC_T2S_SERIE_SONG ss JOIN T_WC_T2S_SONG s ON s.ID_WIKIDATA = ss.SONG_ID_WIKIDATA SET ss.ID_SONG = s.ID_SONG;
UPDATE T_WC_T2S_SONG s SET
  s.MOVIE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_SONG ms WHERE ms.ID_SONG = s.ID_SONG AND ms.ID_MOVIE IS NOT NULL),
  s.SERIE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_SERIE_SONG ss WHERE ss.ID_SONG = s.ID_SONG AND ss.ID_SERIE IS NOT NULL);

SELECT 'songs' AS WHAT, COUNT(*) AS N FROM T_WC_T2S_SONG
UNION ALL SELECT CONCAT('movie links, ', SOURCE), COUNT(*) FROM T_WC_T2S_MOVIE_SONG GROUP BY SOURCE
UNION ALL SELECT 'movie links with ID_MOVIE', COUNT(*) FROM T_WC_T2S_MOVIE_SONG WHERE ID_MOVIE IS NOT NULL
UNION ALL SELECT CONCAT('series links, ', SOURCE), COUNT(*) FROM T_WC_T2S_SERIE_SONG GROUP BY SOURCE;
SELECT ID_WIKIDATA, TITLE, TITLE_FR, RELEASE_YEAR, MOVIE_COUNT, SERIE_COUNT FROM T_WC_T2S_SONG ORDER BY MOVIE_COUNT DESC LIMIT 20;
