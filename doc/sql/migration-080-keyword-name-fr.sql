-- migration-080-keyword-name-fr.sql (TMDB-MOVIE-PREPROCESS-080). DDL plus a one-off fill, route 2
-- (Philippe), once, before the first run of processes 80 and 81. Rerunnable: the columns are
-- IF NOT EXISTS and the fill only touches keywords still without a French name.
-- Afterwards: structurevaugouindb.sh (z-structure).
--
-- What it adds to T_WC_TMDB_KEYWORD:
--   NAME_FR       the French name of the keyword, written by Claude (process 80). The single
--                 source of the French topic names: process 78 copies it into
--                 T_WC_T2S_TOPIC.TOPIC_NAME_FR for every keyword topic.
--   NAME_FR_FROM  the English NAME that NAME_FR translates. When TMDb renames a keyword, NAME
--                 and NAME_FR_FROM differ and process 80 translates it again; process 78 only
--                 copies a French name whose NAME_FR_FROM equals the topic's TOPIC_NAME.
--
-- The fill reuses the 2,000 French topic names process 78 already paid for on 2026-12-12 (it
-- translated topics directly before the translation moved upstream to the keywords), so
-- process 80 does not translate those keywords a second time.

ALTER TABLE T_WC_TMDB_KEYWORD
  ADD COLUMN IF NOT EXISTS `NAME_FR` varchar(250) DEFAULT NULL COMMENT 'French name, Claude (tmdb-movie-preprocess process 80)' AFTER `NAME`,
  ADD COLUMN IF NOT EXISTS `NAME_FR_FROM` varchar(250) DEFAULT NULL COMMENT 'the English NAME that NAME_FR translates' AFTER `NAME_FR`,
  ADD INDEX IF NOT EXISTS `NAME_FR` (`NAME_FR`);

UPDATE T_WC_TMDB_KEYWORD k
INNER JOIN T_WC_T2S_TOPIC t ON t.ID_RECORD = k.ID_KEYWORD AND t.TOPIC_SOURCE = 'keyword'
SET k.NAME_FR = t.TOPIC_NAME_FR, k.NAME_FR_FROM = t.TOPIC_NAME
WHERE t.TOPIC_NAME_FR IS NOT NULL AND t.TOPIC_NAME_FR <> ''
  AND BINARY t.TOPIC_NAME = BINARY k.NAME
  AND (k.NAME_FR IS NULL OR k.NAME_FR = '');

SELECT COUNT(*) AS N_KEYWORDS, SUM(NAME_FR IS NOT NULL) AS N_NAME_FR FROM T_WC_TMDB_KEYWORD;
