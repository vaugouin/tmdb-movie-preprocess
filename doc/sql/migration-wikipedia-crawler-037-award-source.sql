-- WIKIPEDIA-CRAWLER-037: where an award link and a nomination link come from.
--
-- Until now the six link tables of the awards and nominations held only Wikidata statements (P166
-- award received, written by process 44; P1411 nominated for, written by process 47), so they did
-- not need to say so. Claude now reads the awards sections of the Wikipedia pages (wikipedia-crawler,
-- awards_run.py, staging table T_WC_T2S_WIKIPEDIA_AWARD), and the results matched to an award we
-- hold will join these tables. The new column SOURCE tells them apart:
--   'wikidata'   default, every existing row
--   'wikipedia'  a result stated on the Wikipedia page of the work, that Wikidata does not give
--
-- This file only adds the column and its index: no row changes, and the processes in service keep
-- working (they name their columns, new rows get the default). DO NOT insert a 'wikipedia' row by
-- hand: process 44 still deletes every award row without a Wikidata statement, and process 47 the
-- nominations Wikidata does not give, until the version that leaves these rows alone is deployed.
--
-- To be run by Philippe (DDL), once, and it can be run again (IF NOT EXISTS). Run it while
-- tmdb-movie-preprocess is NOT running: each ALTER waits for the writes in progress on its table.
-- Until the next full refresh of pv8, its daily copy leaves these tables out (columns differ).
-- Then z-structure on the PC, to refresh the structure dumps.

ALTER TABLE T_WC_T2S_MOVIE_AWARD
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P166 of the movie. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_SERIE_AWARD
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P166 of the series. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_PERSON_AWARD
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P166 of the person. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_MOVIE_NOMINATION
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P1411 of the movie. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_SERIE_NOMINATION
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P1411 of the series. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_PERSON_NOMINATION
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P1411 of the person. wikipedia: result read by Claude in an awards section (T_WC_T2S_WIKIPEDIA_AWARD)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

-- Expected: six lines, all 'wikidata'.
SELECT 'MOVIE_AWARD' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_MOVIE_AWARD GROUP BY SOURCE
UNION ALL
SELECT 'SERIE_AWARD' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_SERIE_AWARD GROUP BY SOURCE
UNION ALL
SELECT 'PERSON_AWARD' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_PERSON_AWARD GROUP BY SOURCE
UNION ALL
SELECT 'MOVIE_NOMINATION' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_MOVIE_NOMINATION GROUP BY SOURCE
UNION ALL
SELECT 'SERIE_NOMINATION' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_SERIE_NOMINATION GROUP BY SOURCE
UNION ALL
SELECT 'PERSON_NOMINATION' AS LINK_TABLE, SOURCE, COUNT(*) AS LINKS FROM T_WC_T2S_PERSON_NOMINATION GROUP BY SOURCE;

-- information_schema last: phpMyAdmin switches the current database on such a query, and the
-- unqualified table names above would then fail. Expected: six lines.
SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'SOURCE'
   AND TABLE_NAME IN ('T_WC_T2S_MOVIE_AWARD', 'T_WC_T2S_SERIE_AWARD', 'T_WC_T2S_PERSON_AWARD', 'T_WC_T2S_MOVIE_NOMINATION', 'T_WC_T2S_SERIE_NOMINATION', 'T_WC_T2S_PERSON_NOMINATION')
 ORDER BY TABLE_NAME;
