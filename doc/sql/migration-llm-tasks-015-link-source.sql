-- LLM-TASKS-015: where a movie-topic link and a movie-place link come from.
--
-- Until now T_WC_T2S_MOVIE_TOPIC held only the TMDb keywords of a movie, and
-- T_WC_T2S_MOVIE_LOCATION only its Wikidata places (P840 narrative, P915 filming), so neither
-- needed to say so. tmdb-movie-preprocess 1.1.118 adds links read by Claude in the IMSDb
-- screenplays (tables T_WC_IMSDB_SCRIPT_TOPIC and T_WC_IMSDB_SCRIPT_PLACE of
-- imsdb-scripts-to-tmdb): the themes of confidence high (process 79) and the main settings, as
-- narrative places (process 72, step 3c-bis). The new column SOURCE tells them apart:
--   T_WC_T2S_MOVIE_TOPIC.SOURCE     'tmdb' (default, every existing row) or 'screenplay'
--   T_WC_T2S_MOVIE_LOCATION.SOURCE  'wikidata' (default, every existing row) or 'screenplay'
-- Both processes skip the screenplay links, and say so in their log, while the column is missing.
-- The series and episode junctions are not changed: screenplays are those of movies.
--
-- To be run by Philippe (DDL), once, and it can be run again (IF NOT EXISTS).
-- Run it while tmdb-movie-preprocess is NOT running: process 72 builds the place junction
-- LIKE the served table, then swaps it in. An ALTER that falls between its CREATE and its
-- RENAME is lost with the old table; the next run would then log "screenplay settings
-- skipped", and running this file again repairs it.

ALTER TABLE T_WC_T2S_MOVIE_TOPIC
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'tmdb' COMMENT 'tmdb: keyword of the movie on TMDb. screenplay: theme read by Claude in the IMSDb screenplay, confidence high (T_WC_IMSDB_SCRIPT_TOPIC)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

ALTER TABLE T_WC_T2S_MOVIE_LOCATION
  ADD COLUMN IF NOT EXISTS SOURCE varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P840 or P915 of the movie. screenplay: main setting read by Claude in the IMSDb screenplay (T_WC_IMSDB_SCRIPT_PLACE)',
  ADD KEY IF NOT EXISTS SOURCE (SOURCE);

SELECT SOURCE, COUNT(*) AS MOVIE_TOPIC_LINKS FROM T_WC_T2S_MOVIE_TOPIC GROUP BY SOURCE;
SELECT LOCATION_ROLE, SOURCE, COUNT(*) AS MOVIE_LOCATION_LINKS FROM T_WC_T2S_MOVIE_LOCATION GROUP BY LOCATION_ROLE, SOURCE;

-- information_schema last: phpMyAdmin switches the current database on such a query, and the
-- unqualified table names above would then fail.
SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'SOURCE'
   AND TABLE_NAME IN ('T_WC_T2S_MOVIE_TOPIC', 'T_WC_T2S_MOVIE_LOCATION');
