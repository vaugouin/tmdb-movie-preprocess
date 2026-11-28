-- migration-t2s-movie-critic-scores.sql (TMDB-MOVIE-PREPROCESS-076). DDL: run by Philippe (voie 2).
--
-- Adds the critics scores to T_WC_T2S_MOVIE, so the text-to-SQL API (FASTAPI-TEXT2SQL-425) reads
-- one column per score instead of joining two sources and choosing between them in every query.
-- Filled by process 4 of tmdb-movie-preprocess.py (enrichment pass), on every run, over the whole
-- table:
--
--   RT_SCORE          Rotten Tomatoes Tomatometer, 0 to 100. OMDb first (T_WC_OMDB_TITLE.RT_SCORE,
--                     the current score); where OMDb has none, the figure the English Wikipedia page
--                     quoted (T_WC_T2S_MOVIE_RECEPTION.ROTTEN_TOMATOES_PCT, as of the date the page
--                     was written). Decided by Philippe on 2026-11-28; measured that day on the
--                     75,529 films read: OMDb 17,113, Wikipedia adds 9,270, and where both exist they
--                     differ by 0.6 point on average.
--   RT_SCORE_SOURCE   'omdb' or 'wikipedia', NULL when RT_SCORE is NULL.
--   METACRITIC_SCORE  Metacritic, 0 to 100, OMDb only (Ratings entry, else the Metascore field).
--
-- Columns are added AFTER IMDB_VOTES to sit with the audience ratings. Nothing else changes.

ALTER TABLE T_WC_T2S_MOVIE
  ADD COLUMN RT_SCORE tinyint(3) unsigned DEFAULT NULL COMMENT 'Rotten Tomatoes 0-100: OMDb, else the figure quoted by the English Wikipedia page' AFTER IMDB_VOTES,
  ADD COLUMN RT_SCORE_SOURCE varchar(10) DEFAULT NULL COMMENT 'omdb or wikipedia' AFTER RT_SCORE,
  ADD COLUMN METACRITIC_SCORE tinyint(3) unsigned DEFAULT NULL COMMENT 'Metacritic 0-100, from OMDb' AFTER RT_SCORE_SOURCE,
  ADD KEY RT_SCORE (RT_SCORE),
  ADD KEY METACRITIC_SCORE (METACRITIC_SCORE);

SELECT COLUMN_NAME, COLUMN_TYPE, COLLATION_NAME, COLUMN_COMMENT
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'T_WC_T2S_MOVIE'
  AND COLUMN_NAME IN ('IMDB_VOTES', 'RT_SCORE', 'RT_SCORE_SOURCE', 'METACRITIC_SCORE')
ORDER BY ORDINAL_POSITION;
