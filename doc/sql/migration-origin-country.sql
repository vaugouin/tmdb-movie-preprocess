-- =============================================================================
-- Migration: origin country of movies and series (TMDb `origin_country`)
--
-- WHY (TMDB-CRAWLER-036, TMDB-MOVIE-PREPROCESS-083, FASTAPI-TEXT2SQL-449)
-- ------------------------------------------------------------------
-- "French films" names the work's own country. The base stores only the production
-- countries, which also hold every country that co-financed the work: A Separation,
-- Hot Fuzz, Terminator 2 and CODA all have FR among theirs, and the judge campaign of
-- 2026-12-13 scored those answers KO. TMDb returns the work's own country in
-- `origin_country` (a list of ISO 3166-1 codes, movies and TV), which nothing stored.
--
-- WHAT
-- ----
-- Four tables, each a copy of the structure of its production-country twin (same
-- columns, same indexes): the TMDb layer, written by tmdb-crawler on every movie and
-- series it reads, and the T2S layer, rebuilt from it by tmdb-movie-preprocess
-- processes 85 and 86. IF NOT EXISTS: process 85 / 86 creates the T2S table itself on
-- its first swap if this file has not run, so the order of the two is free.
--
-- FILLING
-- -------
-- No backfill script: the crawler re-reads every record older than 30 days (processes
-- 22 and 28), so the TMDb tables fill within a month of the crawler update, and the
-- T2S tables at each preprocess run after that. Until then the API keeps reading the
-- nationality from production country and original language (FASTAPI-TEXT2SQL-449,
-- step 1).
--
-- RUN (voie 2, DDL):
--   cd ~/docker/tmdb-movie-preprocess && git pull
--   ~/docker/tools/runsqlvaugouindb.sh ~/docker/tmdb-movie-preprocess/doc/sql/migration-origin-country.sql
-- then structurevaugouindb.sh (z-structure) to refresh the *-tables.sql dumps.
-- =============================================================================

CREATE TABLE IF NOT EXISTS T_WC_TMDB_MOVIE_ORIGIN_COUNTRY LIKE T_WC_TMDB_MOVIE_PRODUCTION_COUNTRY;
CREATE TABLE IF NOT EXISTS T_WC_TMDB_SERIE_ORIGIN_COUNTRY LIKE T_WC_TMDB_SERIE_PRODUCTION_COUNTRY;
CREATE TABLE IF NOT EXISTS T_WC_T2S_MOVIE_ORIGIN_COUNTRY LIKE T_WC_T2S_MOVIE_PRODUCTION_COUNTRY;
CREATE TABLE IF NOT EXISTS T_WC_T2S_SERIE_ORIGIN_COUNTRY LIKE T_WC_T2S_SERIE_PRODUCTION_COUNTRY;

SELECT TABLE_NAME, TABLE_ROWS
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME IN ('T_WC_TMDB_MOVIE_ORIGIN_COUNTRY', 'T_WC_TMDB_SERIE_ORIGIN_COUNTRY',
                     'T_WC_T2S_MOVIE_ORIGIN_COUNTRY', 'T_WC_T2S_SERIE_ORIGIN_COUNTRY')
ORDER BY TABLE_NAME;
