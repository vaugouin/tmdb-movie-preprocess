-- migration-t2s-provider-index.sql. DDL: run by Philippe (voie 2).
--
-- Adds KEY PROVIDER_COUNTRY (ID_PROVIDER, COUNTRY_CODE, <work id>) to the two watch provider
-- tables of the read-model. The provider page of the API (/providers/{id}) lists the
-- countries of one provider and its titles in one country; without this key each view reads
-- the whole table (12.0M movie rows, 1.8M series rows on 2026-12-02).
--
-- Process 76 rebuilds these tables with CREATE TABLE ... LIKE the live table, so the key,
-- once added here, survives every rebuild. A database built from scratch gets it from the
-- DDL of process 76 (tmdb_preprocess_helpers.py).
--
-- Do not run while process 76 is rebuilding the tables (tmdb-movie-preprocess-page-details.sh).

ALTER TABLE T_WC_T2S_MOVIE_WATCH_PROVIDER
  ADD KEY PROVIDER_COUNTRY (ID_PROVIDER, COUNTRY_CODE, ID_MOVIE);

ALTER TABLE T_WC_T2S_SERIE_WATCH_PROVIDER
  ADD KEY PROVIDER_COUNTRY (ID_PROVIDER, COUNTRY_CODE, ID_SERIE);

SHOW INDEX FROM T_WC_T2S_MOVIE_WATCH_PROVIDER WHERE Key_name = 'PROVIDER_COUNTRY';
SHOW INDEX FROM T_WC_T2S_SERIE_WATCH_PROVIDER WHERE Key_name = 'PROVIDER_COUNTRY';
