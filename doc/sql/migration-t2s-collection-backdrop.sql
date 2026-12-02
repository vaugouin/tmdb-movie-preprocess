-- migration-t2s-collection-backdrop.sql. DDL: run by Philippe (voie 2).
--
-- Adds BACKDROP_PATH to T_WC_T2S_COLLECTION: the wide image of a TMDb collection
-- (T_WC_TMDB_COLLECTION.BACKDROP_PATH), shown at the bottom of the collection page of the web
-- front, which is now served from the read-model through the API. Same type and key as in the
-- source table. NULL for the collections that do not come from a TMDb collection.
--
-- The nightly copy "Copying from TMDB_COLLECTION to T2S_COLLECTION" of tmdb-movie-preprocess.py
-- writes the column as soon as it exists, and ignores it before: code and migration can be
-- deployed in any order. The UPDATE below fills it at once, without waiting for the next copy.

ALTER TABLE T_WC_T2S_COLLECTION
  ADD COLUMN BACKDROP_PATH varchar(200) DEFAULT NULL AFTER POSTER_PATH,
  ADD KEY BACKDROP_PATH (BACKDROP_PATH);

UPDATE T_WC_T2S_COLLECTION t
JOIN T_WC_TMDB_COLLECTION c ON c.ID_COLLECTION = t.ID_RECORD
SET t.BACKDROP_PATH = c.BACKDROP_PATH
WHERE t.COLLECTION_SOURCE = 'collection';

SELECT COUNT(*) AS TMDB_COLLECTIONS,
       SUM(BACKDROP_PATH IS NOT NULL AND BACKDROP_PATH <> '') AS WITH_BACKDROP
FROM T_WC_T2S_COLLECTION
WHERE COLLECTION_SOURCE = 'collection';
