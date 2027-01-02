-- FASTAPI-TEXT2SQL-468: the best-known works of each version of a character.
-- Two columns on T_WC_T2S_CHARACTER_ITEM, filled by process 82 (step 6h) at its next run: the
-- ids of the five most popular movies and series Wikidata ties to the item, comma-separated,
-- most popular first, NULL when there is none. The API reads them instead of the Wikidata
-- statements, which the public demo does not hold.
-- Instant (no table rebuild), and can be run twice.
--
--   cd ~/docker/tmdb-movie-preprocess
--   git pull
--   ~/docker/tools/runsqlvaugouindb.sh ~/docker/tmdb-movie-preprocess/doc/sql/migration-468-character-item-works.sql

ALTER TABLE T_WC_T2S_CHARACTER_ITEM
  ADD COLUMN IF NOT EXISTS TOP_MOVIES varchar(100) DEFAULT NULL COMMENT 'Ids of the five most popular T2S movies tied to this item, comma-separated, most popular first' AFTER WORK_COUNT,
  ADD COLUMN IF NOT EXISTS TOP_SERIES varchar(100) DEFAULT NULL COMMENT 'Ids of the five most popular T2S series tied to this item, comma-separated, most popular first' AFTER TOP_MOVIES;

SHOW COLUMNS FROM T_WC_T2S_CHARACTER_ITEM;
