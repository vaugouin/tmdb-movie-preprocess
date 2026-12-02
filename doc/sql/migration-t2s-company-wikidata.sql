-- migration-t2s-company-wikidata.sql. DDL: run by Philippe (voie 2).
--
-- Adds to T_WC_T2S_COMPANY two columns the company page of the web front reads, so that the page
-- can be served from the read-model through the API, with no access to T_WC_TMDB_COMPANY:
--
--   ID_WIKIDATA            Wikidata item of the company (T_WC_TMDB_COMPANY.ID_WIKIDATA), the key of
--                          the Wikidata and Wikipedia blocks of the page.
--   TIM_CREDITS_COMPLETED  Date the record was last completed from TMDb
--                          (T_WC_TMDB_COMPANY.TIM_CREDITS_COMPLETED), shown as "record updated".
--
-- Same types and keys as in the source table. The nightly rebuild of T_WC_T2S_COMPANY (step
-- "Copying from TMDB_COMPANY to T2S_COMPANY" of tmdb-movie-preprocess.py) copies both columns as
-- soon as they exist, and ignores them before: code and migration can be deployed in any order.
-- The UPDATE below fills them at once, without waiting for the next rebuild.

ALTER TABLE T_WC_T2S_COMPANY
  ADD COLUMN ID_WIKIDATA varchar(50) DEFAULT NULL AFTER ID_PARENT,
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL AFTER TIM_CREDITS_DOWNLOADED,
  ADD KEY ID_WIKIDATA (ID_WIKIDATA),
  ADD KEY TIM_CREDITS_COMPLETED (TIM_CREDITS_COMPLETED);

UPDATE T_WC_T2S_COMPANY t
JOIN T_WC_TMDB_COMPANY c ON c.ID_COMPANY = t.ID_COMPANY
SET t.ID_WIKIDATA = c.ID_WIKIDATA,
    t.TIM_CREDITS_COMPLETED = c.TIM_CREDITS_COMPLETED;

SELECT COUNT(*) AS COMPANIES,
       SUM(ID_WIKIDATA IS NOT NULL AND ID_WIKIDATA <> '') AS WITH_WIKIDATA,
       SUM(TIM_CREDITS_COMPLETED IS NOT NULL) AS WITH_COMPLETED_DATE
FROM T_WC_T2S_COMPANY;
