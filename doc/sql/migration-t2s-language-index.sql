-- migration-t2s-language-index.sql. DDL: run by Philippe (voie 2).
--
-- Adds KEY LANGUAGE_PAGE (ORIGINAL_LANGUAGE, POPULARITY, <work id>) to T_WC_T2S_MOVIE and
-- T_WC_T2S_SERIE. The original-language page of the API (/languages/{code}) lists the titles
-- of one original language, most popular first, 50 at a time: with the single-column key
-- ORIGINAL_LANGUAGE each page of the 352k English movies read and sorted them all, 1.6 s per
-- page (2026-12-11, maintenance/analyze-keyword-language-pages.sql of fastapi-text2sql).
-- With this key a page reads its 50 rows in order.
--
-- These two tables are not rebuilt by a process, so the key, once added, stays.

ALTER TABLE T_WC_T2S_MOVIE
  ADD KEY LANGUAGE_PAGE (ORIGINAL_LANGUAGE, POPULARITY, ID_MOVIE);

ALTER TABLE T_WC_T2S_SERIE
  ADD KEY LANGUAGE_PAGE (ORIGINAL_LANGUAGE, POPULARITY, ID_SERIE);

SHOW INDEX FROM T_WC_T2S_MOVIE WHERE Key_name = 'LANGUAGE_PAGE';
SHOW INDEX FROM T_WC_T2S_SERIE WHERE Key_name = 'LANGUAGE_PAGE';
