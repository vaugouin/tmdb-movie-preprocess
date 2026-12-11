-- Why the viewing-country selector of the web front is empty (2026-12-11).
-- The API /countries endpoint reads T_WC_T2S_COUNTRY, rebuilt by process 76 (page details)
-- from T_WC_COUNTRY. Read-only.
SELECT COUNT(*) AS t2s_country_rows FROM T_WC_T2S_COUNTRY;
SELECT COUNT(*) AS wc_country_rows, SUM(COALESCE(DELETED,0)=0) AS wc_country_not_deleted FROM T_WC_COUNTRY;
SELECT COUNT(*) AS t2s_movie_watch_provider_rows FROM T_WC_T2S_MOVIE_WATCH_PROVIDER;
SELECT VAR_NAME, VAR_VALUE FROM T_WC_SERVER_VARIABLE WHERE DELETED = 0 AND VAR_NAME LIKE '%pagedetails%' ORDER BY VAR_NAME;
