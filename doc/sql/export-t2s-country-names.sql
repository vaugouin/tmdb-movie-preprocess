-- Country codes and names (English, French) of T_WC_T2S_COUNTRY, to build the fallback list
-- the web front ships for an API that predates /countries (2026-12-11). Read-only.
SELECT CONCAT('CC|', COUNTRY_CODE, '|', COALESCE(COUNTRY_NAME_EN,''), '|', COALESCE(COUNTRY_NAME_FR,'')) AS line
FROM T_WC_T2S_COUNTRY ORDER BY COUNTRY_CODE;
