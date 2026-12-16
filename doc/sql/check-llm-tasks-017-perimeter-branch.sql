-- LLM-TASKS-017: the screenplay branch of the place perimeter of process 72 (STR_LOCATION_DRIVING,
-- tmdb_preprocess_helpers.py, 1.1.179), played alone, read-only (route 1). Before the migration
-- migration-llm-tasks-017-wikidata-settings.sql of imsdb-scripts-to-tmdb, every item it returns is a
-- main setting matched by name, so a T2S place already: NEW_PLACES must be 0. After the migration and
-- the next wikidata-crawler run, NEW_PLACES counts the judged items the next process 72 brings in.

SELECT COUNT(*) AS BRANCH_ITEMS,
       SUM(l.ID_WIKIDATA IS NOT NULL) AS ALREADY_T2S_PLACES,
       SUM(l.ID_WIKIDATA IS NULL) AS NEW_PLACES
FROM (
  SELECT DISTINCT x.LOCATION_ID_WIKIDATA AS ID_WIKIDATA
  FROM T_WC_IMSDB_SCRIPT_PLACE x
  INNER JOIN T_WC_IMSDB_SCRIPT sc ON sc.ID_IMSDB_SCRIPT = x.ID_IMSDB_SCRIPT
  INNER JOIN T_WC_T2S_MOVIE mv ON mv.ID_MOVIE = sc.ID_MOVIE
  WHERE x.PLACE_SCOPE = 'main' AND x.LOCATION_ID_WIKIDATA LIKE 'Q%'
    AND COALESCE(x.DELETED, 0) = 0 AND COALESCE(sc.DELETED, 0) = 0 AND sc.MATCH_STATUS = 'matched'
    AND EXISTS (SELECT 1 FROM T_WC_WIKIDATA_ITEM wi WHERE wi.ID_WIKIDATA = x.LOCATION_ID_WIKIDATA)
) b
LEFT JOIN T_WC_T2S_LOCATION l ON l.ID_WIKIDATA = b.ID_WIKIDATA AND COALESCE(l.DELETED, 0) = 0;
