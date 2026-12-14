-- LLM-TASKS-015: state of the screenplay links in the T2S junctions, once the carry has run
-- (process 79 for the themes read in the IMSDb screenplays, step 3c-bis of process 72 for
-- their main settings). Read-only: one temporary table and SELECTs. Rerun at will, for
-- instance after a new reading of the scripts.
-- First carry, 2026-12-12: 2,246 theme links (1,037 movies, 707 topics), 326 place links.

-- ===== 1. Schema =====
-- Expected: 2 rows, defaults 'tmdb' and 'wikidata'.
SELECT TABLE_NAME, COLUMN_TYPE, COLUMN_DEFAULT, IS_NULLABLE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'SOURCE'
   AND TABLE_NAME IN ('T_WC_T2S_MOVIE_TOPIC', 'T_WC_T2S_MOVIE_LOCATION');
-- The columns of the two junctions: no column can hold the quote of a script (the quote is
-- text under copyright and stays in the T_WC_IMSDB_SCRIPT_* tables).
SELECT TABLE_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION SEPARATOR ', ') AS COLUMNS_OF_THE_JUNCTION
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ('T_WC_T2S_MOVIE_TOPIC', 'T_WC_T2S_MOVIE_LOCATION')
 GROUP BY TABLE_NAME;

-- ===== 2. Themes: T_WC_T2S_MOVIE_TOPIC =====
SELECT SOURCE, COUNT(*) AS LINKS, COUNT(DISTINCT ID_MOVIE) AS MOVIES, COUNT(DISTINCT ID_TOPIC) AS TOPICS
  FROM T_WC_T2S_MOVIE_TOPIC GROUP BY SOURCE;

-- The links the facts give today, with the rule of process 79: theme of confidence high on a
-- living keyword topic, script still matched to its movie, movie in T2S, not adult, with a
-- Wikidata id.
DROP TEMPORARY TABLE IF EXISTS tmp_check_link;
CREATE TEMPORARY TABLE tmp_check_link (ID_MOVIE INT NOT NULL, ID_TOPIC INT NOT NULL, PRIMARY KEY (ID_MOVIE, ID_TOPIC)) ENGINE=InnoDB;
INSERT IGNORE INTO tmp_check_link (ID_MOVIE, ID_TOPIC)
SELECT s.ID_MOVIE, t.ID_TOPIC
FROM T_WC_IMSDB_SCRIPT_TOPIC x
INNER JOIN T_WC_IMSDB_SCRIPT s ON s.ID_IMSDB_SCRIPT = x.ID_IMSDB_SCRIPT
INNER JOIN T_WC_T2S_TOPIC t ON t.ID_RECORD = x.ID_KEYWORD AND t.TOPIC_SOURCE = 'keyword'
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = s.ID_MOVIE
INNER JOIN T_WC_TMDB_MOVIE tm ON tm.ID_MOVIE = s.ID_MOVIE
WHERE x.CONFIDENCE = 'high' AND x.ID_KEYWORD > 0
  AND COALESCE(x.DELETED, 0) = 0 AND COALESCE(s.DELETED, 0) = 0 AND COALESCE(t.DELETED, 0) = 0
  AND s.MATCH_STATUS = 'matched'
  AND tm.ADULT = 0 AND tm.ID_WIKIDATA IS NOT NULL AND tm.ID_WIKIDATA <> '';
SELECT COUNT(*) AS LINKS_THE_FACTS_GIVE FROM tmp_check_link;

-- Expected 0 right after a run of process 79. Later in the day it can rise until the next run:
-- a topic created by process 3 since then, or rewritten by it (process 3 deletes every link of
-- a topic it rewrites, process 79 puts the screenplay ones back the same night).
SELECT COUNT(*) AS LINKS_THE_FACTS_GIVE_THAT_THE_MOVIE_LACKS
  FROM tmp_check_link v
  LEFT JOIN T_WC_T2S_MOVIE_TOPIC mt ON mt.ID_MOVIE = v.ID_MOVIE AND mt.ID_TOPIC = v.ID_TOPIC
 WHERE mt.ID_MOVIE IS NULL;
-- Expected 0: a screenplay link the facts do not give.
SELECT COUNT(*) AS SCREENPLAY_LINKS_THE_FACTS_DO_NOT_GIVE
  FROM T_WC_T2S_MOVIE_TOPIC mt
  LEFT JOIN tmp_check_link v ON v.ID_MOVIE = mt.ID_MOVIE AND v.ID_TOPIC = mt.ID_TOPIC
 WHERE mt.SOURCE = 'screenplay' AND v.ID_MOVIE IS NULL;
-- Expected 0: a screenplay link never doubles a link the movie has.
SELECT COUNT(*) AS PAIRS_HELD_TWICE_WITH_A_SCREENPLAY_ROW FROM (
  SELECT ID_MOVIE, ID_TOPIC FROM T_WC_T2S_MOVIE_TOPIC GROUP BY ID_MOVIE, ID_TOPIC
  HAVING COUNT(*) > 1 AND SUM(SOURCE = 'screenplay') > 0) d;
-- Expected 0 and 0: in a topic that holds a screenplay link, DISPLAY_ORDER runs from 1 to the
-- number of links, and MOVIE_COUNT is that number.
SELECT COUNT(*) AS TOPICS_WITH_A_SCREENPLAY_LINK,
       COALESCE(SUM(x.N <> x.MX OR x.N <> x.DN), 0) AS TOPICS_WITH_A_BROKEN_RANK,
       COALESCE(SUM(x.N <> x.MOVIE_COUNT), 0) AS TOPICS_WITH_A_WRONG_MOVIE_COUNT
  FROM (SELECT mt.ID_TOPIC, t.MOVIE_COUNT, COUNT(*) AS N, MAX(mt.DISPLAY_ORDER) AS MX,
               COUNT(DISTINCT mt.DISPLAY_ORDER) AS DN
          FROM T_WC_T2S_MOVIE_TOPIC mt
         INNER JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC
         WHERE mt.ID_TOPIC IN (SELECT ID_TOPIC FROM T_WC_T2S_MOVIE_TOPIC WHERE SOURCE = 'screenplay')
         GROUP BY mt.ID_TOPIC, t.MOVIE_COUNT) x;

-- The topics that gained the most movies from the screenplays.
SELECT t.TOPIC_NAME, t.MOVIE_COUNT, COUNT(*) AS MOVIES_FROM_SCREENPLAYS
  FROM T_WC_T2S_MOVIE_TOPIC mt
 INNER JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC
 WHERE mt.SOURCE = 'screenplay'
 GROUP BY t.ID_TOPIC, t.TOPIC_NAME, t.MOVIE_COUNT
 ORDER BY MOVIES_FROM_SCREENPLAYS DESC, t.TOPIC_NAME LIMIT 15;
-- One movie as a sample: JFK (ID_MOVIE 820). Expected: criminal trial, government conspiracy
-- and government cover-up among its screenplay themes.
SELECT t.TOPIC_NAME, mt.SOURCE, mt.DISPLAY_ORDER, t.MOVIE_COUNT
  FROM T_WC_T2S_MOVIE_TOPIC mt
 INNER JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC
 WHERE mt.ID_MOVIE = 820 AND mt.SOURCE = 'screenplay' ORDER BY t.TOPIC_NAME;

-- ===== 3. Main settings: T_WC_T2S_MOVIE_LOCATION =====
SELECT LOCATION_ROLE, SOURCE, COUNT(*) AS LINKS, COUNT(DISTINCT ID_MOVIE) AS MOVIES, COUNT(DISTINCT ID_LOCATION) AS PLACES
  FROM T_WC_T2S_MOVIE_LOCATION GROUP BY LOCATION_ROLE, SOURCE;
-- Movies whose only narrative places come from their screenplay (74 on the first carry).
SELECT COUNT(*) AS MOVIES_WHOSE_ONLY_NARRATIVE_PLACES_COME_FROM_THE_SCREENPLAY FROM (
  SELECT ID_MOVIE FROM T_WC_T2S_MOVIE_LOCATION WHERE LOCATION_ROLE = 'narrative'
   GROUP BY ID_MOVIE HAVING SUM(SOURCE = 'wikidata') = 0) x;
-- Expected 0 and 0: a screenplay place link is always a narrative place, on a living place.
SELECT COALESCE(SUM(ml.LOCATION_ROLE <> 'narrative'), 0) AS SCREENPLAY_PLACE_LINKS_NOT_NARRATIVE,
       COALESCE(SUM(l.ID_LOCATION IS NULL OR l.DELETED <> 0), 0) AS SCREENPLAY_PLACE_LINKS_ON_A_PLACE_NOT_LIVING
  FROM T_WC_T2S_MOVIE_LOCATION ml
  LEFT JOIN T_WC_T2S_LOCATION l ON l.ID_LOCATION = ml.ID_LOCATION
 WHERE ml.SOURCE = 'screenplay';
-- Expected 0 right after a run of process 72: a main setting of a matched script, on a living
-- place, that the movie does not have as a narrative place (from Wikidata or the screenplay).
SELECT COUNT(*) AS MAIN_SETTINGS_THE_MOVIE_LACKS FROM (
  SELECT DISTINCT s.ID_MOVIE, loc.ID_LOCATION
    FROM T_WC_IMSDB_SCRIPT_PLACE x
   INNER JOIN T_WC_IMSDB_SCRIPT s ON s.ID_IMSDB_SCRIPT = x.ID_IMSDB_SCRIPT
   INNER JOIN T_WC_T2S_MOVIE w ON w.ID_MOVIE = s.ID_MOVIE
   INNER JOIN T_WC_T2S_LOCATION loc ON loc.ID_WIKIDATA = x.LOCATION_ID_WIKIDATA AND loc.DELETED = 0
   WHERE x.PLACE_SCOPE = 'main' AND x.LOCATION_ID_WIKIDATA IS NOT NULL
     AND COALESCE(x.DELETED, 0) = 0 AND COALESCE(s.DELETED, 0) = 0 AND s.MATCH_STATUS = 'matched') v
  LEFT JOIN T_WC_T2S_MOVIE_LOCATION ml
    ON ml.ID_MOVIE = v.ID_MOVIE AND ml.ID_LOCATION = v.ID_LOCATION AND ml.LOCATION_ROLE = 'narrative'
 WHERE ml.ID_MOVIE IS NULL;
-- The same sample: the places of JFK. Expected: New Orleans as a narrative place.
SELECT l.LOCATION_NAME, ml.LOCATION_ROLE, ml.SOURCE
  FROM T_WC_T2S_MOVIE_LOCATION ml
 INNER JOIN T_WC_T2S_LOCATION l ON l.ID_LOCATION = ml.ID_LOCATION
 WHERE ml.ID_MOVIE = 820 ORDER BY ml.LOCATION_ROLE, l.LOCATION_NAME;
