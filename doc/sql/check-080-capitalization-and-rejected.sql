-- check-080-capitalization-and-rejected.sql: read-only (TMDB-MOVIE-PREPROCESS-080). Writes nothing.
-- Part A: French topic names where capitals would matter. TMDb keywords are lowercase, and
-- process 80 mostly keeps them so ("christmas" gives "noël", "aldi" stays "aldi"). A proper
-- noun is spotted here by the label of the keyword's Wikidata item: Wikidata writes common
-- nouns in lowercase and proper nouns with a capital, so a label whose first letter is a
-- capital marks a brand, holiday, place, person or work.
-- Part B: keywords rejected as topics, by usage today, to size a re-examination: process 81
-- only fills NULL flags, so a keyword rejected while little used is never looked at again.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- A1. Live topics by category: how many have a capitalized Wikidata label (proper noun), and
-- how many French names already carry a capital (the model capitalized some, not all).
SELECT COALESCE(k.CLASSIFIER_CATEGORY, '(none)') AS CATEGORY, COUNT(*) AS TOPICS,
       SUM(k.WIKIDATA_LABEL IS NOT NULL AND BINARY LEFT(k.WIKIDATA_LABEL, 1) <> BINARY LOWER(LEFT(k.WIKIDATA_LABEL, 1))) AS WD_LABEL_CAPITALIZED,
       SUM(BINARY t.TOPIC_NAME_FR <> BINARY LOWER(t.TOPIC_NAME_FR)) AS FR_HAS_CAPITAL,
       SUM(k.IS_PERSON = 1) AS IS_PERSON
FROM T_WC_T2S_TOPIC t
JOIN T_WC_TMDB_KEYWORD k ON k.ID_KEYWORD = t.ID_RECORD
WHERE t.TOPIC_SOURCE = 'keyword' AND COALESCE(t.DELETED, 0) = 0
GROUP BY CATEGORY
ORDER BY TOPICS DESC;

-- A2. Sample: up to 10 topics per category, most used first, whose Wikidata label is
-- capitalized and whose French name has no capital at all.
SELECT CATEGORY, ID_TOPIC, TOPIC_NAME, TOPIC_NAME_FR, WIKIDATA_LABEL, N_WORKS FROM (
    SELECT COALESCE(k.CLASSIFIER_CATEGORY, '(none)') AS CATEGORY, t.ID_TOPIC, t.TOPIC_NAME,
           t.TOPIC_NAME_FR, k.WIKIDATA_LABEL,
           COALESCE(t.MOVIE_COUNT, 0) + COALESCE(t.SERIE_COUNT, 0) AS N_WORKS,
           ROW_NUMBER() OVER (PARTITION BY k.CLASSIFIER_CATEGORY
                              ORDER BY COALESCE(t.MOVIE_COUNT, 0) + COALESCE(t.SERIE_COUNT, 0) DESC, t.ID_TOPIC) AS RN
    FROM T_WC_T2S_TOPIC t
    JOIN T_WC_TMDB_KEYWORD k ON k.ID_KEYWORD = t.ID_RECORD
    WHERE t.TOPIC_SOURCE = 'keyword' AND COALESCE(t.DELETED, 0) = 0
      AND k.WIKIDATA_LABEL IS NOT NULL
      AND BINARY LEFT(k.WIKIDATA_LABEL, 1) <> BINARY LOWER(LEFT(k.WIKIDATA_LABEL, 1))
      AND BINARY t.TOPIC_NAME_FR = BINARY LOWER(t.TOPIC_NAME_FR)
) x
WHERE RN <= 10
ORDER BY CATEGORY, N_WORKS DESC;

-- A3. The other way round: the 40 most used topics whose French name already has a capital.
SELECT t.ID_TOPIC, t.TOPIC_NAME, t.TOPIC_NAME_FR, k.CLASSIFIER_CATEGORY, k.WIKIDATA_LABEL,
       COALESCE(t.MOVIE_COUNT, 0) + COALESCE(t.SERIE_COUNT, 0) AS N_WORKS
FROM T_WC_T2S_TOPIC t
JOIN T_WC_TMDB_KEYWORD k ON k.ID_KEYWORD = t.ID_RECORD
WHERE t.TOPIC_SOURCE = 'keyword' AND COALESCE(t.DELETED, 0) = 0
  AND BINARY t.TOPIC_NAME_FR <> BINARY LOWER(t.TOPIC_NAME_FR)
ORDER BY N_WORKS DESC
LIMIT 40;

-- B1. Rejected keywords (USED_FOR_T2S_TOPIC = 0), places apart, by live usage today
-- (MOVIE_COUNT + SERIE_COUNT), split by creation before or after the offline pass of
-- 2026-03-25 (after it, the decision is process 81's).
SELECT CASE WHEN CLASSIFIER_CATEGORY = 'location' THEN 'location' ELSE 'not location' END AS KIND,
       CASE WHEN DAT_CREAT > '2026-03-25' THEN 'process 81' ELSE 'march pass' END AS DECIDED_BY,
       CASE WHEN N < 2 THEN 'a 0-1' WHEN N < 5 THEN 'b 2-4' WHEN N < 10 THEN 'c 5-9'
            WHEN N < 20 THEN 'd 10-19' WHEN N < 50 THEN 'e 20-49' ELSE 'f 50+' END AS USAGE_BAND,
       COUNT(*) AS KEYWORDS
FROM (SELECT ID_KEYWORD, CLASSIFIER_CATEGORY, DAT_CREAT,
             COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) AS N
      FROM T_WC_TMDB_KEYWORD
      WHERE COALESCE(DELETED, 0) = 0 AND USED_FOR_T2S_TOPIC = 0) x
GROUP BY KIND, DECIDED_BY, USAGE_BAND
ORDER BY KIND, DECIDED_BY, USAGE_BAND;

-- B2. Rejected non-place keywords used on 10 or more works, by category.
SELECT COALESCE(CLASSIFIER_CATEGORY, '(none)') AS CATEGORY, COUNT(*) AS KEYWORDS,
       SUM(COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) >= 50) AS USED_50_PLUS
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND USED_FOR_T2S_TOPIC = 0
  AND COALESCE(CLASSIFIER_CATEGORY, '') <> 'location'
  AND COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) >= 10
GROUP BY CATEGORY
ORDER BY KEYWORDS DESC;

-- B3. The 60 most used rejected non-place keywords.
SELECT ID_KEYWORD, NAME, NAME_FR, CLASSIFIER_CATEGORY, DAT_CREAT,
       COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) AS N_WORKS
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND USED_FOR_T2S_TOPIC = 0
  AND COALESCE(CLASSIFIER_CATEGORY, '') <> 'location'
ORDER BY N_WORKS DESC
LIMIT 60;
