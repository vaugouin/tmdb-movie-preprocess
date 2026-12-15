-- TMDB-MOVIE-PREPROCESS-079: two character questions that still answer wrong on API 1.1.21
-- (brown, 2026-12-15), with the character entity in service.
--
-- 1. "Qui a joué Charlot ?" (FASTAPI-TEXT2SQL-403): "Charlot" is substituted as typed and
--    matches 16 French actors credited as some other Charlot; Chaplin (person 13848) is
--    missing. Charlot is the French name of the Tramp. Question: does the Tramp exist as a
--    Wikidata character item, is it a T2S character, which aliases does it carry, and how are
--    Chaplin's own credits spelled.
-- 2. "How many actors have played James Bond?" (FASTAPI-TEXT2SQL-359): the API now answers 16,
--    the bank 6 (the Eon actors). The SQL unites the person links of the character and the
--    credits spelled 'James Bond' (movies and series). Question: who are the 16, through which
--    branch and which works, and which of them act in a film of the James Bond collection.
--
-- ROUTING: SELECT only: route 1.
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/check-079-charlot-and-bond.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 1a. Wikidata character items named Tramp or Charlot (English label, or any label or alias).
SELECT wc.ID_WIKIDATA, wc.LABEL_EN, LEFT(wc.DESCRIPTION_EN, 100) AS DESCRIPTION_EN,
       JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.fr')) AS LABEL_FR,
       LEFT(wc.ALIASES_JSON, 200) AS ALIASES
FROM T_WC_WIKIDATA_CHARACTER wc
WHERE wc.LABEL_EN IN ('The Tramp', 'Tramp', 'Little Tramp', 'The Little Tramp', 'Charlot', 'Charlie')
   OR wc.LABELS_JSON LIKE '%"Charlot"%'
   OR wc.ALIASES_JSON LIKE '%"Charlot"%'
   OR wc.ALIASES_JSON LIKE '%Little Tramp%'
LIMIT 40;

-- 1b. T2S characters and aliases with those names.
SELECT a.ID_CHARACTER, c.CHARACTER_UID, c.CHARACTER_NAME, c.CHARACTER_NAME_FR, c.IS_RESOLVABLE AS CHR_RESOLVABLE,
       c.MOVIE_COUNT, a.ALIAS_NAME, a.ALIAS_LANGUAGE, a.ALIAS_SOURCE, a.IS_RESOLVABLE,
       a.CREDIT_WORK_COUNT, a.LINKED_WORK_COUNT, a.CHARACTER_WORK_COUNT
FROM T_WC_T2S_CHARACTER_ALIAS a
INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = a.ID_CHARACTER
WHERE a.ALIAS_NAME_NORM IN ('charlot', 'tramp', 'the tramp', 'little tramp', 'the little tramp', 'a tramp')
  AND (a.DELETED IS NULL OR a.DELETED = 0)
ORDER BY a.ALIAS_NAME_NORM, a.CHARACTER_WORK_COUNT DESC
LIMIT 60;

-- 1c. Chaplin's movie credits as an actor, grouped by spelling.
SELECT pm.CAST_CHARACTER, COUNT(*) AS MOVIES, MIN(m.RELEASE_YEAR) AS FIRST_YEAR, MAX(m.RELEASE_YEAR) AS LAST_YEAR
FROM T_WC_T2S_PERSON_MOVIE pm
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = pm.ID_MOVIE
WHERE pm.ID_PERSON = 13848 AND pm.CREDIT_TYPE = 'cast' AND (pm.DELETED IS NULL OR pm.DELETED = 0)
GROUP BY pm.CAST_CHARACTER
ORDER BY MOVIES DESC
LIMIT 40;

-- 1d. Characters Chaplin is linked to.
SELECT pc.ID_CHARACTER, pc.CHARACTER_NAME, c.CHARACTER_UID, c.CHARACTER_NAME_FR, pc.MOVIE_COUNT, pc.SERIE_COUNT
FROM T_WC_T2S_PERSON_CHARACTER pc
INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = pc.ID_CHARACTER
WHERE pc.ID_PERSON = 13848 AND (pc.DELETED IS NULL OR pc.DELETED = 0)
ORDER BY pc.MOVIE_COUNT DESC;

-- 2a. The James Bond characters (any character named so, and where its name is an alias).
SELECT c.ID_CHARACTER, c.CHARACTER_UID, c.CHARACTER_NAME, c.CHARACTER_SOURCE, c.ID_T2S_COLLECTION,
       c.ITEM_COUNT, c.MOVIE_COUNT, c.SERIE_COUNT, c.PERSON_COUNT, c.IS_RESOLVABLE
FROM T_WC_T2S_CHARACTER c
WHERE c.CHARACTER_NAME = 'James Bond'
   OR c.ID_CHARACTER IN (SELECT ID_CHARACTER FROM T_WC_T2S_CHARACTER_ALIAS WHERE ALIAS_NAME = 'James Bond');

-- 2b. The Wikidata items folded into it.
SELECT ci.ID_CHARACTER, ci.ID_WIKIDATA, ci.IS_MAIN, ci.ITEM_NAME, ci.WORK_COUNT
FROM T_WC_T2S_CHARACTER_ITEM ci
WHERE ci.ID_CHARACTER IN (SELECT ID_CHARACTER FROM T_WC_T2S_CHARACTER WHERE CHARACTER_NAME = 'James Bond')
  AND (ci.DELETED IS NULL OR ci.DELETED = 0)
ORDER BY ci.ID_CHARACTER, ci.IS_MAIN DESC, ci.WORK_COUNT DESC;

-- 2c. The persons the API counts, branch by branch, with the number of their works inside the
--     James Bond collection (any collection whose name starts with "James Bond").
DROP TEMPORARY TABLE IF EXISTS tmp_bond_person;
CREATE TEMPORARY TABLE tmp_bond_person (ID_PERSON INT NOT NULL, BRANCH VARCHAR(20) NOT NULL) ENGINE=Memory;
INSERT INTO tmp_bond_person
  SELECT ID_PERSON, 'link' FROM T_WC_T2S_PERSON_CHARACTER WHERE CHARACTER_NAME = 'James Bond' AND (DELETED IS NULL OR DELETED = 0);
INSERT INTO tmp_bond_person
  SELECT ID_PERSON, 'movie credit' FROM T_WC_T2S_PERSON_MOVIE WHERE CREDIT_TYPE = 'cast' AND CAST_CHARACTER = 'James Bond' AND (DELETED IS NULL OR DELETED = 0);
INSERT INTO tmp_bond_person
  SELECT ID_PERSON, 'serie credit' FROM T_WC_T2S_PERSON_SERIE WHERE CREDIT_TYPE = 'cast' AND CAST_CHARACTER = 'James Bond' AND (DELETED IS NULL OR DELETED = 0);

SELECT b.ID_PERSON, p.PERSON_NAME, GROUP_CONCAT(DISTINCT b.BRANCH ORDER BY b.BRANCH) AS BRANCHES,
       (SELECT COUNT(DISTINCT pm.ID_MOVIE)
          FROM T_WC_T2S_PERSON_MOVIE pm
          INNER JOIN T_WC_T2S_MOVIE_COLLECTION mc ON mc.ID_MOVIE = pm.ID_MOVIE AND (mc.DELETED IS NULL OR mc.DELETED = 0)
          INNER JOIN T_WC_T2S_COLLECTION co ON co.ID_T2S_COLLECTION = mc.ID_T2S_COLLECTION
         WHERE pm.ID_PERSON = b.ID_PERSON AND pm.CREDIT_TYPE = 'cast' AND co.COLLECTION_NAME LIKE 'James Bond%'
           AND (pm.DELETED IS NULL OR pm.DELETED = 0)) AS BOND_COLLECTION_MOVIES
FROM tmp_bond_person b
LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = b.ID_PERSON
GROUP BY b.ID_PERSON, p.PERSON_NAME
ORDER BY BOND_COLLECTION_MOVIES DESC, p.PERSON_NAME;

-- 2d. The works behind each link, with the link source and the collection, for the persons
--     who have no film in the James Bond collection.
SELECT mch.ID_PERSON, p.PERSON_NAME, mch.ID_MOVIE, m.MOVIE_TITLE, m.RELEASE_YEAR, m.IS_DOCUMENTARY,
       mch.LINK_SOURCE, mch.CAST_CHARACTER,
       (SELECT GROUP_CONCAT(co.COLLECTION_NAME SEPARATOR ' | ')
          FROM T_WC_T2S_MOVIE_COLLECTION mc
          INNER JOIN T_WC_T2S_COLLECTION co ON co.ID_T2S_COLLECTION = mc.ID_T2S_COLLECTION
         WHERE mc.ID_MOVIE = mch.ID_MOVIE AND (mc.DELETED IS NULL OR mc.DELETED = 0)) AS COLLECTIONS
FROM T_WC_T2S_MOVIE_CHARACTER mch
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = mch.ID_MOVIE
LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = mch.ID_PERSON
WHERE mch.CHARACTER_NAME = 'James Bond' AND (mch.DELETED IS NULL OR mch.DELETED = 0)
ORDER BY p.PERSON_NAME, m.RELEASE_YEAR
LIMIT 200;

-- 2e. The James Bond collections and their size.
SELECT co.ID_T2S_COLLECTION, co.COLLECTION_NAME, co.COLLECTION_NAME_FR, co.COLLECTION_SOURCE, co.COLLECTION_TYPE,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_COLLECTION mc WHERE mc.ID_T2S_COLLECTION = co.ID_T2S_COLLECTION AND (mc.DELETED IS NULL OR mc.DELETED = 0)) AS MOVIES
FROM T_WC_T2S_COLLECTION co
WHERE co.COLLECTION_NAME LIKE '%James Bond%' OR co.COLLECTION_NAME LIKE '%007%';
