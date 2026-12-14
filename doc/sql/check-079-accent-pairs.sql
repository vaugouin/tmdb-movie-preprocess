-- TMDB-MOVIE-PREPROCESS-079: characters whose names differ by accents alone.
--
-- The check of the -446/-447 fix (text2sql-eval, check-446-447-evaluation-ids-20261213.txt)
-- found 7 resolvable names borne by two characters that differ only by accents: "Irène Adler"
-- (22042, 12 works) and "Irene Adler" (30655, 34), "Roshi" and "Rôshi", "Āfántí" and "Afanti",
-- "Bato" and "Batō", "Élisabeth of France" and "Elisabeth of France", "Laurent de Medicis" and
-- "Laurent de Médicis". Process 82 folds two Wikidata items into one character only when a
-- version property links them (P144, P460, P1074, P4969, P11799, and no P1889), so two items
-- with near-equal labels and no such link stay two characters. This file tells, for each pair,
-- whether it is one character split in two (a fold the build missed) or two characters that
-- share a name (two real princesses, two Medici): the items, their descriptions, the links
-- Wikidata draws between them, and the works of each.
--
-- ROUTING: SELECT only: route 1.
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/check-079-accent-pairs.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 1. The twelve characters.
SELECT c.ID_CHARACTER, c.CHARACTER_UID, c.CHARACTER_NAME, c.CHARACTER_NAME_FR, c.CHARACTER_SOURCE,
       c.IS_REAL_PERSON, c.ID_PERSON, c.ID_T2S_COLLECTION, c.ITEM_COUNT, c.MOVIE_COUNT, c.SERIE_COUNT
FROM T_WC_T2S_CHARACTER c
WHERE c.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
ORDER BY c.CHARACTER_NAME, c.ID_CHARACTER;

-- 2. Their Wikidata items, with the English and French descriptions.
SELECT ci.ID_CHARACTER, ci.ID_WIKIDATA, ci.IS_MAIN, ci.ITEM_NAME, ci.WORK_COUNT,
       LEFT(wc.DESCRIPTION_EN, 120) AS DESCRIPTION_EN,
       LEFT(JSON_UNQUOTE(JSON_EXTRACT(wc.DESCRIPTIONS_JSON, '$.fr')), 120) AS DESCRIPTION_FR
FROM T_WC_T2S_CHARACTER_ITEM ci
LEFT JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = ci.ID_WIKIDATA
WHERE ci.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
  AND COALESCE(ci.DELETED, 0) = 0
ORDER BY ci.ITEM_NAME, ci.ID_CHARACTER;

-- 3. Every statement of one item that points to an item of the other character of its pair
-- (a version property would have folded them; P1889 "different from" says they are distinct).
SELECT ci1.ID_CHARACTER AS FROM_CHAR, st.ID_WIKIDATA AS FROM_ITEM, st.ID_PROPERTY,
       iv.ID_ITEM AS TO_ITEM, ci2.ID_CHARACTER AS TO_CHAR
FROM T_WC_T2S_CHARACTER_ITEM ci1
JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = ci1.ID_WIKIDATA
JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT
JOIN T_WC_T2S_CHARACTER_ITEM ci2 ON ci2.ID_WIKIDATA = iv.ID_ITEM AND ci2.ID_CHARACTER <> ci1.ID_CHARACTER
WHERE ci1.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
  AND ci2.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
ORDER BY FROM_CHAR, st.ID_PROPERTY;

-- 4. The works of each character, with the credit spelling and the link source.
SELECT l.ID_CHARACTER, 'movie' AS KIND, m.ID_MOVIE AS ID_WORK, m.MOVIE_TITLE AS TITLE, m.RELEASE_YEAR AS YEAR,
       l.LINK_SOURCE, l.CAST_CHARACTER
FROM T_WC_T2S_MOVIE_CHARACTER l
JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE
WHERE l.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
  AND COALESCE(l.DELETED, 0) = 0
UNION ALL
SELECT l.ID_CHARACTER, 'serie', s.ID_SERIE, s.SERIE_TITLE, s.FIRST_AIR_YEAR, l.LINK_SOURCE, l.CAST_CHARACTER
FROM T_WC_T2S_SERIE_CHARACTER l
JOIN T_WC_T2S_SERIE s ON s.ID_SERIE = l.ID_SERIE
WHERE l.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
  AND COALESCE(l.DELETED, 0) = 0
ORDER BY 1, 5
LIMIT 200;

-- 5. The names of the twelve characters that look like the pair names, with their source and
-- whether they resolve: a name of one character that came from a folded item of another (an
-- alias of "Jamie Moriarty", the Irene Adler of the series Elementary, folded into Professor
-- Moriarty) would show here under the wrong character.
SELECT a.ID_CHARACTER, a.ALIAS_NAME, a.ALIAS_LANGUAGE, a.ALIAS_SOURCE, a.CREDIT_WORK_COUNT,
       a.LINKED_WORK_COUNT, a.IS_RESOLVABLE, a.CHARACTER_WORK_COUNT
FROM T_WC_T2S_CHARACTER_ALIAS a
WHERE a.ID_CHARACTER IN (22042, 30655, 21864, 37646, 22070, 30626, 16889, 41255, 29666, 29667, 22033, 57206)
  AND COALESCE(a.DELETED, 0) = 0
  AND (a.ALIAS_NAME LIKE '%adler%' OR a.ALIAS_NAME LIKE '%roshi%' OR a.ALIAS_NAME LIKE '%afant%'
       OR a.ALIAS_NAME LIKE 'bato%' OR a.ALIAS_NAME LIKE '%lisabeth%' OR a.ALIAS_NAME LIKE '%dicis%'
       OR a.ALIAS_NAME LIKE '%medici%')
ORDER BY a.ALIAS_NAME, a.ID_CHARACTER;
