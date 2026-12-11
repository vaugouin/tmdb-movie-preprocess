-- check-077-song-classes.sql (TMDB-MOVIE-PREPROCESS-077), read only, route 1.
-- The measurement of 2026-12-11 (check-077-song-match-measure-20261211.txt) found no song item for
-- the titles the pages name most (Jingle Bells, Silent Night, Amazing Grace, Ave Maria, Auld Lang
-- Syne). This file shows where those items sit in the class graph, to choose the roots of the
-- song cone of process 77: today Q7366 (song) and Q134556 (single) only.

-- 1. The items labelled like the most named titles, with their P31 classes.
SELECT i.ID_WIKIDATA, i.LABEL_EN, v.ID_ITEM AS P31_CLASS, ci.LABEL_EN AS CLASS_LABEL
FROM T_WC_WIKIDATA_ITEM i
JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = i.ID_WIKIDATA AND st.ID_PROPERTY = 'P31'
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
LEFT JOIN T_WC_WIKIDATA_ITEM ci ON ci.ID_WIKIDATA = v.ID_ITEM
WHERE i.LABEL_EN IN ('Silent Night', 'Jingle Bells', 'Amazing Grace', 'Ave Maria', 'Auld Lang Syne',
                     'La Marseillaise', 'Over the Rainbow', 'Stand by Me', 'What a Wonderful World',
                     'Happy Birthday to You', 'Deck the Halls', 'Oh! Susanna', 'Blue Moon', 'My Way')
ORDER BY i.LABEL_EN, i.ID_WIKIDATA;

-- 2. The classes of the items that the music sections link to, outside today's song cone,
--    most frequent first: what a wider cone would bring.
CREATE TEMPORARY TABLE TMP_SONG_CLASS (ID_CLASS varchar(50) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_SONG_CLASS (ID_CLASS)
WITH RECURSIVE c (qid) AS (
  SELECT CAST('Q7366' AS CHAR(50)) COLLATE utf8mb4_unicode_ci
  UNION SELECT CAST('Q134556' AS CHAR(50)) COLLATE utf8mb4_unicode_ci
  UNION SELECT sc.ID_CHILD FROM T_WC_WIKIDATA_SUBCLASS sc JOIN c ON c.qid = sc.ID_PARENT
) SELECT qid FROM c;

CREATE TEMPORARY TABLE TMP_MUSIC_TARGET (ID_WIKIDATA varchar(50) NOT NULL PRIMARY KEY, N_WORKS int NOT NULL)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_MUSIC_TARGET
SELECT l.TARGET_ID_WIKIDATA, COUNT(DISTINCT s.ID_WIKIDATA)
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = s.ID_WIKIDATA AND l.LANG = s.LANG AND l.SECTION_DISPLAY_ORDER = s.DISPLAY_ORDER
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE IN ('movie', 'serie') AND s.LANG IN ('en', 'fr')
  AND LOWER(s.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
  AND COALESCE(l.DELETED, 0) = 0 AND l.TARGET_ID_WIKIDATA IS NOT NULL
GROUP BY l.TARGET_ID_WIKIDATA;

SELECT v.ID_ITEM AS P31_CLASS, ci.LABEL_EN AS CLASS_LABEL, COUNT(DISTINCT t.ID_WIKIDATA) AS TARGETS, SUM(t.N_WORKS) AS WORK_LINKS
FROM TMP_MUSIC_TARGET t
JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = t.ID_WIKIDATA AND st.ID_PROPERTY = 'P31'
JOIN T_WC_WIKIDATA_ITEM_VALUE v ON v.ID_STATEMENT = st.ID_STATEMENT
LEFT JOIN T_WC_WIKIDATA_ITEM ci ON ci.ID_WIKIDATA = v.ID_ITEM
WHERE NOT EXISTS (SELECT 1 FROM TMP_SONG_CLASS c WHERE c.ID_CLASS = v.ID_ITEM)
  AND NOT EXISTS (SELECT 1 FROM T_WC_WIKIDATA_PERSON p WHERE p.ID_WIKIDATA = t.ID_WIKIDATA)
  AND NOT EXISTS (SELECT 1 FROM T_WC_WIKIDATA_MOVIE m WHERE m.ID_WIKIDATA = t.ID_WIKIDATA)
  AND NOT EXISTS (SELECT 1 FROM T_WC_WIKIDATA_SERIE r WHERE r.ID_WIKIDATA = t.ID_WIKIDATA)
GROUP BY v.ID_ITEM, ci.LABEL_EN
ORDER BY WORK_LINKS DESC
LIMIT 60;

-- 3. Size of the candidate wider roots, for the classes found above: musical work/composition
--    (Q105543609), musical work (Q2188189), composition (Q207628), hymn (Q484692), Christmas carol
--    (Q1068469? checked here by label), national anthem (Q23691), album (Q482994, to exclude).
SELECT r.ROOT, ri.LABEL_EN AS ROOT_LABEL,
       (SELECT COUNT(*) FROM T_WC_WIKIDATA_SUBCLASS sc WHERE sc.ID_PARENT = r.ROOT) AS DIRECT_SUBCLASSES
FROM (SELECT 'Q105543609' AS ROOT UNION SELECT 'Q2188189' UNION SELECT 'Q207628' UNION SELECT 'Q484692'
      UNION SELECT 'Q23691' UNION SELECT 'Q482994' UNION SELECT 'Q7366' UNION SELECT 'Q134556') r
LEFT JOIN T_WC_WIKIDATA_ITEM ri ON ri.ID_WIKIDATA = r.ROOT COLLATE utf8mb4_unicode_ci;

-- 4. The parents (P279, two levels) of song and single, to see the musical-work node Wikidata uses.
SELECT sc.ID_CHILD, sc.ID_PARENT, pi.LABEL_EN AS PARENT_LABEL, sc2.ID_PARENT AS GRANDPARENT, gi.LABEL_EN AS GRANDPARENT_LABEL
FROM T_WC_WIKIDATA_SUBCLASS sc
LEFT JOIN T_WC_WIKIDATA_ITEM pi ON pi.ID_WIKIDATA = sc.ID_PARENT
LEFT JOIN T_WC_WIKIDATA_SUBCLASS sc2 ON sc2.ID_CHILD = sc.ID_PARENT
LEFT JOIN T_WC_WIKIDATA_ITEM gi ON gi.ID_WIKIDATA = sc2.ID_PARENT
WHERE sc.ID_CHILD IN ('Q7366', 'Q134556')
ORDER BY sc.ID_CHILD, sc.ID_PARENT;
