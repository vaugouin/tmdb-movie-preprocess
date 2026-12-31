-- WIKIPEDIA-CRAWLER-037, process 89: the person wins for a movie that the pages state and that the
-- merge leaves out because the person already has the award for another movie. Read-only.
-- Two rules do that: f_personheld (a Wikidata win for another movie, a year unknown or within two)
-- and f_onewinperyear (among the pages, one win per person, award and year, no undated one beside
-- a dated one). The aim is to tell one win stated on several pages from true separate wins lost.
-- Approximation: the recipient is looked up by name among the credits of the movie only.

CREATE TEMPORARY TABLE TMP_WIN (KEY (ID_PERSON, ID_AWARD), KEY (ID_MOVIE)) AS
SELECT p.ID_PERSON, d.ID_AWARD, e.ID_MOVIE, MIN(w.AWARD_YEAR) AS PAGE_YEAR, MIN(w.EVIDENCE) AS EVIDENCE
FROM T_WC_T2S_WIKIPEDIA_AWARD w
JOIN T_WC_T2S_AWARD d ON d.ID_WIKIDATA = w.AWARD_ID_WIKIDATA AND COALESCE(d.DELETED, 0) = 0
JOIN T_WC_T2S_MOVIE e ON e.ID_WIKIDATA = w.ID_WIKIDATA AND COALESCE(e.DELETED, 0) = 0
JOIN T_WC_T2S_PERSON_MOVIE c ON c.ID_MOVIE = e.ID_MOVIE AND COALESCE(c.DELETED, 0) = 0
JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = c.ID_PERSON AND COALESCE(p.DELETED, 0) = 0
WHERE w.ITEM_TYPE = 'movie' AND w.RESULT_CODE = 'won' AND COALESCE(w.DELETED, 0) = 0 AND w.RECIPIENTS IS NOT NULL
  AND LOCATE(CONCAT(' ; ', p.PERSON_NAME, ' ; '), CONCAT(' ; ', w.RECIPIENTS, ' ; ')) > 0
GROUP BY p.ID_PERSON, d.ID_AWARD, e.ID_MOVIE;

-- The wins with no row for this movie, and what the person holds for that award.
CREATE TEMPORARY TABLE TMP_LEFT (KEY (ID_AWARD)) AS
SELECT t.ID_PERSON, t.ID_AWARD, t.ID_MOVIE, t.PAGE_YEAR, t.EVIDENCE,
       MAX(a.SOURCE = 'wikidata') AS HAS_WIKIDATA,
       MAX(a.SOURCE = 'wikidata' AND a.ID_MOVIE_FOR IS NULL AND a.ID_SERIE_FOR IS NULL) AS HAS_NO_WORK,
       MAX(a.AWARD_YEAR <=> t.PAGE_YEAR AND t.PAGE_YEAR IS NOT NULL) AS SAME_YEAR,
       MIN(ABS(CAST(a.AWARD_YEAR AS SIGNED) - CAST(t.PAGE_YEAR AS SIGNED))) AS GAP,
       MAX(a.ID_MOVIE_FOR <=> t.ID_MOVIE) AS PRESENT,
       GROUP_CONCAT(DISTINCT CONCAT(COALESCE(a.AWARD_YEAR, '?'), ' ', COALESCE(m.MOVIE_TITLE, '-'), ' (', a.SOURCE, ')') ORDER BY a.AWARD_YEAR SEPARATOR ' | ') AS HELD
FROM TMP_WIN t
JOIN T_WC_T2S_PERSON_AWARD a ON a.ID_PERSON = t.ID_PERSON AND a.ID_AWARD = t.ID_AWARD AND COALESCE(a.DELETED, 0) = 0
LEFT JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = a.ID_MOVIE_FOR
GROUP BY t.ID_PERSON, t.ID_AWARD, t.ID_MOVIE, t.PAGE_YEAR, t.EVIDENCE
HAVING PRESENT = 0 AND HAS_NO_WORK = 0;

SELECT HAS_WIKIDATA, PAGE_YEAR IS NULL AS UNDATED, SAME_YEAR, GAP, COUNT(*) AS N FROM TMP_LEFT GROUP BY 1, 2, 3, 4 ORDER BY N DESC;

SELECT w.AWARD_NAME, COUNT(*) AS N, SUM(l.PAGE_YEAR IS NULL) AS UNDATED, SUM(l.SAME_YEAR) AS SAME_YEAR
FROM TMP_LEFT l JOIN T_WC_T2S_AWARD w ON w.ID_AWARD = l.ID_AWARD GROUP BY w.ID_AWARD, w.AWARD_NAME ORDER BY N DESC LIMIT 40;

-- Forty of each kind, in an order that does not depend on the data (CRC32).
SELECT x.KIND, p.PERSON_NAME, w.AWARD_NAME, m.MOVIE_TITLE, m.RELEASE_YEAR, x.PAGE_YEAR, LEFT(x.HELD, 220) AS HELD, LEFT(x.EVIDENCE, 160) AS EVIDENCE
FROM (SELECT l.*, IF(PAGE_YEAR IS NULL, 'undated', IF(SAME_YEAR, 'same year', 'near year')) AS KIND,
             ROW_NUMBER() OVER (PARTITION BY IF(PAGE_YEAR IS NULL, 'undated', IF(SAME_YEAR, 'same year', 'near year')) ORDER BY CRC32(CONCAT(ID_PERSON, '-', ID_AWARD, '-', ID_MOVIE))) AS RN
      FROM TMP_LEFT l) x
JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = x.ID_PERSON JOIN T_WC_T2S_AWARD w ON w.ID_AWARD = x.ID_AWARD JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = x.ID_MOVIE
WHERE x.RN <= 40 ORDER BY x.KIND, x.RN;
