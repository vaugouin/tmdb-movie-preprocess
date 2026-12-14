-- check-082-near-twin-topics.sql: read-only census of the topics that name one subject twice
-- (TMDB-MOVIE-PREPROCESS-082). Writes nothing but temporary tables.
-- Every keyword topic is a TMDb keyword, and TMDb lets contributors create "hitman" and
-- "hitmen", or the French keyword "boxe" beside "boxing". The films of the subject are then
-- split between two topics, and a question that resolves to one misses the films of the other.
-- Three signals, from strongest to weakest, each listed on its own so Philippe can judge which
-- one a merge rule may trust:
--   S1  same French name (Claude translated both keywords the same way, process 80): catches
--       plurals ("hitman"/"hitmen"), other languages ("boxe"/"boxing") and spellings;
--   S2  English plural: one name is the other plus "s" or "es", or "man" becomes "men";
--   S3  one keyword's English name is the other's French name (a French keyword kept as is).
-- Comparisons follow the column collation (utf8mb4_unicode_ci): case and accents are ignored.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 0. State of the re-examination migration of -080, run by Philippe on 2026-12-14: decision
-- sources, and the keywords due tonight (rejected with a decision usage of 0).
SELECT TOPIC_DECISION_SOURCE, USED_FOR_T2S_TOPIC, COUNT(*) AS N_KEYWORDS,
       SUM(TOPIC_DECISION_USAGE = 0) AS N_DECISION_USAGE_0
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND USED_FOR_T2S_TOPIC IS NOT NULL
GROUP BY TOPIC_DECISION_SOURCE, USED_FOR_T2S_TOPIC;

CREATE TEMPORARY TABLE tmp_topic (
  ID_TOPIC int(11) NOT NULL PRIMARY KEY, ID_KEYWORD int(11), NAME varchar(250), NAME_FR varchar(250),
  N_MOVIES int(11), N_SERIES int(11), KEY NAME (NAME), KEY NAME_FR (NAME_FR)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
SELECT t.ID_TOPIC, t.ID_RECORD AS ID_KEYWORD, t.TOPIC_NAME AS NAME, t.TOPIC_NAME_FR AS NAME_FR,
       COALESCE(t.MOVIE_COUNT, 0) AS N_MOVIES, COALESCE(t.SERIE_COUNT, 0) AS N_SERIES
FROM T_WC_T2S_TOPIC t
WHERE t.TOPIC_SOURCE = 'keyword' AND COALESCE(t.DELETED, 0) = 0;
CREATE TEMPORARY TABLE tmp_topic2 LIKE tmp_topic;
INSERT INTO tmp_topic2 SELECT * FROM tmp_topic;

-- S1. Groups of live topics sharing a French name.
SELECT COUNT(*) AS S1_GROUPS, SUM(N) AS S1_TOPICS, SUM(N = 2) AS GROUPS_OF_2, MAX(N) AS LARGEST
FROM (SELECT NAME_FR, COUNT(*) AS N FROM tmp_topic
      WHERE NAME_FR IS NOT NULL AND NAME_FR <> '' GROUP BY NAME_FR HAVING COUNT(*) > 1) g;

SELECT g.NAME_FR, g.N AS TOPICS, g.WORKS_SUM,
       GROUP_CONCAT(CONCAT(t.NAME, ' [', t.ID_TOPIC, ', ', t.N_MOVIES + t.N_SERIES, ']')
                    ORDER BY t.N_MOVIES + t.N_SERIES DESC SEPARATOR ' | ') AS MEMBERS
FROM (SELECT NAME_FR, COUNT(*) AS N, SUM(N_MOVIES + N_SERIES) AS WORKS_SUM FROM tmp_topic
      WHERE NAME_FR IS NOT NULL AND NAME_FR <> '' GROUP BY NAME_FR HAVING COUNT(*) > 1) g
JOIN tmp_topic2 t ON t.NAME_FR = g.NAME_FR
GROUP BY g.NAME_FR, g.N, g.WORKS_SUM
ORDER BY g.WORKS_SUM DESC
LIMIT 300;

-- S2. English plural pairs, whatever their French names.
SELECT COUNT(*) AS S2_PAIRS, SUM(BINARY COALESCE(a.NAME_FR, '') = BINARY COALESCE(b.NAME_FR, '')) AS ALSO_S1
FROM tmp_topic a
JOIN tmp_topic2 b ON b.NAME IN (CONCAT(a.NAME, 's'), CONCAT(a.NAME, 'es'), REPLACE(a.NAME, 'man', 'men'))
WHERE a.ID_TOPIC <> b.ID_TOPIC;

SELECT a.ID_TOPIC AS ID_A, a.NAME AS NAME_A, a.NAME_FR AS FR_A, a.N_MOVIES + a.N_SERIES AS WORKS_A,
       b.ID_TOPIC AS ID_B, b.NAME AS NAME_B, b.NAME_FR AS FR_B, b.N_MOVIES + b.N_SERIES AS WORKS_B
FROM tmp_topic a
JOIN tmp_topic2 b ON b.NAME IN (CONCAT(a.NAME, 's'), CONCAT(a.NAME, 'es'), REPLACE(a.NAME, 'man', 'men'))
WHERE a.ID_TOPIC <> b.ID_TOPIC
ORDER BY a.N_MOVIES + a.N_SERIES + b.N_MOVIES + b.N_SERIES DESC
LIMIT 200;

-- S3. A topic whose English name is another topic's French name.
SELECT a.ID_TOPIC AS ID_A, a.NAME AS NAME_A, a.NAME_FR AS FR_A, a.N_MOVIES + a.N_SERIES AS WORKS_A,
       b.ID_TOPIC AS ID_B, b.NAME AS NAME_B, b.NAME_FR AS FR_B, b.N_MOVIES + b.N_SERIES AS WORKS_B
FROM tmp_topic a
JOIN tmp_topic2 b ON b.NAME_FR = a.NAME
WHERE a.ID_TOPIC <> b.ID_TOPIC AND a.NAME <> b.NAME
ORDER BY a.N_MOVIES + a.N_SERIES + b.N_MOVIES + b.N_SERIES DESC
LIMIT 150;

-- 4. Films shared by the two topics of an S1 group of two: a merge only helps where the
-- films differ (union larger than the larger topic).
SELECT g.NAME_FR, g.ID_A, g.ID_B,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_TOPIC x WHERE x.ID_TOPIC = g.ID_A) AS MOVIES_A,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_TOPIC x WHERE x.ID_TOPIC = g.ID_B) AS MOVIES_B,
       (SELECT COUNT(DISTINCT x.ID_MOVIE) FROM T_WC_T2S_MOVIE_TOPIC x WHERE x.ID_TOPIC IN (g.ID_A, g.ID_B)) AS MOVIES_UNION
FROM (SELECT NAME_FR, MIN(ID_TOPIC) AS ID_A, MAX(ID_TOPIC) AS ID_B FROM tmp_topic
      WHERE NAME_FR IS NOT NULL AND NAME_FR <> '' GROUP BY NAME_FR HAVING COUNT(*) = 2) g
ORDER BY MOVIES_UNION DESC
LIMIT 100;

-- 5. Tonight's re-examination of -080 (rejected keywords with a decision usage of 0): those
-- whose French name is already a live topic's, and those that share a French name among
-- themselves. Accepted, each would add a twin.
SELECT k.ID_KEYWORD, k.NAME, k.NAME_FR, k.CLASSIFIER_CATEGORY, t.ID_TOPIC AS TWIN_TOPIC, t.NAME AS TWIN_NAME
FROM T_WC_TMDB_KEYWORD k
JOIN tmp_topic t ON t.NAME_FR = k.NAME_FR
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC = 0 AND k.TOPIC_DECISION_USAGE = 0
ORDER BY k.NAME_FR, k.ID_KEYWORD;

SELECT k.NAME_FR, COUNT(*) AS N,
       GROUP_CONCAT(CONCAT(k.NAME, ' [', k.ID_KEYWORD, ']') ORDER BY k.ID_KEYWORD SEPARATOR ' | ') AS MEMBERS
FROM T_WC_TMDB_KEYWORD k
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC = 0 AND k.TOPIC_DECISION_USAGE = 0
  AND k.NAME_FR IS NOT NULL AND k.NAME_FR <> ''
GROUP BY k.NAME_FR HAVING COUNT(*) > 1
ORDER BY N DESC;

DROP TEMPORARY TABLE tmp_topic2;
DROP TEMPORARY TABLE tmp_topic;
