-- migration-080-topic-decision-usage.sql (TMDB-MOVIE-PREPROCESS-080). DDL plus a one-off fill,
-- route 2 (Philippe), once. Rerunnable: the columns are IF NOT EXISTS and each fill only
-- touches rows still NULL. Afterwards: structurevaugouindb.sh (z-structure).
--
-- Why: process 81 only classified keywords whose USED_FOR_T2S_TOPIC was NULL, so a keyword
-- rejected while few works carried it was never looked at again when TMDb contributors
-- tagged more works with it. Process 81 now re-examines a rejected keyword once its usage has
-- reached 10 works and at least doubled since the decision; to know the growth it needs the
-- usage at decision time, which nothing stored until now.
--
-- What it adds to T_WC_TMDB_KEYWORD:
--   TOPIC_DECISION_USAGE   works the keyword's topic would list when its topic flag was last
--                          decided: live movies and series tagged with it that are not adult and
--                          carry a Wikidata id, the works process 3 puts in a topic. Adult films
--                          are left out on purpose: counted, they made 4,142 pornography tags
--                          look like grown subjects in the preview of 2026-12-14.
--   TOPIC_DECISION_SOURCE  who decided: 'march' (offline pass of 2026-03-25, repo
--                          keywords-processing), '81' (process 81), 'human' (a person, from the
--                          review screen T2S-BACK-012). A 'human' decision is never re-examined
--                          nor overwritten by process 81.
--
-- The fill. The usage of the past decisions was never recorded, so today's usage stands in for
-- it: no keyword is due for re-examination the first night, except the one-off below.
-- Source: keywords created before the offline pass are 'march', the others '81' (the
-- creation date is the only trace left; no human decision exists yet).
--
-- The one-off asked by Philippe on 2026-12-14: rejected keywords already used on 10 or more
-- works, outside the categories that stay rejected whatever their usage, get a decision usage
-- of 0, which makes them due at once (see doc/sql/check-080-reexam-preview.sql for their number
-- and list; about a cent of Claude per 50 keywords, in the next nightly run). The categories that stay rejected are those of the rules of process
-- 81: places (Philippe's choice of 2026-12-12), adjectives, genres, technical elements of a
-- film, film movements, production terms, and real persons (IS_PERSON = 1). Keep this list in
-- step with TUPLE_KEYWORD_TOPIC_FINAL_CATEGORIES in tmdb_preprocess_helpers.py.

ALTER TABLE T_WC_TMDB_KEYWORD
  ADD COLUMN IF NOT EXISTS `TOPIC_DECISION_USAGE` int(11) DEFAULT NULL COMMENT 'movies and series tagged when USED_FOR_T2S_TOPIC was decided (tmdb-movie-preprocess process 81)' AFTER `USED_FOR_T2S_TOPIC`,
  ADD COLUMN IF NOT EXISTS `TOPIC_DECISION_SOURCE` varchar(10) DEFAULT NULL COMMENT 'who decided USED_FOR_T2S_TOPIC: march, 81 or human' AFTER `TOPIC_DECISION_USAGE`;

-- Topic usage: live links to works a topic would list (not adult, with a Wikidata id).
CREATE TEMPORARY TABLE tmp_keyword_usage (ID_KEYWORD int(11) NOT NULL PRIMARY KEY, N int(11) NOT NULL)
SELECT ID_KEYWORD, COUNT(*) AS N FROM (
    SELECT mk.ID_KEYWORD FROM T_WC_TMDB_MOVIE_KEYWORD mk
    JOIN T_WC_TMDB_MOVIE m ON m.ID_MOVIE = mk.ID_MOVIE
    WHERE COALESCE(mk.DELETED, 0) = 0 AND COALESCE(m.DELETED, 0) = 0 AND m.ADULT = 0
      AND m.ID_WIKIDATA IS NOT NULL AND m.ID_WIKIDATA <> ''
    UNION ALL
    SELECT sk.ID_KEYWORD FROM T_WC_TMDB_SERIE_KEYWORD sk
    JOIN T_WC_TMDB_SERIE s ON s.ID_SERIE = sk.ID_SERIE
    WHERE COALESCE(sk.DELETED, 0) = 0 AND COALESCE(s.DELETED, 0) = 0 AND s.ADULT = 0
      AND s.ID_WIKIDATA IS NOT NULL AND s.ID_WIKIDATA <> ''
) l GROUP BY ID_KEYWORD;

UPDATE T_WC_TMDB_KEYWORD k
LEFT JOIN tmp_keyword_usage u ON u.ID_KEYWORD = k.ID_KEYWORD
SET k.TOPIC_DECISION_USAGE = COALESCE(u.N, 0),
    k.TOPIC_DECISION_SOURCE = CASE WHEN k.DAT_CREAT > '2026-03-25' THEN '81' ELSE 'march' END
WHERE k.USED_FOR_T2S_TOPIC IN (0, 1) AND k.TOPIC_DECISION_USAGE IS NULL AND k.TOPIC_DECISION_SOURCE IS NULL;

-- The one-off: due at once.
UPDATE T_WC_TMDB_KEYWORD k
INNER JOIN tmp_keyword_usage u ON u.ID_KEYWORD = k.ID_KEYWORD
SET k.TOPIC_DECISION_USAGE = 0
WHERE COALESCE(k.DELETED, 0) = 0 AND k.USED_FOR_T2S_TOPIC = 0
  AND k.TOPIC_DECISION_SOURCE IN ('march', '81') AND k.TOPIC_DECISION_USAGE > 0
  AND COALESCE(k.CLASSIFIER_CATEGORY, '') NOT IN ('location', 'adjective', 'genre', 'film_technical', 'film_movement', 'production_meta')
  AND COALESCE(k.IS_PERSON, 0) = 0
  AND u.N >= 10;
SELECT ROW_COUNT() AS N_DUE_FOR_ONE_OFF;

SELECT TOPIC_DECISION_SOURCE, USED_FOR_T2S_TOPIC, COUNT(*) AS N_KEYWORDS,
       SUM(TOPIC_DECISION_USAGE = 0) AS N_DECISION_USAGE_0
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0 AND USED_FOR_T2S_TOPIC IS NOT NULL
GROUP BY TOPIC_DECISION_SOURCE, USED_FOR_T2S_TOPIC
ORDER BY TOPIC_DECISION_SOURCE, USED_FOR_T2S_TOPIC;

DROP TEMPORARY TABLE tmp_keyword_usage;
