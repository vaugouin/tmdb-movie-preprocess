-- migration-082-topic-twins.sql (TMDB-MOVIE-PREPROCESS-082). DDL only, route 2 (Philippe), once.
-- Rerunnable: every column, key and table is IF NOT EXISTS. Writes no data: until a pair is
-- judged and a merge written, every keyword keeps its own topic exactly as today.
-- Afterwards: structurevaugouindb.sh (z-structure).
--
-- Why: TMDb holds one subject under several keywords ("hitman" and "hitmen", "boxe" and
-- "boxing", "contract killer" and "hired killer"), and process 3 builds one topic per keyword,
-- so the films of the subject are split: a question that resolves to "hitman" (365 works on
-- 2026-12-14) misses the films tagged only "hitmen" (8). The census of 2026-12-14
-- (doc/sql/check-082-near-twin-topics.sql) found 1,195 French names shared by 2,673 live topics,
-- and 4,120 films that the larger topic of the 100 largest pairs did not list.
--
-- The rule these columns carry:
--   1. Process 84 proposes candidate pairs of topic keywords (same French name, singular and
--      plural in either language, a keyword's name equal to the other's French name) and asks
--      Claude, with sample titles of each, whether both name one subject. Each answer is kept
--      in T_WC_T2S_TOPIC_TWIN, so a pair is judged once, and again only if TMDb renames one
--      of the two keywords. Homonyms are why a model judges and not the names alone: "vol"
--      is both robbery and flying, "campagne" both countryside and campaign.
--   2. The keywords joined by "same" verdicts form a group. The most used keyword of the group
--      (works its topic lists) is its main keyword; the others get TOPIC_MAIN_ID_KEYWORD = the
--      main keyword. Once chosen, a main keyword stays main while it is in the group, so topic
--      ids do not change from night to night.
--   3. Process 3 then builds the main keyword's topic from the works of every keyword of the
--      group (each work once), and deletes the twins' own topics.
--   4. A person can overrule (review screen T2S-BACK-012): a verdict whose VERDICT_SOURCE is
--      'human' is never replaced by process 84.

ALTER TABLE T_WC_TMDB_KEYWORD
  ADD COLUMN IF NOT EXISTS `TOPIC_MAIN_ID_KEYWORD` int(11) DEFAULT NULL COMMENT 'set on a twin keyword: the keyword whose topic lists its works, its own topic is deleted (tmdb-movie-preprocess process 84). NULL: the keyword has its own topic' AFTER `TOPIC_DECISION_SOURCE`,
  ADD KEY IF NOT EXISTS `TOPIC_MAIN_ID_KEYWORD` (`TOPIC_MAIN_ID_KEYWORD`);

CREATE TABLE IF NOT EXISTS `T_WC_T2S_TOPIC_TWIN` (
  `ID_KEYWORD_A` int(11) NOT NULL COMMENT 'the smaller ID_KEYWORD of the pair',
  `ID_KEYWORD_B` int(11) NOT NULL COMMENT 'the larger ID_KEYWORD of the pair',
  `NAME_A` varchar(250) DEFAULT NULL COMMENT 'NAME of keyword A when judged: a TMDb rename sends the pair again',
  `NAME_B` varchar(250) DEFAULT NULL COMMENT 'NAME of keyword B when judged',
  `SIGNALS` varchar(50) DEFAULT NULL COMMENT 'why the pair was proposed: fr (same French name), fr_plural, en_plural, cross (one name is the other French name), comma separated',
  `VERDICT` varchar(10) DEFAULT NULL COMMENT 'same (one subject, merged), distinct (kept apart), unsure (kept apart, asked again only if a name changes)',
  `VERDICT_SOURCE` varchar(10) DEFAULT NULL COMMENT '84 (process 84, Claude) or human (T2S-BACK-012, never replaced by process 84)',
  `REASON` varchar(500) DEFAULT NULL COMMENT 'one sentence from the model or the person',
  `MODEL` varchar(40) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  PRIMARY KEY (`ID_KEYWORD_A`, `ID_KEYWORD_B`),
  KEY `ID_KEYWORD_B` (`ID_KEYWORD_B`),
  KEY `VERDICT` (`VERDICT`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  COMMENT='Verdicts on pairs of topic keywords that may name one subject (tmdb-movie-preprocess process 84, TMDB-MOVIE-PREPROCESS-082)';

SELECT
  (SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
     AND TABLE_NAME = 'T_WC_TMDB_KEYWORD' AND COLUMN_NAME = 'TOPIC_MAIN_ID_KEYWORD') AS COLUMN_ADDED,
  (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
     AND TABLE_NAME = 'T_WC_T2S_TOPIC_TWIN') AS TABLE_CREATED,
  (SELECT COUNT(*) FROM T_WC_TMDB_KEYWORD WHERE TOPIC_MAIN_ID_KEYWORD IS NOT NULL) AS KEYWORDS_MERGED;
