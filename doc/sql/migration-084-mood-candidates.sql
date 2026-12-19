-- TMDB-MOVIE-PREPROCESS-084: mood keywords outside TMDb's tone batch are not T2S topics.
-- Voie 2 (Philippe runs it: T_WC_TMDB_KEYWORD is outside the agent's writable tables).
-- RUN ONLY AFTER REVIEW of doc/084-mood-candidates-review.md: each id below is a keyword read
-- as a mood or tone adjective (how a film or a character feels, not what it is about). To keep
-- one as a topic, delete its line; to drop an "unsure" one, add it.
--
-- Same decision as migration-084-tone-batch.sql: category adjective, topic 0, written as
-- Philippe's (TOPIC_DECISION_SOURCE = 'human') so that process 81 never reclassifies them;
-- the next process 3 deletes their topics. TIM_UPDATED is left alone (SQL NOW() is UTC here).

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TEMPORARY TABLE tmp_mood_084 (ID_KEYWORD int NOT NULL PRIMARY KEY);
INSERT INTO tmp_mood_084 (ID_KEYWORD) VALUES
    (309974),  -- absurd
    (200918),  -- angry
    (251667),  -- anxious
    (15208),  -- biting
    (324886),  -- bitter
    (34136),  -- blunt
    (290395),  -- casual
    (266753),  -- cautionary
    (270813),  -- clinical
    (315053),  -- critical
    (194998),  -- curious
    (33424),  -- cynical
    (305168),  -- depressed
    (232076),  -- desperate
    (201125),  -- detached
    (301096),  -- direct
    (199524),  -- disturbed
    (203493),  -- domineering
    (261264),  -- dreary
    (316241),  -- egotistical
    (311998),  -- furious
    (202760),  -- hopeless
    (201864),  -- hostile
    (202798),  -- insecure
    (269808),  -- introspective
    (230556),  -- ironic
    (276775),  -- irreverent
    (303310),  -- joyous
    (254167),  -- loving
    (162810),  -- macabre
    (244530),  -- malicious
    (197056),  -- meditative
    (256330),  -- mischievous
    (197582),  -- mysterious
    (208251),  -- nervous
    (201456),  -- paranoid
    (281445),  -- pathetic
    (157701),  -- psychotic
    (178895),  -- questioning
    (225219),  -- reflective
    (267876),  -- relaxed
    (315310),  -- reminiscent
    (625),  -- sadistic
    (225012),  -- satirical
    (319319),  -- sentimental
    (271944),  -- serene
    (276605),  -- serious
    (322255),  -- sinister
    (211659),  -- somber
    (190531),  -- speculative
    (288586),  -- stern
    (173971),  -- taunting
    (316832),  -- tense
    (210434),  -- thoughtful
    (205276),  -- vexed
    (263959),  -- vindictive
    (281659);  -- wistful

SELECT 'Before' AS STEP, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC, k.TOPIC_DECISION_SOURCE,
       COUNT(*) AS KEYWORDS, SUM(COALESCE(k.USE_FOR_TAGGING, 0) > 0) AS TAGGING
FROM T_WC_TMDB_KEYWORD k JOIN tmp_mood_084 m ON m.ID_KEYWORD = k.ID_KEYWORD
GROUP BY k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC, k.TOPIC_DECISION_SOURCE;

UPDATE T_WC_TMDB_KEYWORD k JOIN tmp_mood_084 m ON m.ID_KEYWORD = k.ID_KEYWORD
SET k.CLASSIFIER_CATEGORY = 'adjective', k.USED_FOR_T2S_TOPIC = 0, k.TOPIC_DECISION_SOURCE = 'human';

-- A keyword with USE_FOR_TAGGING > 0 keeps its topic whatever USED_FOR_T2S_TOPIC says: listed here.
SELECT 'After' AS STEP, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC, k.TOPIC_DECISION_SOURCE,
       COUNT(*) AS KEYWORDS, SUM(COALESCE(k.USE_FOR_TAGGING, 0) > 0) AS TAGGING
FROM T_WC_TMDB_KEYWORD k JOIN tmp_mood_084 m ON m.ID_KEYWORD = k.ID_KEYWORD
GROUP BY k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC, k.TOPIC_DECISION_SOURCE;
SELECT k.ID_KEYWORD, k.NAME, k.USE_FOR_TAGGING
FROM T_WC_TMDB_KEYWORD k JOIN tmp_mood_084 m ON m.ID_KEYWORD = k.ID_KEYWORD
WHERE COALESCE(k.USE_FOR_TAGGING, 0) > 0;
