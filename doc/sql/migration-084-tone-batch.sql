-- TMDB-MOVIE-PREPROCESS-084: TMDb's tone vocabulary is not a T2S topic. Voie 2 (Philippe runs it:
-- T_WC_TMDB_KEYWORD is outside the agent's writable tables).
--
-- TMDb added its tone words in one batch: ids 325761 ("admiring") to 325857 ("wry"), 97
-- keywords in alphabetical order (measured in check-084-mood-keywords-20261219.txt, section 7;
-- the ids just before and after are unrelated keywords, so the range is exact). The March
-- classification split this batch three ways: 85 became topics under "other", the rest were
-- refused as "unclear" or "adjective". As topics they carry no subject and sit on well-known
-- films (45 to 75 % of their links, against 16 % for all keywords), so "movies like X" matched
-- Inception with How to Train Your Dragon 3 through "insecure", "speculative", "introspective".
--
-- The decision is written as Philippe's (TOPIC_DECISION_SOURCE = 'human', 2026-12-19), so
-- process 81 never reclassifies these keywords. The next topic run (process 3) deletes their
-- topics and their movie and series links, since a keyword keeps a topic only while
-- USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0 (none of the batch has USE_FOR_TAGGING > 0).
-- TIM_UPDATED is left alone: SQL NOW() is UTC on this server, and the repo writes Paris time.

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

SELECT 'Before' AS STEP, CLASSIFIER_CATEGORY, COALESCE(USED_FOR_T2S_TOPIC, -1) AS TOPIC,
       TOPIC_DECISION_SOURCE, COUNT(*) AS KEYWORDS, SUM(COALESCE(USE_FOR_TAGGING, 0) > 0) AS TAGGING
FROM T_WC_TMDB_KEYWORD
WHERE ID_KEYWORD BETWEEN 325761 AND 325857
GROUP BY CLASSIFIER_CATEGORY, COALESCE(USED_FOR_T2S_TOPIC, -1), TOPIC_DECISION_SOURCE;

UPDATE T_WC_TMDB_KEYWORD
SET CLASSIFIER_CATEGORY = 'adjective',
    USED_FOR_T2S_TOPIC = 0,
    TOPIC_DECISION_SOURCE = 'human'
WHERE ID_KEYWORD BETWEEN 325761 AND 325857;

SELECT 'After' AS STEP, CLASSIFIER_CATEGORY, COALESCE(USED_FOR_T2S_TOPIC, -1) AS TOPIC,
       TOPIC_DECISION_SOURCE, COUNT(*) AS KEYWORDS, SUM(COALESCE(USE_FOR_TAGGING, 0) > 0) AS TAGGING
FROM T_WC_TMDB_KEYWORD
WHERE ID_KEYWORD BETWEEN 325761 AND 325857
GROUP BY CLASSIFIER_CATEGORY, COALESCE(USED_FOR_T2S_TOPIC, -1), TOPIC_DECISION_SOURCE;

-- Topics still alive for the batch: expected 85 now, 0 after the next process 3.
SELECT COUNT(*) AS BATCH_TOPICS_UNTIL_NEXT_PROCESS_3
FROM T_WC_T2S_TOPIC t
WHERE t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD BETWEEN 325761 AND 325857 AND COALESCE(t.DELETED, 0) = 0;
