-- TMDB-MOVIE-PREPROCESS-079: the answers of process 83, and the agreement of Haiku with Opus.
--
-- Process 82 applies a kind of verdict ("fold", "spread") only once it is listed in
-- ARR_CHARACTER_VERDICT_APPLIED (tmdb_preprocess_characters.py). This file gives what that
-- decision needs: how many questions were answered, by which model, and on the questions
-- both models answered, how often Haiku says what Opus says, with every disagreement listed.
-- The bar set with Philippe on 2026-12-14: 90 % agreement for a kind before it is applied.
--
-- ROUTING: SELECT only: route 1.
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/check-079-character-verdicts.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 1. The questions, by kind, model and status, with the tokens spent.
SELECT VERDICT_KIND, MODEL, STATUS, COUNT(*) AS QUESTIONS, COUNT(DISTINCT ID_BATCH) AS BATCHES,
       SUM(INPUT_TOKENS) AS INPUT_TOKENS, SUM(OUTPUT_TOKENS) AS OUTPUT_TOKENS, MIN(DAT_CREAT) AS FIRST_ASKED, MAX(TIM_UPDATED) AS LAST_UPDATE
FROM T_WC_T2S_CHARACTER_VERDICT WHERE COALESCE(DELETED, 0) = 0
GROUP BY VERDICT_KIND, MODEL, STATUS ORDER BY VERDICT_KIND, MODEL, STATUS;

-- 2. The verdicts of Haiku, by kind.
SELECT VERDICT_KIND, VERDICT, COUNT(*) AS QUESTIONS
FROM T_WC_T2S_CHARACTER_VERDICT
WHERE MODEL = 'claude-haiku-5-5' AND STATUS = 'done' AND COALESCE(DELETED, 0) = 0
GROUP BY VERDICT_KIND, VERDICT ORDER BY VERDICT_KIND, VERDICT;

-- 3. Agreement on the questions both answered: the share where Haiku says what Opus says,
-- and the share of Haiku's applied verdicts ('different', 'yes') that Opus confirms.
SELECT h.VERDICT_KIND, COUNT(*) AS BOTH_ANSWERED,
       SUM(h.VERDICT = o.VERDICT) AS SAME_VERDICT,
       ROUND(100 * SUM(h.VERDICT = o.VERDICT) / COUNT(*), 1) AS AGREEMENT_PCT,
       SUM(h.VERDICT IN ('different', 'yes')) AS HAIKU_APPLIED,
       SUM(h.VERDICT IN ('different', 'yes') AND o.VERDICT = h.VERDICT) AS OPUS_CONFIRMS,
       ROUND(100 * SUM(h.VERDICT IN ('different', 'yes') AND o.VERDICT = h.VERDICT)
             / NULLIF(SUM(h.VERDICT IN ('different', 'yes')), 0), 1) AS APPLIED_PRECISION_PCT
FROM T_WC_T2S_CHARACTER_VERDICT h
INNER JOIN T_WC_T2S_CHARACTER_VERDICT o
  ON o.VERDICT_KIND = h.VERDICT_KIND AND o.SUBJECT_KEY = h.SUBJECT_KEY AND o.MODEL = 'claude-opus-5-5' AND o.STATUS = 'done'
WHERE h.MODEL = 'claude-haiku-5-5' AND h.STATUS = 'done'
GROUP BY h.VERDICT_KIND;

-- 4. Every disagreement, with both reasons.
SELECT h.VERDICT_KIND, h.SUBJECT_KEY, h.VERDICT AS HAIKU, o.VERDICT AS OPUS,
       LEFT(h.REASON, 160) AS HAIKU_REASON, LEFT(o.REASON, 160) AS OPUS_REASON
FROM T_WC_T2S_CHARACTER_VERDICT h
INNER JOIN T_WC_T2S_CHARACTER_VERDICT o
  ON o.VERDICT_KIND = h.VERDICT_KIND AND o.SUBJECT_KEY = h.SUBJECT_KEY AND o.MODEL = 'claude-opus-5-5' AND o.STATUS = 'done'
WHERE h.MODEL = 'claude-haiku-5-5' AND h.STATUS = 'done' AND h.VERDICT <> o.VERDICT
ORDER BY h.VERDICT_KIND, h.SUBJECT_KEY
LIMIT 200;

-- 5. The folds Haiku judges different (what "fold" would undo), with the names.
SELECT v.ID_WIKIDATA, ci.ITEM_NAME, v.ID_WIKIDATA_MAIN, c.CHARACTER_NAME, LEFT(v.REASON, 160) AS REASON
FROM T_WC_T2S_CHARACTER_VERDICT v
LEFT JOIN T_WC_T2S_CHARACTER_ITEM ci ON ci.ID_WIKIDATA = v.ID_WIKIDATA
LEFT JOIN T_WC_T2S_CHARACTER c ON c.CHARACTER_UID = v.CHARACTER_UID
WHERE v.VERDICT_KIND = 'fold' AND v.MODEL = 'claude-haiku-5-5' AND v.STATUS = 'done' AND v.VERDICT = 'different'
ORDER BY c.CHARACTER_NAME
LIMIT 200;

-- 6. The spread verdicts of Haiku for the characters of the evaluations (Napoleon, Q, Maigret).
SELECT c.CHARACTER_NAME, v.KIND, v.ID_WORK, COALESCE(m.MOVIE_TITLE, s.SERIE_TITLE) AS TITLE, v.CAST_KEY, v.VERDICT, LEFT(v.REASON, 140) AS REASON
FROM T_WC_T2S_CHARACTER_VERDICT v
LEFT JOIN T_WC_T2S_CHARACTER c ON c.CHARACTER_UID = v.CHARACTER_UID
LEFT JOIN T_WC_T2S_MOVIE m ON v.KIND = 'movie' AND m.ID_MOVIE = v.ID_WORK
LEFT JOIN T_WC_T2S_SERIE s ON v.KIND = 'serie' AND s.ID_SERIE = v.ID_WORK
WHERE v.VERDICT_KIND = 'spread' AND v.MODEL = 'claude-haiku-5-5' AND v.STATUS = 'done'
  AND v.CHARACTER_UID IN ('wd:Q517', 'wd:Q287297', 'wd:Q830561')
ORDER BY c.CHARACTER_NAME, v.VERDICT, TITLE
LIMIT 300;

-- 7. Errors, the first reasons.
SELECT VERDICT_KIND, MODEL, LEFT(REASON, 200) AS REASON, COUNT(*) AS N
FROM T_WC_T2S_CHARACTER_VERDICT WHERE STATUS = 'error'
GROUP BY VERDICT_KIND, MODEL, LEFT(REASON, 200) ORDER BY N DESC LIMIT 20;
