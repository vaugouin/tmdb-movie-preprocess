-- fix-082-twin-review-20261215.sql: write Philippe's decisions on the near-twin verdicts of
-- 2026-12-15 (TMDB-MOVIE-PREPROCESS-082, doc/topic-twin-review-20261215.md, validated with
-- the form doc/topic-twin-review-20261215.html: every recommendation accepted). Writes
-- T_WC_T2S_TOPIC_TWIN: route 2, Philippe runs it with runsqlvaugouindb.sh.
--
-- A detached keyword set (one keyword, or a few that stay together) gets VERDICT 'distinct'
-- from Philippe on every "same" pair that has exactly one side in the set: the set leaves its
-- merge group and keeps its own topic, and the rest of the group still merges. VERDICT_SOURCE
-- 'human' is never judged again by process 84. Cases 53 to 78 (keep) write nothing.
-- Nothing merges until TOPIC_TWIN_MERGE=1 is set in the .env of the clone.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 1. Before: the "same" pairs that will become "distinct".
SELECT v.ID_KEYWORD_A, v.NAME_A, v.ID_KEYWORD_B, v.NAME_B, v.VERDICT, v.VERDICT_SOURCE
FROM T_WC_T2S_TOPIC_TWIN v
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0 AND (
((v.ID_KEYWORD_A IN (326020)) XOR (v.ID_KEYWORD_B IN (326020))) -- case 1
   OR       ((v.ID_KEYWORD_A IN (191318)) XOR (v.ID_KEYWORD_B IN (191318))) -- case 2
   OR       ((v.ID_KEYWORD_A IN (15079)) XOR (v.ID_KEYWORD_B IN (15079))) -- case 3
   OR       ((v.ID_KEYWORD_A IN (283874)) XOR (v.ID_KEYWORD_B IN (283874))) -- case 4
   OR       ((v.ID_KEYWORD_A IN (180199)) XOR (v.ID_KEYWORD_B IN (180199))) -- case 4
   OR       ((v.ID_KEYWORD_A IN (209242)) XOR (v.ID_KEYWORD_B IN (209242))) -- case 4
   OR       ((v.ID_KEYWORD_A IN (8207)) XOR (v.ID_KEYWORD_B IN (8207))) -- case 5
   OR       ((v.ID_KEYWORD_A IN (10454,316076)) XOR (v.ID_KEYWORD_B IN (10454,316076))) -- case 5
   OR       ((v.ID_KEYWORD_A IN (173374)) XOR (v.ID_KEYWORD_B IN (173374))) -- case 6
   OR       ((v.ID_KEYWORD_A IN (189092)) XOR (v.ID_KEYWORD_B IN (189092))) -- case 7
   OR       ((v.ID_KEYWORD_A IN (1621,372912)) XOR (v.ID_KEYWORD_B IN (1621,372912))) -- case 8
   OR       ((v.ID_KEYWORD_A IN (14604,10261)) XOR (v.ID_KEYWORD_B IN (14604,10261))) -- case 9
   OR       ((v.ID_KEYWORD_A IN (157908,215130)) XOR (v.ID_KEYWORD_B IN (157908,215130))) -- case 10
   OR       ((v.ID_KEYWORD_A IN (1004)) XOR (v.ID_KEYWORD_B IN (1004))) -- case 11
   OR       ((v.ID_KEYWORD_A IN (2416)) XOR (v.ID_KEYWORD_B IN (2416))) -- case 11
   OR       ((v.ID_KEYWORD_A IN (9743)) XOR (v.ID_KEYWORD_B IN (9743))) -- case 12
   OR       ((v.ID_KEYWORD_A IN (15137)) XOR (v.ID_KEYWORD_B IN (15137))) -- case 13
   OR       ((v.ID_KEYWORD_A IN (11723)) XOR (v.ID_KEYWORD_B IN (11723))) -- case 14
   OR       ((v.ID_KEYWORD_A IN (222334)) XOR (v.ID_KEYWORD_B IN (222334))) -- case 15
   OR       ((v.ID_KEYWORD_A IN (189119)) XOR (v.ID_KEYWORD_B IN (189119))) -- case 16
   OR       ((v.ID_KEYWORD_A IN (10202)) XOR (v.ID_KEYWORD_B IN (10202))) -- case 17
   OR       ((v.ID_KEYWORD_A IN (185974)) XOR (v.ID_KEYWORD_B IN (185974))) -- case 18
   OR       ((v.ID_KEYWORD_A IN (294265)) XOR (v.ID_KEYWORD_B IN (294265))) -- case 19
   OR       ((v.ID_KEYWORD_A IN (197715)) XOR (v.ID_KEYWORD_B IN (197715))) -- case 20
   OR       ((v.ID_KEYWORD_A IN (8783)) XOR (v.ID_KEYWORD_B IN (8783))) -- case 21
   OR       ((v.ID_KEYWORD_A IN (208736)) XOR (v.ID_KEYWORD_B IN (208736))) -- case 22
   OR       ((v.ID_KEYWORD_A IN (162275)) XOR (v.ID_KEYWORD_B IN (162275))) -- case 23
   OR       ((v.ID_KEYWORD_A IN (41351)) XOR (v.ID_KEYWORD_B IN (41351))) -- case 24
   OR       ((v.ID_KEYWORD_A IN (238144)) XOR (v.ID_KEYWORD_B IN (238144))) -- case 25
   OR       ((v.ID_KEYWORD_A IN (268132)) XOR (v.ID_KEYWORD_B IN (268132))) -- case 26
   OR       ((v.ID_KEYWORD_A IN (185454)) XOR (v.ID_KEYWORD_B IN (185454))) -- case 27
   OR       ((v.ID_KEYWORD_A IN (890)) XOR (v.ID_KEYWORD_B IN (890))) -- case 28
   OR       ((v.ID_KEYWORD_A IN (162521)) XOR (v.ID_KEYWORD_B IN (162521))) -- case 29
   OR       ((v.ID_KEYWORD_A IN (336633)) XOR (v.ID_KEYWORD_B IN (336633))) -- case 30
   OR       ((v.ID_KEYWORD_A IN (169079)) XOR (v.ID_KEYWORD_B IN (169079))) -- case 31
   OR       ((v.ID_KEYWORD_A IN (155718)) XOR (v.ID_KEYWORD_B IN (155718))) -- case 32
   OR       ((v.ID_KEYWORD_A IN (3874)) XOR (v.ID_KEYWORD_B IN (3874))) -- case 33
   OR       ((v.ID_KEYWORD_A IN (6069)) XOR (v.ID_KEYWORD_B IN (6069))) -- case 34
   OR       ((v.ID_KEYWORD_A IN (6324)) XOR (v.ID_KEYWORD_B IN (6324))) -- case 35
   OR       ((v.ID_KEYWORD_A IN (814)) XOR (v.ID_KEYWORD_B IN (814))) -- case 36
   OR       ((v.ID_KEYWORD_A IN (2317)) XOR (v.ID_KEYWORD_B IN (2317))) -- case 37
   OR       ((v.ID_KEYWORD_A IN (164296)) XOR (v.ID_KEYWORD_B IN (164296))) -- case 38
   OR       ((v.ID_KEYWORD_A IN (270346)) XOR (v.ID_KEYWORD_B IN (270346))) -- case 39
   OR       ((v.ID_KEYWORD_A IN (228192)) XOR (v.ID_KEYWORD_B IN (228192))) -- case 40
   OR       ((v.ID_KEYWORD_A IN (384590)) XOR (v.ID_KEYWORD_B IN (384590))) -- case 41
   OR       ((v.ID_KEYWORD_A IN (15164)) XOR (v.ID_KEYWORD_B IN (15164))) -- case 42
   OR       ((v.ID_KEYWORD_A IN (215656)) XOR (v.ID_KEYWORD_B IN (215656))) -- case 43
   OR       ((v.ID_KEYWORD_A IN (194268)) XOR (v.ID_KEYWORD_B IN (194268))) -- case 44
   OR       ((v.ID_KEYWORD_A IN (182414)) XOR (v.ID_KEYWORD_B IN (182414))) -- case 45
   OR       ((v.ID_KEYWORD_A IN (3777)) XOR (v.ID_KEYWORD_B IN (3777))) -- case 46
   OR       ((v.ID_KEYWORD_A IN (199732)) XOR (v.ID_KEYWORD_B IN (199732))) -- case 47
   OR       ((v.ID_KEYWORD_A IN (199236)) XOR (v.ID_KEYWORD_B IN (199236))) -- case 48
   OR       ((v.ID_KEYWORD_A IN (12011)) XOR (v.ID_KEYWORD_B IN (12011))) -- case 49
   OR       ((v.ID_KEYWORD_A IN (217807)) XOR (v.ID_KEYWORD_B IN (217807))) -- case 50
   OR       ((v.ID_KEYWORD_A IN (215061)) XOR (v.ID_KEYWORD_B IN (215061))) -- case 51
   OR       ((v.ID_KEYWORD_A IN (275950)) XOR (v.ID_KEYWORD_B IN (275950))) -- case 52
)
ORDER BY v.ID_KEYWORD_A, v.ID_KEYWORD_B;

-- 2. The decisions. TIM_UPDATED in Paris time, as process 84 writes it.
SET @strnow = CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', 'Europe/Paris');
SET @strnow = COALESCE(@strnow, NOW());
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 1: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (326020)) XOR (v.ID_KEYWORD_B IN (326020))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 2: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (191318)) XOR (v.ID_KEYWORD_B IN (191318))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 3: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (15079)) XOR (v.ID_KEYWORD_B IN (15079))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 4: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (283874)) XOR (v.ID_KEYWORD_B IN (283874))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 4: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (180199)) XOR (v.ID_KEYWORD_B IN (180199))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 4: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (209242)) XOR (v.ID_KEYWORD_B IN (209242))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 5: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (8207)) XOR (v.ID_KEYWORD_B IN (8207))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 5: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (10454,316076)) XOR (v.ID_KEYWORD_B IN (10454,316076))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 6: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (173374)) XOR (v.ID_KEYWORD_B IN (173374))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 7: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (189092)) XOR (v.ID_KEYWORD_B IN (189092))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 8: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (1621,372912)) XOR (v.ID_KEYWORD_B IN (1621,372912))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 9: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (14604,10261)) XOR (v.ID_KEYWORD_B IN (14604,10261))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 10: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (157908,215130)) XOR (v.ID_KEYWORD_B IN (157908,215130))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 11: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (1004)) XOR (v.ID_KEYWORD_B IN (1004))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 11: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (2416)) XOR (v.ID_KEYWORD_B IN (2416))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 12: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (9743)) XOR (v.ID_KEYWORD_B IN (9743))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 13: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (15137)) XOR (v.ID_KEYWORD_B IN (15137))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 14: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (11723)) XOR (v.ID_KEYWORD_B IN (11723))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 15: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (222334)) XOR (v.ID_KEYWORD_B IN (222334))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 16: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (189119)) XOR (v.ID_KEYWORD_B IN (189119))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 17: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (10202)) XOR (v.ID_KEYWORD_B IN (10202))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 18: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (185974)) XOR (v.ID_KEYWORD_B IN (185974))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 19: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (294265)) XOR (v.ID_KEYWORD_B IN (294265))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 20: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (197715)) XOR (v.ID_KEYWORD_B IN (197715))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 21: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (8783)) XOR (v.ID_KEYWORD_B IN (8783))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 22: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (208736)) XOR (v.ID_KEYWORD_B IN (208736))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 23: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (162275)) XOR (v.ID_KEYWORD_B IN (162275))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 24: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (41351)) XOR (v.ID_KEYWORD_B IN (41351))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 25: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (238144)) XOR (v.ID_KEYWORD_B IN (238144))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 26: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (268132)) XOR (v.ID_KEYWORD_B IN (268132))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 27: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (185454)) XOR (v.ID_KEYWORD_B IN (185454))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 28: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (890)) XOR (v.ID_KEYWORD_B IN (890))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 29: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (162521)) XOR (v.ID_KEYWORD_B IN (162521))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 30: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (336633)) XOR (v.ID_KEYWORD_B IN (336633))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 31: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (169079)) XOR (v.ID_KEYWORD_B IN (169079))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 32: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (155718)) XOR (v.ID_KEYWORD_B IN (155718))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 33: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (3874)) XOR (v.ID_KEYWORD_B IN (3874))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 34: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (6069)) XOR (v.ID_KEYWORD_B IN (6069))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 35: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (6324)) XOR (v.ID_KEYWORD_B IN (6324))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 36: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (814)) XOR (v.ID_KEYWORD_B IN (814))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 37: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (2317)) XOR (v.ID_KEYWORD_B IN (2317))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 38: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (164296)) XOR (v.ID_KEYWORD_B IN (164296))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 39: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (270346)) XOR (v.ID_KEYWORD_B IN (270346))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 40: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (228192)) XOR (v.ID_KEYWORD_B IN (228192))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 41: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (384590)) XOR (v.ID_KEYWORD_B IN (384590))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 42: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (15164)) XOR (v.ID_KEYWORD_B IN (15164))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 43: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (215656)) XOR (v.ID_KEYWORD_B IN (215656))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 44: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (194268)) XOR (v.ID_KEYWORD_B IN (194268))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 45: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (182414)) XOR (v.ID_KEYWORD_B IN (182414))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 46: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (3777)) XOR (v.ID_KEYWORD_B IN (3777))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 47: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (199732)) XOR (v.ID_KEYWORD_B IN (199732))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 48: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (199236)) XOR (v.ID_KEYWORD_B IN (199236))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 49: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (12011)) XOR (v.ID_KEYWORD_B IN (12011))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 50: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (217807)) XOR (v.ID_KEYWORD_B IN (217807))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 51: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (215061)) XOR (v.ID_KEYWORD_B IN (215061))));
UPDATE T_WC_T2S_TOPIC_TWIN v
SET v.VERDICT = 'distinct', v.REASON = 'Philippe, review of 2026-12-15, case 52: detached',
    v.TIM_UPDATED = @strnow, v.VERDICT_SOURCE = 'human'
WHERE v.VERDICT = 'same' AND COALESCE(v.DELETED, 0) = 0
  AND (((v.ID_KEYWORD_A IN (275950)) XOR (v.ID_KEYWORD_B IN (275950))));

-- 3. After: verdicts by kind and source, then the human ones of this review.
SELECT VERDICT, VERDICT_SOURCE, COUNT(*) AS PAIRS
FROM T_WC_T2S_TOPIC_TWIN WHERE COALESCE(DELETED, 0) = 0
GROUP BY VERDICT, VERDICT_SOURCE ORDER BY VERDICT, VERDICT_SOURCE;

SELECT ID_KEYWORD_A, NAME_A, ID_KEYWORD_B, NAME_B, VERDICT, REASON
FROM T_WC_T2S_TOPIC_TWIN
WHERE VERDICT_SOURCE = 'human' AND REASON LIKE 'Philippe, review of 2026-12-15,%'
ORDER BY ID_KEYWORD_A, ID_KEYWORD_B;
