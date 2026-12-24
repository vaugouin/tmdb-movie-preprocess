-- TMDB-MOVIE-PREPROCESS-087: the doubtful topics Philippe chose to remove on 2026-12-24. Voie 2
-- (Philippe runs it: T_WC_TMDB_KEYWORD is outside the agent's writable tables).
--
-- Second part of the cleaning started by migration-087-property-topics.sql; the two files share no
-- keyword and run in any order. His answers are in doc/topic-property-review-20261224-decisions.json:
-- four groups of the review form go, the thirteen others stay topics.
-- 84 keywords: 78 live topics and 6 twins merged into them.
-- Left out on purpose: "musical theater" (220201), merged into "musical comedy" because both have the
-- same French name. It is a subject, not two genres. Still flagged, it gets its own topic back: the
-- merge step of process 84 clears a twin whose main keyword is no longer a topic.
--
-- Both flags go to 0: process 3 builds a topic when USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0.
-- TOPIC_DECISION_SOURCE = 'human' keeps process 81 from classifying them again. The next process 3
-- deletes the topics, the next embedding-update their vectors. TMDb's own links between films and
-- keywords (T_WC_TMDB_MOVIE_KEYWORD) are not touched. TIM_UPDATED is left alone.
--
-- The "Before" rows keep the old values of every keyword: they are what undoes this file.

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TEMPORARY TABLE tmp_review_087 (ID_KEYWORD int NOT NULL PRIMARY KEY, NEW_CATEGORY varchar(50) NOT NULL);

-- Two genres in one keyword. Comment: name, films + series.
INSERT INTO tmp_review_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (12279, 'genre'),  -- family drama (245 + 150)
    (319434, 'genre'),  -- drama familiar (twin of family drama)
    (304976, 'genre'),  -- romantic drama (103 + 64)
    (339809, 'genre'),  -- romance drama (twin of romantic drama)
    (240462, 'genre'),  -- musical comedy (99 + 22)
    (296093, 'genre'),  -- music comedy (twin of musical comedy)
    (323305, 'genre'),  -- romantic fantasy (26 + 30)
    (352581, 'genre'),  -- comedy horror (41 + 9)
    (309270, 'genre'),  -- comedy thriller (39 + 11)
    (298618, 'genre'),  -- family comedy (34 + 14)
    (323910, 'genre'),  -- sci-fi horror (41 + 5)
    (319190, 'genre'),  -- suspense thriller (33 + 13)
    (183427, 'genre'),  -- horror for children (23 + 15)
    (268104, 'genre'),  -- kid-friendly horror (twin of horror for children)
    (298506, 'genre'),  -- historical fantasy (8 + 24)
    (269709, 'genre'),  -- adventure comedy (23 + 6)
    (276014, 'genre'),  -- historical comedy (21 + 6)
    (338628, 'genre'),  -- crime comedy (20 + 4)
    (232208, 'genre'),  -- romantic thriller (17 + 4)
    (298517, 'genre'),  -- science fantasy (11 + 8)
    (227581, 'genre'),  -- animated horror (16 + 2)
    (352727, 'genre'),  -- suspense mystery (11 + 4)
    (335806, 'genre'),  -- sports comedy (13 + 1)
    (231172, 'genre'),  -- horror mystery (10 + 2)
    (256356, 'genre'),  -- social comedy (9 + 2)
    (337011, 'genre'),  -- fantasy adventure (6 + 4)
    (279115, 'genre'),  -- horror western (9 + 0)
    (367183, 'genre'),  -- sci-fi action (6 + 2)
    (221375, 'genre'),  -- space comedy (4 + 2)
    (295575, 'genre');  -- war story (2 + 2)

-- Nationality or language as an adjective, mostly produced in that country. Comment: name, films + series.
INSERT INTO tmp_review_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (1975, 'adjective'),  -- arabian (103 + 2)
    (10172, 'adjective'),  -- thai (32 + 67)
    (299594, 'adjective'),  -- irish (42 + 23)
    (183570, 'adjective'),  -- danish (53 + 6)
    (163127, 'adjective'),  -- mexican (23 + 7)
    (2807, 'adjective'),  -- finnish (21 + 8)
    (12428, 'adjective'),  -- taiwanese (7 + 20)
    (185663, 'adjective'),  -- romanian (16 + 3)
    (302755, 'adjective'),  -- hungarian (14 + 0)
    (241403, 'adjective'),  -- indonesian (13 + 1)
    (256473, 'adjective'),  -- south african (8 + 5)
    (235395, 'adjective'),  -- scottish (8 + 4)
    (245526, 'adjective'),  -- bulgarian (10 + 0)
    (277122, 'adjective'),  -- colombian (6 + 2)
    (207942, 'adjective'),  -- icelandic (6 + 1)
    (285374, 'adjective'),  -- swedish (4 + 3)
    (290730, 'adjective'),  -- brazilian (1 + 3)
    (272691, 'adjective');  -- ukrainian (4 + 0)

-- National industries and national animation. Comment: name, films + series.
INSERT INTO tmp_review_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (356877, 'production_meta'),  -- jdrama (6 + 661)
    (327811, 'production_meta'),  -- japanese drama (twin of jdrama)
    (315535, 'production_meta'),  -- donghua (30 + 132)
    (204211, 'production_meta'),  -- lakorn (5 + 69)
    (239601, 'production_meta'),  -- european animation (35 + 5)
    (290589, 'production_meta'),  -- western animation (2 + 24)
    (314678, 'production_meta'),  -- ollywood (25 + 0)
    (284361, 'production_meta'),  -- nollywood (15 + 5)
    (355622, 'production_meta'),  -- bollywood (19 + 0)
    (328255, 'production_meta'),  -- coproduction (6 + 11)
    (290640, 'production_meta'),  -- korean animation (6 + 10)
    (341557, 'production_meta'),  -- french animation (4 + 7)
    (287501, 'production_meta'),  -- korean anime (0 + 9)
    (267518, 'production_meta'),  -- yeşilçam (6 + 0)
    (290435, 'production_meta'),  -- japanese-korean coproduction (0 + 5)
    (362682, 'production_meta');  -- french animated series (0 + 4)

-- Archive notes and words that name no subject. Comment: name, films + series.
INSERT INTO tmp_review_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (2803, 'production_meta'),  -- affectation (402 + 72)
    (217043, 'production_meta'),  -- fragment (97 + 0)
    (304435, 'production_meta'),  -- negative (69 + 9)
    (336157, 'production_meta'),  -- preserved george eastman house (46 + 0)
    (357981, 'production_meta'),  -- movie (23 + 0)
    (353480, 'production_meta'),  -- film (twin of movie)
    (337103, 'production_meta'),  -- preserved at the eye film institute netherlands (21 + 0)
    (337743, 'production_meta'),  -- preserved gosfilmofond, russian film archive. (18 + 0)
    (193497, 'production_meta'),  -- special (16 + 0)
    (340460, 'production_meta'),  -- preserved at the archives françaises du film du cnc (9 + 0)
    (337661, 'production_meta'),  -- preserved at cinematheque royale de belgique (7 + 0)
    (336372, 'production_meta'),  -- survival status unknown (7 + 0)
    (339651, 'production_meta'),  -- archives du film du cnc bois d'arcy (6 + 0)
    (339027, 'production_meta'),  -- held in a private archive (4 + 0)
    (339507, 'production_meta'),  -- preserved at cineteca nazionale, rome. (3 + 0)
    (339872, 'production_meta'),  -- preserved at narodni filmovy archive. (3 + 0)
    (340376, 'production_meta'),  -- held by the cineteca italiana in milan. (3 + 0)
    (326755, 'production_meta'),  -- independent (3 + 0)
    (191415, 'production_meta'),  -- special feature (2 + 0)
    (204166, 'production_meta');  -- dvd extra (2 + 0)

SELECT 'Before' AS STEP, k.ID_KEYWORD, k.NAME, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC,
       k.USE_FOR_TAGGING AS TAGGING, k.TOPIC_DECISION_SOURCE AS SOURCE
FROM T_WC_TMDB_KEYWORD k JOIN tmp_review_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
ORDER BY k.ID_KEYWORD;

UPDATE T_WC_TMDB_KEYWORD k JOIN tmp_review_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
SET k.CLASSIFIER_CATEGORY = m.NEW_CATEGORY, k.USED_FOR_T2S_TOPIC = 0, k.USE_FOR_TAGGING = 0,
    k.TOPIC_DECISION_SOURCE = 'human';

SELECT 'After' AS STEP, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC, k.USE_FOR_TAGGING AS TAGGING,
       k.TOPIC_DECISION_SOURCE AS SOURCE, COUNT(*) AS KEYWORDS
FROM T_WC_TMDB_KEYWORD k JOIN tmp_review_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
GROUP BY k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC, k.USE_FOR_TAGGING, k.TOPIC_DECISION_SOURCE;
SELECT 'Expected' AS STEP, COUNT(*) AS KEYWORDS_LISTED FROM tmp_review_087;

-- Twins still flagged behind a removed keyword: only "musical theater" is expected.
SELECT 'Twin left' AS STEP, k.ID_KEYWORD, k.NAME, k.TOPIC_MAIN_ID_KEYWORD
FROM T_WC_TMDB_KEYWORD k JOIN tmp_review_087 m ON m.ID_KEYWORD = k.TOPIC_MAIN_ID_KEYWORD
WHERE COALESCE(k.DELETED, 0) = 0 AND (k.USED_FOR_T2S_TOPIC > 0 OR k.USE_FOR_TAGGING > 0);
