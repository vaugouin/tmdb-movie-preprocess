-- TMDB-MOVIE-PREPROCESS-087: did the two topic removals take effect? Read-only (agent account).
-- PART 1 = migration-087-property-topics.sql (271 keywords), PART 2 = migration-087-reviewed-topics.sql
-- (84). Run it once right after the migrations (section 1 right, topics still there), and again after
-- the next process 3 (sections 3 and 4 then show no topic left, and "musical theater" back).

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TEMPORARY TABLE tmp_removed_087 (ID_KEYWORD int NOT NULL PRIMARY KEY, PART int NOT NULL, NEW_CATEGORY varchar(50) NOT NULL) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO tmp_removed_087 (ID_KEYWORD, PART, NEW_CATEGORY) VALUES
    (263548, 1, 'production_meta'), (345914, 1, 'production_meta'), (331051, 1, 'production_meta'), (357154, 1, 'production_meta'), (309328, 1, 'production_meta'),
    (345864, 1, 'production_meta'), (355624, 1, 'production_meta'), (358806, 1, 'production_meta'), (207136, 1, 'production_meta'), (186780, 1, 'production_meta'),
    (335648, 1, 'production_meta'), (294074, 1, 'production_meta'), (154802, 1, 'film_technical'), (255150, 1, 'film_technical'), (266186, 1, 'film_technical'),
    (299242, 1, 'film_technical'), (340681, 1, 'film_technical'), (236870, 1, 'film_technical'), (356718, 1, 'film_technical'), (181235, 1, 'film_technical'),
    (299545, 1, 'film_technical'), (314698, 1, 'film_technical'), (357531, 1, 'film_technical'), (361867, 1, 'film_technical'), (337193, 1, 'film_technical'),
    (361849, 1, 'film_technical'), (185013, 1, 'film_technical'), (361927, 1, 'film_technical'), (361716, 1, 'film_technical'), (362404, 1, 'film_technical'),
    (362499, 1, 'film_technical'), (361686, 1, 'film_technical'), (329266, 1, 'film_technical'), (315517, 1, 'film_technical'), (325191, 1, 'film_technical'),
    (331697, 1, 'film_technical'), (208776, 1, 'film_technical'), (166766, 1, 'film_technical'), (210486, 1, 'film_technical'), (11162, 1, 'production_meta'),
    (345228, 1, 'production_meta'), (356974, 1, 'production_meta'), (294531, 1, 'production_meta'), (9840, 1, 'genre'), (293198, 1, 'genre'),
    (281358, 1, 'genre'), (345423, 1, 'genre'), (191509, 1, 'genre'), (193164, 1, 'genre'), (287029, 1, 'genre'),
    (287219, 1, 'genre'), (197715, 1, 'genre'), (333133, 1, 'genre'), (6513, 1, 'genre'), (249004, 1, 'genre'),
    (259345, 1, 'genre'), (288394, 1, 'genre'), (320042, 1, 'genre'), (272789, 1, 'genre'), (280566, 1, 'genre'),
    (324284, 1, 'genre'), (328163, 1, 'genre'), (248714, 1, 'genre'), (274978, 1, 'genre'), (320073, 1, 'genre'),
    (9807, 1, 'film_movement'), (9887, 1, 'film_movement'), (342858, 1, 'film_movement'), (264722, 1, 'film_movement'), (302211, 1, 'film_movement'),
    (190756, 1, 'film_movement'), (252193, 1, 'film_movement'), (244516, 1, 'film_movement'), (228988, 1, 'film_movement'), (215010, 1, 'film_movement'),
    (299086, 1, 'film_movement'), (279111, 1, 'film_movement'), (315002, 1, 'film_movement'), (224322, 1, 'film_movement'), (222805, 1, 'film_movement'),
    (209998, 1, 'film_movement'), (349033, 1, 'film_movement'), (252192, 1, 'film_movement'), (156764, 1, 'film_movement'), (10601, 1, 'film_movement'),
    (257873, 1, 'film_movement'), (818, 1, 'production_meta'), (359519, 1, 'production_meta'), (13141, 1, 'production_meta'), (10181, 1, 'production_meta'),
    (9717, 1, 'production_meta'), (333822, 1, 'production_meta'), (269769, 1, 'production_meta'), (156866, 1, 'production_meta'), (319900, 1, 'production_meta'),
    (41645, 1, 'production_meta'), (165317, 1, 'production_meta'), (288474, 1, 'production_meta'), (18712, 1, 'production_meta'), (222243, 1, 'production_meta'),
    (222216, 1, 'production_meta'), (10244, 1, 'production_meta'), (323477, 1, 'production_meta'), (290667, 1, 'production_meta'), (252342, 1, 'production_meta'),
    (239125, 1, 'production_meta'), (189140, 1, 'production_meta'), (363862, 1, 'production_meta'), (330193, 1, 'production_meta'), (360324, 1, 'production_meta'),
    (344373, 1, 'production_meta'), (341832, 1, 'production_meta'), (337985, 1, 'production_meta'), (344283, 1, 'production_meta'), (379300, 1, 'production_meta'),
    (334467, 1, 'production_meta'), (348023, 1, 'production_meta'), (185343, 1, 'production_meta'), (339007, 1, 'production_meta'), (179411, 1, 'production_meta'),
    (9714, 1, 'production_meta'), (244917, 1, 'production_meta'), (325286, 1, 'production_meta'), (186849, 1, 'production_meta'), (286957, 1, 'production_meta'),
    (214595, 1, 'production_meta'), (359929, 1, 'production_meta'), (340910, 1, 'production_meta'), (317607, 1, 'production_meta'), (241353, 1, 'production_meta'),
    (9663, 1, 'production_meta'), (321763, 1, 'production_meta'), (358332, 1, 'production_meta'), (203063, 1, 'production_meta'), (310003, 1, 'production_meta'),
    (230887, 1, 'production_meta'), (342616, 1, 'production_meta'), (323812, 1, 'production_meta'), (352121, 1, 'production_meta'), (282861, 1, 'production_meta'),
    (250905, 1, 'production_meta'), (366509, 1, 'production_meta'), (187056, 1, 'production_meta'), (355875, 1, 'production_meta'), (309909, 1, 'production_meta'),
    (350252, 1, 'production_meta'), (269770, 1, 'location'), (245955, 1, 'location'), (321256, 1, 'location'), (256247, 1, 'location'),
    (225285, 1, 'location'), (331079, 1, 'location'), (281623, 1, 'location'), (296484, 1, 'location'), (246366, 1, 'location'),
    (246731, 1, 'location'), (179572, 1, 'location'), (244783, 1, 'location'), (366227, 1, 'location'), (255506, 1, 'location'),
    (316438, 1, 'location'), (213829, 1, 'location'), (343547, 1, 'location'), (346437, 1, 'location'), (346076, 1, 'location'),
    (266284, 1, 'location'), (262466, 1, 'location'), (325369, 1, 'location'), (339110, 1, 'location'), (345160, 1, 'location'),
    (344485, 1, 'location'), (242389, 1, 'other'), (213906, 1, 'other'), (222941, 1, 'other'), (256451, 1, 'other'),
    (323660, 1, 'other'), (244645, 1, 'other'), (213489, 1, 'other'), (180547, 1, 'other'), (229266, 1, 'other'),
    (359527, 1, 'other'), (359238, 1, 'other'), (352123, 1, 'other'), (358242, 1, 'other'), (337354, 1, 'other'),
    (376301, 1, 'other'), (203502, 1, 'other'), (283547, 1, 'other'), (192611, 1, 'other'), (192743, 1, 'other'),
    (11401, 1, 'other'), (190483, 1, 'other'), (176345, 1, 'other'), (190391, 1, 'other'), (166465, 1, 'other'),
    (186946, 1, 'other'), (270799, 1, 'other'), (257883, 1, 'other'), (292730, 1, 'other'), (185409, 1, 'other'),
    (10157, 1, 'other'), (272868, 1, 'other'), (233512, 1, 'other'), (313743, 1, 'other'), (353017, 1, 'other'),
    (349927, 1, 'other'), (157293, 1, 'other'), (223381, 1, 'other'), (273879, 1, 'other'), (306278, 1, 'other'),
    (389820, 1, 'other'), (172140, 1, 'other'), (351106, 1, 'other'), (330280, 1, 'other'), (291545, 1, 'other'),
    (333308, 1, 'other'), (261274, 1, 'other'), (190901, 1, 'other'), (155495, 1, 'other'), (190034, 1, 'other'),
    (166485, 1, 'other'), (190983, 1, 'other'), (223742, 1, 'other'), (271090, 1, 'other'), (178867, 1, 'other'),
    (242714, 1, 'other'), (191409, 1, 'other'), (4147, 1, 'other'), (10982, 1, 'other'), (162729, 1, 'other'),
    (289360, 1, 'other'), (248660, 1, 'other'), (301526, 1, 'other'), (240180, 1, 'other'), (190801, 1, 'other'),
    (280899, 1, 'other'), (186754, 1, 'other'), (206398, 1, 'other'), (181345, 1, 'other'), (348453, 1, 'other'),
    (273817, 1, 'other'), (317660, 1, 'other'), (389622, 1, 'other'), (342330, 1, 'other'), (342329, 1, 'other'),
    (274453, 1, 'other'), (276735, 1, 'other'), (361698, 1, 'other'), (353864, 1, 'other'), (358268, 1, 'other'),
    (284177, 1, 'other'), (331618, 1, 'other'), (208294, 1, 'other'), (157135, 1, 'other'), (355376, 1, 'other'),
    (352440, 1, 'other'), (319259, 1, 'other'), (300308, 1, 'other'), (379494, 1, 'other'), (317161, 1, 'other'),
    (338047, 1, 'other'), (207155, 1, 'other'), (358785, 1, 'other'), (211528, 1, 'other'), (318836, 1, 'other'),
    (245943, 1, 'other'), (365777, 1, 'other'), (239591, 1, 'other'), (208830, 1, 'other'), (354710, 1, 'other'),
    (258829, 1, 'other'), (12279, 2, 'genre'), (319434, 2, 'genre'), (304976, 2, 'genre'), (339809, 2, 'genre'),
    (240462, 2, 'genre'), (296093, 2, 'genre'), (323305, 2, 'genre'), (352581, 2, 'genre'), (309270, 2, 'genre'),
    (298618, 2, 'genre'), (323910, 2, 'genre'), (319190, 2, 'genre'), (183427, 2, 'genre'), (268104, 2, 'genre'),
    (298506, 2, 'genre'), (269709, 2, 'genre'), (276014, 2, 'genre'), (338628, 2, 'genre'), (232208, 2, 'genre'),
    (298517, 2, 'genre'), (227581, 2, 'genre'), (352727, 2, 'genre'), (335806, 2, 'genre'), (231172, 2, 'genre'),
    (256356, 2, 'genre'), (337011, 2, 'genre'), (279115, 2, 'genre'), (367183, 2, 'genre'), (221375, 2, 'genre'),
    (295575, 2, 'genre'), (1975, 2, 'adjective'), (10172, 2, 'adjective'), (299594, 2, 'adjective'), (183570, 2, 'adjective'),
    (163127, 2, 'adjective'), (2807, 2, 'adjective'), (12428, 2, 'adjective'), (185663, 2, 'adjective'), (302755, 2, 'adjective'),
    (241403, 2, 'adjective'), (256473, 2, 'adjective'), (235395, 2, 'adjective'), (245526, 2, 'adjective'), (277122, 2, 'adjective'),
    (207942, 2, 'adjective'), (285374, 2, 'adjective'), (290730, 2, 'adjective'), (272691, 2, 'adjective'), (356877, 2, 'production_meta'),
    (327811, 2, 'production_meta'), (315535, 2, 'production_meta'), (204211, 2, 'production_meta'), (239601, 2, 'production_meta'), (290589, 2, 'production_meta'),
    (314678, 2, 'production_meta'), (284361, 2, 'production_meta'), (355622, 2, 'production_meta'), (328255, 2, 'production_meta'), (290640, 2, 'production_meta'),
    (341557, 2, 'production_meta'), (287501, 2, 'production_meta'), (267518, 2, 'production_meta'), (290435, 2, 'production_meta'), (362682, 2, 'production_meta'),
    (2803, 2, 'production_meta'), (217043, 2, 'production_meta'), (304435, 2, 'production_meta'), (336157, 2, 'production_meta'), (357981, 2, 'production_meta'),
    (353480, 2, 'production_meta'), (337103, 2, 'production_meta'), (337743, 2, 'production_meta'), (193497, 2, 'production_meta'), (340460, 2, 'production_meta'),
    (337661, 2, 'production_meta'), (336372, 2, 'production_meta'), (339651, 2, 'production_meta'), (339027, 2, 'production_meta'), (339507, 2, 'production_meta'),
    (339872, 2, 'production_meta'), (340376, 2, 'production_meta'), (326755, 2, 'production_meta'), (191415, 2, 'production_meta'), (204166, 2, 'production_meta');

SELECT '1. Keywords by state: OK_KEYWORDS must equal LISTED' AS SECTION;
SELECT m.PART, COUNT(*) AS LISTED, COUNT(k.ID_KEYWORD) AS FOUND,
       SUM(COALESCE(k.USED_FOR_T2S_TOPIC, 0) = 0 AND COALESCE(k.USE_FOR_TAGGING, 0) = 0
           AND k.TOPIC_DECISION_SOURCE = 'human' AND k.CLASSIFIER_CATEGORY = m.NEW_CATEGORY) AS OK_KEYWORDS
FROM tmp_removed_087 m LEFT JOIN T_WC_TMDB_KEYWORD k ON k.ID_KEYWORD = m.ID_KEYWORD GROUP BY m.PART;

SELECT '2. Keywords not in the expected state' AS SECTION;
SELECT m.PART, m.ID_KEYWORD, k.NAME, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC, k.USE_FOR_TAGGING, k.TOPIC_DECISION_SOURCE
FROM tmp_removed_087 m LEFT JOIN T_WC_TMDB_KEYWORD k ON k.ID_KEYWORD = m.ID_KEYWORD
WHERE NOT (COALESCE(k.USED_FOR_T2S_TOPIC, 0) = 0 AND COALESCE(k.USE_FOR_TAGGING, 0) = 0
           AND COALESCE(k.TOPIC_DECISION_SOURCE, '') = 'human' AND COALESCE(k.CLASSIFIER_CATEGORY, '') = m.NEW_CATEGORY);

SELECT '3. Topics of these keywords still in T_WC_T2S_TOPIC (0 after process 3)' AS SECTION;
SELECT m.PART, COUNT(*) AS TOPICS FROM tmp_removed_087 m
JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = m.ID_KEYWORD AND COALESCE(t.DELETED, 0) = 0
GROUP BY m.PART;

SELECT '4. Twins still flagged behind a removed keyword, and the topic of musical theater (220201)' AS SECTION;
SELECT k.ID_KEYWORD, k.NAME, k.USED_FOR_T2S_TOPIC, k.USE_FOR_TAGGING, k.TOPIC_MAIN_ID_KEYWORD, t.ID_TOPIC, t.MOVIE_COUNT, t.SERIE_COUNT
FROM T_WC_TMDB_KEYWORD k
LEFT JOIN T_WC_T2S_TOPIC t ON t.TOPIC_SOURCE = 'keyword' AND t.ID_RECORD = k.ID_KEYWORD AND COALESCE(t.DELETED, 0) = 0
WHERE k.ID_KEYWORD = 220201 OR (k.TOPIC_MAIN_ID_KEYWORD IN (SELECT ID_KEYWORD FROM tmp_removed_087)
  AND COALESCE(k.DELETED, 0) = 0 AND (k.USED_FOR_T2S_TOPIC > 0 OR k.USE_FOR_TAGGING > 0));

SELECT '5. Live keyword topics in total' AS SECTION;
SELECT COUNT(*) AS TOPICS FROM T_WC_T2S_TOPIC WHERE TOPIC_SOURCE = 'keyword' AND COALESCE(DELETED, 0) = 0;

DROP TEMPORARY TABLE tmp_removed_087;
