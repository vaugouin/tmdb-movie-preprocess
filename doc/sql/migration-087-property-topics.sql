-- TMDB-MOVIE-PREPROCESS-087: keywords that repeat a property the database already answers are not
-- T2S topics. Voie 2 (Philippe runs it: T_WC_TMDB_KEYWORD is outside the agent's writable tables).
--
-- The text-to-SQL prompt sends these questions to a field or an association table, never to a
-- topic: "short films" filters IS_SHORT_FILM, "silent films" IS_SILENT, "films based on a manga"
-- SOURCE_WORK_FORM, "Marvel films" a collection. The topic only repeats them on the film pages.
-- 271 keywords: 251 live topics and the 20 twins merged into them. To keep one, delete its line and its twins'.
-- Kept on purpose: "based on true story" (the prompt reads it as a topic) and "spaghetti western"
-- (an evaluation expects it). The doubtful cases are in doc/topic-property-review-20261224.html.
--
-- Both flags go to 0: process 3 builds a topic when USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0.
-- TOPIC_DECISION_SOURCE = 'human' keeps process 81 from classifying them again. The next process 3
-- deletes the topics, the next embedding-update their vectors. TMDb's own links between films and
-- keywords (T_WC_TMDB_MOVIE_KEYWORD) are not touched. TIM_UPDATED is left alone.
--
-- The "Before" rows keep the old values of every keyword: they are what undoes this file.

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TEMPORARY TABLE tmp_property_087 (ID_KEYWORD int NOT NULL PRIMARY KEY, NEW_CATEGORY varchar(50) NOT NULL);

-- Length: IS_SHORT_FILM, RUNTIME. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (263548, 'production_meta'),  -- short film (5854 + 135)
    (345914, 'production_meta'),  -- cortometraje (twin of short film)
    (331051, 'production_meta'),  -- court métrage (twin of short film)
    (357154, 'production_meta'),  -- short (twin of short film)
    (309328, 'production_meta'),  -- documentary short (109 + 1)
    (345864, 'production_meta'),  -- animated short (17 + 2)
    (355624, 'production_meta'),  -- comedy short (10 + 0)
    (358806, 'production_meta'),  -- silent short (16 + 0)
    (207136, 'production_meta'),  -- two reeler (4 + 0)
    (186780, 'production_meta'),  -- one-reeler (11 + 0)
    (335648, 'production_meta'),  -- feature film (9 + 0)
    (294074, 'production_meta');  -- featurette (6 + 0)

-- Image, sound, colour and film format: IS_SILENT, IS_COLOR, IS_BLACK_AND_WHITE, T_WC_T2S_TECHNICAL, version type. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (154802, 'film_technical'),  -- silent film (2734 + 4)
    (255150, 'film_technical'),  -- silent cinema (26 + 0)
    (266186, 'film_technical'),  -- silent (47 + 1)
    (299242, 'film_technical'),  -- silent serial (58 + 0)
    (340681, 'film_technical'),  -- silent series (17 + 0)
    (236870, 'film_technical'),  -- silent comedy (20 + 0)
    (356718, 'film_technical'),  -- black & white (35 + 0)
    (181235, 'film_technical'),  -- color (41 + 3)
    (299545, 'film_technical'),  -- color film noir (4 + 0)
    (314698, 'film_technical'),  -- 3d (24 + 1)
    (357531, 'film_technical'),  -- 3d movie (7 + 0)
    (361867, 'film_technical'),  -- metrocolor (31 + 0)
    (337193, 'film_technical'),  -- eastmancolor (28 + 0)
    (361849, 'film_technical'),  -- deluxe color (38 + 0)
    (185013, 'film_technical'),  -- two strip technicolor (7 + 0)
    (361927, 'film_technical'),  -- panavision (27 + 0)
    (361716, 'film_technical'),  -- vistavision (20 + 0)
    (362404, 'film_technical'),  -- techniscope (16 + 0)
    (362499, 'film_technical'),  -- super panavision 70 (10 + 0)
    (361686, 'film_technical'),  -- super technirama-70 (5 + 0)
    (329266, 'film_technical'),  -- 16mm (3 + 0)
    (315517, 'film_technical'),  -- 16mm film (21 + 0)
    (325191, 'film_technical'),  -- 35mm (2 + 1)
    (331697, 'film_technical'),  -- 35mm film (6 + 0)
    (208776, 'film_technical'),  -- digital (3 + 2)
    (166766, 'film_technical'),  -- digital video (3 + 0)
    (210486, 'film_technical');  -- colorized (7 + 1)

-- Kind of programme: SERIE_TYPE, IS_DOCUMENTARY. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (11162, 'production_meta'),  -- miniseries (85 + 2172)
    (345228, 'production_meta'),  -- tv mini series (0 + 9)
    (356974, 'production_meta'),  -- web mini series (0 + 4)
    (294531, 'production_meta');  -- documentary film (148 + 2)

-- Genre under its own name or an alias of the prompt. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (9840, 'genre'),  -- romance (1339 + 3732)
    (293198, 'genre'),  -- fantasy (88 + 280)
    (281358, 'genre'),  -- science fiction (116 + 109)
    (345423, 'genre'),  -- sci-fi & fantasy (1 + 4)
    (191509, 'genre'),  -- news (36 + 71)
    (193164, 'genre'),  -- current affairs (twin of news)
    (287029, 'genre'),  -- reality (4 + 51)
    (287219, 'genre'),  -- soap (1 + 29)
    (197715, 'genre'),  -- talk (1 + 12)
    (333133, 'genre'),  -- animated (5 + 7)
    (6513, 'genre'),  -- cartoon (656 + 194)
    (249004, 'genre'),  -- children cartoon (6 + 24)
    (259345, 'genre'),  -- kids cartoon (twin of children cartoon)
    (288394, 'genre'),  -- suspense (165 + 354)
    (320042, 'genre'),  -- mistery (8 + 11)
    (272789, 'genre'),  -- mysteries (twin of mistery)
    (280566, 'genre'),  -- action adventure (14 + 13)
    (324284, 'genre'),  -- war drama (13 + 3)
    (328163, 'genre'),  -- film for kids (14 + 2)
    (248714, 'genre'),  -- music film (8 + 0)
    (274978, 'genre'),  -- action packed (6 + 1)
    (320073, 'genre');  -- adventures (5 + 15)

-- Film movement present in T_WC_T2S_MOVEMENT. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (9807, 'film_movement'),  -- film noir (753 + 9)
    (9887, 'film_movement'),  -- surrealism (501 + 56)
    (342858, 'film_movement'),  -- surrealist (15 + 2)
    (264722, 'film_movement'),  -- sureal (twin of surrealist)
    (302211, 'film_movement'),  -- surrealistic (twin of surrealist)
    (190756, 'film_movement'),  -- cinéma vérité (34 + 3)
    (252193, 'film_movement'),  -- italian neo realism (11 + 0)
    (244516, 'film_movement'),  -- german expressionism (33 + 0)
    (228988, 'film_movement'),  -- slow cinema (26 + 0)
    (215010, 'film_movement'),  -- contemplative cinema (twin of slow cinema)
    (299086, 'film_movement'),  -- nouvelle vague (25 + 0)
    (279111, 'film_movement'),  -- french new wave (9 + 0)
    (315002, 'film_movement'),  -- dogme 95 (18 + 0)
    (224322, 'film_movement'),  -- czech new wave (14 + 0)
    (222805, 'film_movement'),  -- british new wave (5 + 0)
    (209998, 'film_movement'),  -- japanese new wave (32 + 0)
    (349033, 'film_movement'),  -- giallo (24 + 0)
    (252192, 'film_movement'),  -- new hollywood (5 + 1)
    (156764, 'film_movement'),  -- pre-code (937 + 0)
    (10601, 'film_movement'),  -- blaxploitation cinema (120 + 3)
    (257873, 'film_movement');  -- poliziottesco (39 + 3)

-- Adaptation or remake: SOURCE_WORK_TYPE, SOURCE_WORK_FORM. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (818, 'production_meta'),  -- based on novel or book (6612 + 2435)
    (359519, 'production_meta'),  -- adapted from a novel (twin of based on novel or book)
    (13141, 'production_meta'),  -- based on manga (730 + 1831)
    (10181, 'production_meta'),  -- based on play or musical (1397 + 50)
    (9717, 'production_meta'),  -- based on comic (748 + 425)
    (333822, 'production_meta'),  -- based on comic strip (twin of based on comic)
    (269769, 'production_meta'),  -- based on tv series (475 + 123)
    (156866, 'production_meta'),  -- based on short story (466 + 49)
    (319900, 'production_meta'),  -- based on light novel (51 + 440)
    (41645, 'production_meta'),  -- based on video game (229 + 257)
    (165317, 'production_meta'),  -- based on movie (142 + 222)
    (288474, 'production_meta'),  -- based on webcomic or webtoon (56 + 213)
    (18712, 'production_meta'),  -- based on graphic novel (90 + 41)
    (222243, 'production_meta'),  -- based on anime (75 + 40)
    (222216, 'production_meta'),  -- based on visual novel (15 + 82)
    (10244, 'production_meta'),  -- based on cartoon (69 + 25)
    (323477, 'production_meta'),  -- based on manhwa (16 + 56)
    (290667, 'production_meta'),  -- based on manhua (10 + 44)
    (252342, 'production_meta'),  -- based on card game (5 + 25)
    (239125, 'production_meta'),  -- based on web series (31 + 20)
    (189140, 'production_meta'),  -- based on opera (25 + 2)
    (363862, 'production_meta'),  -- based on a stage play (18 + 0)
    (330193, 'production_meta'),  -- adapted from a play (twin of based on a stage play)
    (360324, 'production_meta'),  -- based on a play (twin of based on a stage play)
    (344373, 'production_meta'),  -- based on story (7 + 1)
    (341832, 'production_meta'),  -- based on stories (6 + 0)
    (337985, 'production_meta'),  -- based on mobile game (1 + 5)
    (344283, 'production_meta'),  -- based on board game (3 + 2)
    (379300, 'production_meta'),  -- based on role playing game (4 + 1)
    (334467, 'production_meta'),  -- based on donghua (0 + 3)
    (348023, 'production_meta'),  -- based on documentary (6 + 1)
    (185343, 'production_meta'),  -- based on myths, legends or folklore (169 + 26)
    (339007, 'production_meta'),  -- based on legends (4 + 2)
    (179411, 'production_meta'),  -- based on fairy tale (165 + 12)
    (9714, 'production_meta'),  -- remake (1191 + 307)
    (244917, 'production_meta'),  -- remade (twin of remake)
    (325286, 'production_meta'),  -- film remake (11 + 0)
    (186849, 'production_meta'),  -- literary adaptation (73 + 37)
    (286957, 'production_meta'),  -- adaptation (81 + 42)
    (214595, 'production_meta'),  -- stage adaptation (11 + 0)
    (359929, 'production_meta'),  -- book to movie adaptation (3 + 0)
    (340910, 'production_meta'),  -- adapted from a manga (6 + 3)
    (317607, 'production_meta'),  -- adapted from a webtoon (0 + 3)
    (241353, 'production_meta');  -- tv adaptation (3 + 6)

-- Sequel: T_WC_T2S_COLLECTION. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (9663, 'production_meta'),  -- sequel (2351 + 178)
    (321763, 'production_meta'),  -- second part (23 + 0)
    (358332, 'production_meta');  -- sequel to tv series (4 + 1)

-- Reception label. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (203063, 'production_meta'),  -- banned (16 + 0)
    (310003, 'production_meta'),  -- banned film (25 + 0)
    (230887, 'production_meta'),  -- cult cinema (5 + 0)
    (342616, 'production_meta'),  -- worst  film ever made (4 + 0)
    (323812, 'production_meta'),  -- so bad it’s good (30 + 0)
    (352121, 'production_meta');  -- blockbuster (8 + 1)

-- Production label practical_effects. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (282861, 'production_meta'),  -- practical special effects (17 + 1)
    (250905, 'production_meta');  -- pratical effects (twin of practical special effects)

-- Award nomination. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (366509, 'production_meta');  -- best picture nominee (14 + 0)

-- Women directors: GENDER = 1 and the Director credit. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (187056, 'production_meta'),  -- woman director (9620 + 57)
    (355875, 'production_meta'),  -- female director (twin of woman director)
    (309909, 'production_meta'),  -- female filmmaker (twin of woman director)
    (350252, 'production_meta');  -- directed by female (4 + 0)

-- National cinema: production country, original language. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (269770, 'location'),  -- spanish cinema (16 + 0)
    (245955, 'location'),  -- german cinema (17 + 0)
    (321256, 'location'),  -- italian cinema (9 + 0)
    (256247, 'location'),  -- mexican cinema (7 + 1)
    (225285, 'location'),  -- british cinema (4 + 0)
    (331079, 'location'),  -- japanese cinema (8 + 0)
    (281623, 'location'),  -- iranian cinema (5 + 0)
    (296484, 'location'),  -- algerian cinema (6 + 0)
    (246366, 'location'),  -- portuguese cinema (6 + 0)
    (246731, 'location'),  -- sri lankan cinema (4 + 0)
    (179572, 'location'),  -- nigerian cinema (18 + 0)
    (244783, 'location'),  -- sinhala cinema (39 + 0)
    (366227, 'location'),  -- ​early kannada cinema (5 + 0)
    (255506, 'location'),  -- usa cinema (17 + 2)
    (316438, 'location'),  -- cine argentino (59 + 0)
    (213829, 'location'),  -- argentinean cinema (twin of cine argentino)
    (343547, 'location'),  -- cine chileno (18 + 0)
    (346437, 'location'),  -- cine colombiano (17 + 0)
    (346076, 'location'),  -- cine dominicano (3 + 0)
    (266284, 'location'),  -- cinemagalego (2 + 0)
    (262466, 'location'),  -- irish film (7 + 0)
    (325369, 'location'),  -- french comedy (16 + 19)
    (339110, 'location'),  -- chinese drama (2 + 40)
    (345160, 'location'),  -- taiwanese drama (0 + 12)
    (344485, 'location');  -- filipino drama (0 + 15)

-- Language: ORIGINAL_LANGUAGE (80 % or more of the films). Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (242389, 'other'),  -- sinhala (34 + 0)
    (213906, 'other'),  -- kannada (15 + 0)
    (222941, 'other'),  -- marathi (17 + 1)
    (256451, 'other'),  -- malayalam (14 + 0)
    (323660, 'other'),  -- hindi (10 + 3)
    (244645, 'other'),  -- telugu (9 + 1)
    (213489, 'other');  -- bengali (45 + 1)

-- Universe, franchise or series of films that is a collection. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (180547, 'other'),  -- marvel cinematic universe (mcu) (60 + 37)
    (229266, 'other'),  -- dc extended universe (dceu) (16 + 2)
    (359527, 'other'),  -- dcamu (16 + 1)
    (359238, 'other'),  -- dc elseworlds (1 + 1)
    (352123, 'other'),  -- lokesh cinematic universe (lcu) (5 + 0)
    (358242, 'other'),  -- star wars (3 + 5)
    (337354, 'other'),  -- doctor who (2 + 1)
    (376301, 'other'),  -- 007 (27 + 0)
    (203502, 'other'),  -- gamera (giant turtle) (13 + 1)
    (283547, 'other'),  -- super sentai (44 + 52)
    (192611, 'other'),  -- precure (35 + 22)
    (192743, 'other'),  -- the olsen gang (5 + 0)
    (11401, 'other'),  -- carry on (28 + 1)
    (190483, 'other'),  -- bowery boys (49 + 0)
    (176345, 'other'),  -- east side kids (21 + 0)
    (190391, 'other'),  -- three mesquiteers (52 + 0)
    (166465, 'other'),  -- boston blackie (19 + 0)
    (186946, 'other'),  -- the saint (12 + 0)
    (270799, 'other'),  -- garo (6 + 8)
    (257883, 'other'),  -- mazinger (7 + 1)
    (292730, 'other'),  -- getter robo (3 + 6)
    (185409, 'other'),  -- mazzaropi (32 + 0)
    (10157, 'other'),  -- zatoichi (28 + 1)
    (272868, 'other'),  -- pat & mat (3 + 1)
    (233512, 'other'),  -- blade runner (5 + 2)
    (313743, 'other'),  -- super hero wars (4 + 0)
    (353017, 'other'),  -- john ford's cavalry trilogy (3 + 0)
    (349927, 'other'),  -- trilogia los crimenes del sur (3 + 0)
    (157293, 'other'),  -- Åsa-nisse (13 + 0)
    (223381, 'other');  -- cisco kid (22 + 0)

-- Fictional character that is a character or a collection. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (273879, 'other'),  -- sherlock holmes (93 + 10)
    (306278, 'other'),  -- james bond (37 + 2)
    (389820, 'other'),  -- james bond (twin of james bond)
    (172140, 'other'),  -- philo vance (15 + 0)
    (351106, 'other'),  -- elmer fudd (25 + 0)
    (330280, 'other'),  -- road runner (44 + 0)
    (291545, 'other'),  -- cartoon roadrunner (twin of road runner)
    (333308, 'other'),  -- mickey mouse (20 + 0)
    (261274, 'other'),  -- dracula (78 + 6)
    (190901, 'other'),  -- perry mason (25 + 1)
    (155495, 'other'),  -- mr. moto (9 + 0)
    (190034, 'other'),  -- the shadow (9 + 0)
    (166485, 'other'),  -- ellery queen (9 + 0)
    (190983, 'other'),  -- maisie ravier (10 + 0)
    (223742, 'other'),  -- henry aldrich (11 + 0)
    (271090, 'other'),  -- red ryder (13 + 0)
    (178867, 'other'),  -- lone ranger (10 + 0)
    (242714, 'other'),  -- fu manchu (11 + 0)
    (191409, 'other'),  -- captain nemo (17 + 3)
    (4147, 'other'),  -- robin hood (58 + 14)
    (10982, 'other'),  -- king arthur (44 + 13)
    (162729, 'other'),  -- van helsing (10 + 0)
    (289360, 'other'),  -- arsene lupin (8 + 1)
    (248660, 'other'),  -- maigret (12 + 1)
    (301526, 'other'),  -- sexton blake (7 + 1)
    (240180, 'other'),  -- bosko (29 + 0)
    (190801, 'other'),  -- blondie (8 + 1)
    (280899, 'other'),  -- beowulf (7 + 1)
    (186754, 'other'),  -- crime doctor (11 + 1)
    (206398, 'other'),  -- el santo (18 + 0)
    (181345, 'other'),  -- nick carter (6 + 0)
    (348453, 'other'),  -- barbie (45 + 5)
    (273817, 'other'),  -- elmo (3 + 1)
    (317660, 'other');  -- three musketeers (14 + 5)

-- Company, studio or network. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (389622, 'other'),  -- pixar (37 + 7)
    (342330, 'other'),  -- тачки pixar (17 + 0)
    (342329, 'other'),  -- история игрушек pixar (12 + 0)
    (274453, 'other'),  -- illumination (18 + 0)
    (276735, 'other'),  -- lifetime (57 + 2)
    (361698, 'other'),  -- lmn, lifetime, lifetimemovie (36 + 0)
    (353864, 'other'),  -- hallmark (121 + 1)
    (358268, 'other'),  -- hallmark movie (75 + 0)
    (284177, 'other'),  -- national geographic (5 + 3)
    (331618, 'other'),  -- disneynature (14 + 0)
    (208294, 'other'),  -- nikkatsu (4 + 0)
    (157135, 'other'),  -- ealing (13 + 0)
    (355376, 'other'),  -- keystone (10 + 0)
    (352440, 'other'),  -- nt live (15 + 0)
    (319259, 'other'),  -- national theatre (3 + 0)
    (300308, 'other'),  -- video brinquedo (6 + 0)
    (379494, 'other'),  -- wwe (14 + 0)
    (317161, 'other');  -- world wrestling entertainment (wwe) (16 + 6)

-- Person of the film and TV industry: T_WC_T2S_PERSON and its credits. Comment: name, films + series.
INSERT INTO tmp_property_087 (ID_KEYWORD, NEW_CATEGORY) VALUES
    (338047, 'other'),  -- harold lloyd (11 + 0)
    (207155, 'other'),  -- buster keaton (3 + 0)
    (358785, 'other'),  -- mabel normand (10 + 0)
    (211528, 'other'),  -- pedro infante (11 + 0)
    (318836, 'other'),  -- jean-luc godard (4 + 0)
    (245943, 'other'),  -- ingmar bergman (6 + 0)
    (365777, 'other'),  -- david attenborough (2 + 1)
    (239591, 'other'),  -- osamu tezuka (5 + 6)
    (208830, 'other'),  -- jim henson (3 + 1)
    (354710, 'other'),  -- the work of director spike jonze (3 + 0)
    (258829, 'other');  -- benny hill (3 + 0)

SELECT 'Before' AS STEP, k.ID_KEYWORD, k.NAME, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC,
       k.USE_FOR_TAGGING AS TAGGING, k.TOPIC_DECISION_SOURCE AS SOURCE
FROM T_WC_TMDB_KEYWORD k JOIN tmp_property_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
ORDER BY k.ID_KEYWORD;

UPDATE T_WC_TMDB_KEYWORD k JOIN tmp_property_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
SET k.CLASSIFIER_CATEGORY = m.NEW_CATEGORY, k.USED_FOR_T2S_TOPIC = 0, k.USE_FOR_TAGGING = 0,
    k.TOPIC_DECISION_SOURCE = 'human';

SELECT 'After' AS STEP, k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC AS TOPIC, k.USE_FOR_TAGGING AS TAGGING,
       k.TOPIC_DECISION_SOURCE AS SOURCE, COUNT(*) AS KEYWORDS
FROM T_WC_TMDB_KEYWORD k JOIN tmp_property_087 m ON m.ID_KEYWORD = k.ID_KEYWORD
GROUP BY k.CLASSIFIER_CATEGORY, k.USED_FOR_T2S_TOPIC, k.USE_FOR_TAGGING, k.TOPIC_DECISION_SOURCE;
SELECT 'Expected' AS STEP, COUNT(*) AS KEYWORDS_LISTED FROM tmp_property_087;
