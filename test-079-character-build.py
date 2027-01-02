#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Writes the dry run of the character rebuild (TMDB-MOVIE-PREPROCESS-079), a read-only .sql.

    uv run --no-project python test-079-character-build.py

No database, no network: it only writes doc/sql/test-079-character-build.sql, which is then
run against the live database (temporary tables and SELECTs, nothing else).

The file plays the very statements of process 82 (f_charactersteps of
tmdb_preprocess_characters.py) against temporary tables that stand for the six tables under
construction and for the served T_WC_T2S_CHARACTER, with only the table names replaced. It
is valid before the migration: the temporary tables are created here with the columns the
statements write, and the "served" table starts empty, as on a first run.

It then checks what the entity must answer: the ids asserted by the evaluations of the
bank (the eleven written for this entity, 3052 to 3062, and the older character questions),
the names that must NOT resolve to a character ("Philippe", "Anna", "Death"), the spellings
that spread a character to works Wikidata does not name, and the biggest folds.

Run this again, and the .sql through the database, after any change to f_charactersteps.
The modules this machine may not have are replaced by empty ones.
"""
import os
import sys
import types

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
for name in ("pymysql", "pymysql.cursors", "pytz", "citizenphil"):
    try:
        __import__(name)
    except Exception:
        sys.modules[name] = types.ModuleType(name)
import tmdb_preprocess_characters as h  # noqa: E402

OUT = os.path.join(ROOT, "doc", "sql", "test-079-character-build.sql")
TABLES = {
    "character": "TMP_DRY_CHARACTER",
    "item": "TMP_DRY_CHARACTER_ITEM",
    "alias": "TMP_DRY_CHARACTER_ALIAS",
    "movie": "TMP_DRY_MOVIE_CHARACTER",
    "serie": "TMP_DRY_SERIE_CHARACTER",
    "person": "TMP_DRY_PERSON_CHARACTER",
}
OLD = "TMP_DRY_CHARACTER_OLD"
TMP = ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"

# The columns process 82 writes, as the migration shapes them (generated columns apart,
# except the alias key, which the checks below read).
DDL = f"""CREATE TEMPORARY TABLE TMP_DRY_CHARACTER (
  ID_CHARACTER int NOT NULL AUTO_INCREMENT, CHARACTER_UID varchar(120) DEFAULT NULL,
  CHARACTER_NAME varchar(250) DEFAULT NULL, CHARACTER_NAME_FR varchar(250) DEFAULT NULL,
  ID_WIKIDATA varchar(50) DEFAULT NULL, WIKIDATA_NAME varchar(250) DEFAULT NULL,
  OVERVIEW mediumtext DEFAULT NULL, OVERVIEW_FR mediumtext DEFAULT NULL, CHARACTER_SOURCE varchar(20) DEFAULT NULL,
  IS_REAL_PERSON tinyint NOT NULL DEFAULT 0, ID_PERSON int DEFAULT NULL, ID_T2S_COLLECTION int DEFAULT NULL,
  DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  PROFILE_PATH varchar(200) DEFAULT NULL, WIKIPEDIA_IMAGE_PATH varchar(500) DEFAULT NULL,
  MOVIE_COUNT int DEFAULT NULL, SERIE_COUNT int DEFAULT NULL, PERSON_COUNT int DEFAULT NULL, ITEM_COUNT int DEFAULT NULL,
  IS_RESOLVABLE tinyint NOT NULL DEFAULT 0,
  IMDB_RATING double DEFAULT NULL, IMDB_RATING_WEIGHTED double DEFAULT NULL, POPULARITY double DEFAULT NULL,
  TIM_WIKIDATA_COMPLETED datetime DEFAULT NULL,
  WIKIPEDIA_MAIN_IMAGE_URL varchar(1000) DEFAULT NULL, WIKIPEDIA_MAIN_IMAGE_URL_FR varchar(1000) DEFAULT NULL,
  PRIMARY KEY (ID_CHARACTER), UNIQUE KEY UK_UID (CHARACTER_UID), UNIQUE KEY UK_WIKIDATA (ID_WIKIDATA)
{TMP};
CREATE TEMPORARY TABLE TMP_DRY_CHARACTER_OLD LIKE TMP_DRY_CHARACTER;
CREATE TEMPORARY TABLE TMP_DRY_CHARACTER_ITEM (
  ID_ROW int NOT NULL AUTO_INCREMENT, ID_CHARACTER int NOT NULL, ID_WIKIDATA varchar(50) NOT NULL,
  IS_MAIN tinyint NOT NULL DEFAULT 0, ITEM_NAME varchar(250) DEFAULT NULL, WORK_COUNT int DEFAULT NULL,
  TOP_MOVIES varchar(100) DEFAULT NULL, TOP_SERIES varchar(100) DEFAULT NULL,
  DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW), UNIQUE KEY UK_ITEM (ID_WIKIDATA), KEY ID_CHARACTER (ID_CHARACTER)
{TMP};
CREATE TEMPORARY TABLE TMP_DRY_CHARACTER_ALIAS (
  ID_ROW int NOT NULL AUTO_INCREMENT, ID_CHARACTER int NOT NULL, ALIAS_NAME varchar(250) NOT NULL,
  ALIAS_LANGUAGE varchar(5) NOT NULL DEFAULT 'en', ALIAS_SOURCE varchar(20) NOT NULL DEFAULT 'label',
  CREDIT_WORK_COUNT int NOT NULL DEFAULT 0, LINKED_WORK_COUNT int NOT NULL DEFAULT 0, CHARACTER_WORK_COUNT int NOT NULL DEFAULT 0,
  IS_RESOLVABLE tinyint NOT NULL DEFAULT 0,
  DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  ALIAS_NAME_KEY varchar(255) GENERATED ALWAYS AS (replace(lcase(regexp_replace(regexp_replace(ALIAS_NAME,'[^[:alnum:] ]',' '),' +',' ')),' ','')) STORED,
  PRIMARY KEY (ID_ROW), UNIQUE KEY UK_ALIAS (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE), KEY IDX_KEY (ALIAS_NAME_KEY)
{TMP};
CREATE TEMPORARY TABLE TMP_DRY_MOVIE_CHARACTER (
  ID_ROW int NOT NULL AUTO_INCREMENT, ID_MOVIE int NOT NULL, ID_CHARACTER int NOT NULL, CHARACTER_NAME varchar(250) DEFAULT NULL,
  ID_PERSON int NOT NULL DEFAULT 0,
  LINK_SOURCE varchar(20) NOT NULL DEFAULT 'role', IS_VOICE tinyint NOT NULL DEFAULT 0, CAST_CHARACTER varchar(600) DEFAULT NULL,
  DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW), UNIQUE KEY UK_LINK (ID_MOVIE, ID_CHARACTER, ID_PERSON), KEY IDX_CHARACTER (ID_CHARACTER, ID_MOVIE)
{TMP};
CREATE TEMPORARY TABLE TMP_DRY_SERIE_CHARACTER (
  ID_ROW int NOT NULL AUTO_INCREMENT, ID_SERIE int NOT NULL, ID_CHARACTER int NOT NULL, CHARACTER_NAME varchar(250) DEFAULT NULL,
  ID_PERSON int NOT NULL DEFAULT 0,
  LINK_SOURCE varchar(20) NOT NULL DEFAULT 'role', IS_VOICE tinyint NOT NULL DEFAULT 0, CAST_CHARACTER varchar(600) DEFAULT NULL,
  DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW), UNIQUE KEY UK_LINK (ID_SERIE, ID_CHARACTER, ID_PERSON), KEY IDX_CHARACTER (ID_CHARACTER, ID_SERIE)
{TMP};
CREATE TEMPORARY TABLE TMP_DRY_PERSON_CHARACTER (
  ID_ROW int NOT NULL AUTO_INCREMENT, ID_PERSON int NOT NULL, ID_CHARACTER int NOT NULL, CHARACTER_NAME varchar(250) DEFAULT NULL,
  MOVIE_COUNT int NOT NULL DEFAULT 0, SERIE_COUNT int NOT NULL DEFAULT 0, FIRST_YEAR int DEFAULT NULL, LAST_YEAR int DEFAULT NULL,
  IS_VOICE_ONLY tinyint NOT NULL DEFAULT 0, DELETED int DEFAULT NULL, DAT_CREAT date DEFAULT NULL, TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW), UNIQUE KEY UK_LINK (ID_PERSON, ID_CHARACTER), KEY IDX_CHARACTER (ID_CHARACTER, ID_PERSON)
{TMP};
"""

# (evaluation, name asked, kind of the ids, ids that must be in, ids that must not).
EVALS = [
    (3052, "Joker", "MOVIE", [155, 268, 475557, 297761], [10753, 9702, 379149]),
    (3053, "Joker", "PERSON", [1810, 514, 73421, 7499, 4355], [83629, 84221]),
    (3054, "Q", "MOVIE", [646, 657, 658, 36669, 37724], [253, 36557, 10764]),
    (3055, "Q", "PERSON", [9906, 8930, 17064, 9879], []),
    (3056, "Sherlock Holmes", "PERSON", [3223, 71580, 140914, 8727, 10222], []),
    (3057, "Batman", "PERSON", [3894, 2232, 880, 11288, 1461, 5576], []),
    (3058, "Count Dracula", "PERSON", [1547, 113, 64, 114019, 12206], []),
    (30580, "comte Dracula", "PERSON", [1547, 113, 64, 114019, 12206], []),
    (3059, "Maigret", "PERSON", [11544, 32364, 10730, 16927, 10921], []),
    (3060, "Darth Vader", "PERSON", [24342, 15152, 17244], []),
    (30600, "Dark Vador", "PERSON", [24342, 15152, 17244], []),
    (3061, "Napoleon", "MOVIE", [753342, 18360, 11362, 1648, 36819], []),
    (30610, "Napoléon", "MOVIE", [753342, 18360, 11362, 1648, 36819], []),
    (3062, "Miss Moneypenny", "PERSON", [9878, 10675, 10699, 2038], []),
    # 2026-12-14: Irene Adler, whose name Professor Moriarty took through the folded Jamie
    # Moriarty of Elementary; Napoleon credited "Napoléon Ier", "Napoléon 1er", "Napoleon I.",
    # which only a verdict of the model step links (MISSING until then).
    (3069, "Irene Adler", "MOVIE", [28771, 59013, 10528], [34327, 17481]),
    (30690, "Irène Adler", "MOVIE", [28771, 59013, 10528], [34327, 17481]),
    (3070, "Napoleon Bonaparte", "MOVIE", [8418, 444373, 89594], []),
    # Older questions of the bank on a character: the entity must not answer them worse.
    (2215, "Sherlock Holmes", "PERSON", [22462, 3223, 73968, 119460, 290, 23659, 71580, 1327, 3895, 27906], []),
    (2218, "Sherlock Holmes", "PERSON", [71580, 11207, 140914, 9012, 5, 120234, 513677, 1082610, 97245, 44865, 11134, 93536, 122923, 137072, 1308027], []),
    (2293, "Charlotte Corday", "MOVIE", [42536, 530986, 4228, 44258, 537037, 506043, 165218], []),
    (2529, "Charlotte Corday", "PERSON", [20530, 1686493, 23671, 115573, 142224, 100029], []),
    (2348, "Marco Polo", "MOVIE", [506385, 435509, 779486, 763382, 262954, 332082, 594542, 281428, 56671, 131387, 131384, 59893, 59557, 119645], []),
    (2443, "Tom Ripley", "PERSON", [15135, 1892, 6949, 12834, 2778], []),
    (2528, "Philip Marlowe", "PERSON", [3896, 827, 3085, 2047, 16896, 10158, 183812, 4110, 296085, 19328, 222830, 19401], []),
    (17, "Philip Marlowe", "MOVIE", [1834, 910, 1841, 1840, 1846, 1847, 1835, 1815, 1848, 130715, 213655, 844417, 651175], []),
    (109, "Antoine Doinel", "MOVIE", [147, 255, 258, 256, 49974, 259], []),
    (2148, "R2-D2", "MOVIE", [1891, 11, 330459, 1895, 181808, 1894, 1893, 72803, 435365, 641815], []),
    (2719, "Spider-Man", "PERSON", [1136406, 2219, 37625], []),
    (2720, "Peter Parker", "PERSON", [1136406, 2219, 37625], []),
    (2221, "Rocky Balboa", "PERSON", [16483], []),
    (41, "Dracula", "MOVIE", [653, 6404, 138, 11868], []),
    # Nicknames: informative, they are Wikidata aliases only for some.
    (2818, "the Caped Crusader", "PERSON", [2232, 3894], []),
    (2819, "the Man of Steel", "PERSON", [20006, 73968], []),
    (2820, "the Merc with a Mouth", "PERSON", [10859], []),
    (2821, "the Web-Slinger", "PERSON", [2219, 37625, 1136406], []),
    (2822, "Hannibal the Cannibal", "PERSON", [4173], []),
    (2817, "the Little Tramp", "PERSON", [13848], []),
    # 2026-12-15 (FASTAPI-TEXT2SQL-403): "Qui a joué Charlot ?". The Tramp had 2 works, and
    # neither of his labels resolved; the actor links (step 12c) add Chaplin's own credits.
    (28170, "Charlot", "PERSON", [13848], []),
    (28171, "The Tramp", "MOVIE", [3082, 901], []),
]

# Names that must stay unresolved, or whose resolution is worth reading.
PROBES = ["Philippe", "Anna", "Frank", "Death", "God", "Santa Claus", "John Smith", "Nurse", "Drake", "Pete",
          "James Bond", "M", "Tarzan", "Zorro", "Robin Hood", "Hercule Poirot", "Superman", "Clark Kent", "Bruce Wayne",
          "Indiana Jones", "Han Solo", "Harry Potter", "Jack Sparrow", "Jeanne d'Arc", "Joan of Arc", "Blanche-Neige",
          "Snow White", "Robin des Bois", "Le Joker", "Arthur Fleck", "Major Boothroyd", "Commissaire Maigret",
          "Jules Maigret", "Anakin Skywalker", "Vito Corleone", "The Dude", "Dirty Harry", "Mad Max", "Rambo"]

KEY = "REPLACE(TRIM(REGEXP_REPLACE(LCASE(REGEXP_REPLACE(NAME, '[^[:alnum:] ]', ' ')), ' +', ' ')), ' ', '')"


def steps():
    """The statements of process 82 on the temporary tables, each counted step followed by
    its row count. The AUTO_INCREMENT marker has no use on a table that starts empty."""
    lines = []
    for key, step, sql in h.f_charactersteps(TABLES, OLD, ("fold", "spread"), True):
        if sql is None:
            continue
        lines.append(f"-- {step}")
        lines.append(sql + ";")
        if key:
            lines.append(f"SELECT '{key}' AS STEP_KEY, ROW_COUNT() AS ROWS_AFFECTED, NOW() AS AT_TIME;")
    return "\n".join(lines) + "\n"


def values(rows):
    return ",\n  ".join(rows)


eval_rows = []
name_rows = []
for evalid, name, kind, must, mustnot in EVALS:
    name_rows.append("(%d, '%s')" % (evalid, name.replace("'", "''")))
    for i in must:
        eval_rows.append("(%d, '%s', %d, 1)" % (evalid, kind, i))
    for i in mustnot:
        eval_rows.append("(%d, '%s', %d, 0)" % (evalid, kind, i))
probe_rows = ["(%d, '%s')" % (900000 + n, p.replace("'", "''")) for n, p in enumerate(PROBES)]

CHECKS = f"""
-- ===== C0. The credit tables are read with DELETED = 0: rows this leaves out =====
SELECT 'C0' AS PART, 'movie' AS KIND, COUNT(*) AS CAST_ROWS_WITH_DELETED_NULL FROM T_WC_T2S_PERSON_MOVIE WHERE CREDIT_TYPE = 'cast' AND DELETED IS NULL
UNION ALL
SELECT 'C0', 'serie', COUNT(*) FROM T_WC_T2S_PERSON_SERIE WHERE CREDIT_TYPE = 'cast' AND DELETED IS NULL;

-- ===== C1. What the pass built =====
SELECT 'C1a' AS PART, COUNT(*) AS CHARACTERS, SUM(DELETED = 0) AS SERVED, SUM(IS_REAL_PERSON) AS REAL_PERSONS,
       SUM(ID_PERSON IS NOT NULL) AS WITH_T2S_PERSON, SUM(ITEM_COUNT > 1) AS FOLDED, SUM(CHARACTER_NAME_FR <> CHARACTER_NAME) AS FRENCH_NAME_DIFFERS,
       SUM(MOVIE_COUNT > 0) AS IN_A_MOVIE, SUM(SERIE_COUNT > 0) AS IN_A_SERIE, SUM(PERSON_COUNT > 0) AS WITH_AN_ACTOR
FROM TMP_DRY_CHARACTER;
SELECT 'C1b' AS PART, COUNT(*) AS ITEMS, SUM(IS_MAIN) AS MAIN_ITEMS FROM TMP_DRY_CHARACTER_ITEM;
SELECT 'C1b2' AS PART, SUM(WORK_COUNT > 0) AS ITEMS_WITH_WORKS, SUM(TOP_MOVIES IS NOT NULL OR TOP_SERIES IS NOT NULL) AS WITH_TOP_WORKS,
       MAX(CHAR_LENGTH(TOP_MOVIES)) AS LONGEST_MOVIES, MAX(CHAR_LENGTH(TOP_SERIES)) AS LONGEST_SERIES FROM TMP_DRY_CHARACTER_ITEM;
SELECT 'C1b3' AS PART, ID_WIKIDATA, IS_MAIN, ITEM_NAME, WORK_COUNT, TOP_MOVIES, TOP_SERIES FROM TMP_DRY_CHARACTER_ITEM
WHERE ID_CHARACTER = (SELECT ID_CHARACTER FROM TMP_DRY_CHARACTER WHERE ID_WIKIDATA = 'Q2695156') ORDER BY IS_MAIN DESC, WORK_COUNT DESC LIMIT 15;
SELECT 'C1c' AS PART, 'movie' AS KIND, LINK_SOURCE, COUNT(*) AS LINKS, COUNT(DISTINCT ID_MOVIE) AS WORKS, COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS
FROM TMP_DRY_MOVIE_CHARACTER GROUP BY LINK_SOURCE
UNION ALL
SELECT 'C1c', 'serie', LINK_SOURCE, COUNT(*), COUNT(DISTINCT ID_SERIE), COUNT(DISTINCT ID_CHARACTER)
FROM TMP_DRY_SERIE_CHARACTER GROUP BY LINK_SOURCE;
SELECT 'C1d' AS PART, COUNT(*) AS PERSON_LINKS, COUNT(DISTINCT ID_PERSON) AS PERSONS, COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS,
       SUM(IS_VOICE_ONLY) AS VOICE_ONLY FROM TMP_DRY_PERSON_CHARACTER;
SELECT 'C1e' AS PART, ALIAS_SOURCE, ALIAS_LANGUAGE, COUNT(*) AS NAMES, SUM(IS_RESOLVABLE) AS RESOLVABLE,
       COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS
FROM TMP_DRY_CHARACTER_ALIAS GROUP BY ALIAS_SOURCE, ALIAS_LANGUAGE ORDER BY ALIAS_SOURCE, ALIAS_LANGUAGE;
SELECT 'C1f' AS PART, COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS_WITH_A_RESOLVABLE_NAME FROM TMP_DRY_CHARACTER_ALIAS WHERE IS_RESOLVABLE = 1;
SELECT 'C1f2' AS PART, SUM(IS_RESOLVABLE) AS CHARACTERS_FLAGGED_RESOLVABLE, SUM(IS_RESOLVABLE AND MOVIE_COUNT + SERIE_COUNT = 1) AS OF_WHICH_IN_ONE_WORK FROM TMP_DRY_CHARACTER WHERE DELETED = 0;
SELECT 'C1g' AS PART, CASE WHEN MOVIE_COUNT + SERIE_COUNT = 1 THEN '1 work' WHEN MOVIE_COUNT + SERIE_COUNT <= 4 THEN '2-4'
                           WHEN MOVIE_COUNT + SERIE_COUNT <= 9 THEN '5-9' WHEN MOVIE_COUNT + SERIE_COUNT <= 49 THEN '10-49' ELSE '50+' END AS REACH,
       COUNT(*) AS CHARACTERS
FROM TMP_DRY_CHARACTER WHERE DELETED = 0 GROUP BY REACH ORDER BY MIN(MOVIE_COUNT + SERIE_COUNT);
-- Expected 0 and 0: a served character without a work, a link to a character that is not served.
SELECT 'C1h' AS PART, SUM(COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) = 0) AS SERVED_WITHOUT_WORK FROM TMP_DRY_CHARACTER WHERE DELETED = 0;
SELECT 'C1i' AS PART, COUNT(*) AS MOVIE_LINKS_TO_NO_CHARACTER
FROM TMP_DRY_MOVIE_CHARACTER l LEFT JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = l.ID_CHARACTER AND c.DELETED = 0 WHERE c.ID_CHARACTER IS NULL;

-- ===== C2. The folds: the 40 characters with the most items, and the excluded items =====
SELECT 'C2a' AS PART, c.ID_CHARACTER, c.CHARACTER_NAME, c.ID_WIKIDATA, c.ITEM_COUNT, c.MOVIE_COUNT, c.SERIE_COUNT, c.PERSON_COUNT,
       (SELECT LEFT(GROUP_CONCAT(CONCAT(i.ITEM_NAME, ' ', i.ID_WIKIDATA, ':', i.WORK_COUNT) ORDER BY i.WORK_COUNT DESC SEPARATOR ' | '), 400)
          FROM TMP_DRY_CHARACTER_ITEM i WHERE i.ID_CHARACTER = c.ID_CHARACTER) AS ITEMS
FROM TMP_DRY_CHARACTER c WHERE c.DELETED = 0 ORDER BY c.ITEM_COUNT DESC, c.ID_CHARACTER LIMIT 40;
-- Folds whose items do not share a label: the ones a reader should look at.
SELECT 'C2b' AS PART, c.CHARACTER_NAME, c.ID_WIKIDATA, i.ITEM_NAME, i.ID_WIKIDATA AS ITEM_ID, i.WORK_COUNT
FROM TMP_DRY_CHARACTER_ITEM i INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = i.ID_CHARACTER
WHERE i.IS_MAIN = 0 AND i.ITEM_NAME <> c.CHARACTER_NAME
ORDER BY i.WORK_COUNT DESC, c.CHARACTER_NAME LIMIT 80;
SELECT 'C2c' AS PART, HOME, COUNT(*) AS ITEMS, SUM(EXCLUDED) AS EXCLUDED, SUM(EXCLUDED AND LABEL_EN IS NULL) AS NO_NAME,
       SUM(EXCLUDED AND CLASS_OUT = 1 AND CLASS_REAL = 0) AS GENERIC_CLASS, SUM(EXCLUDED AND HOME = 2 AND HAS_P279 = 1 AND HAS_P31 = 0) AS CLASS_ITEM
FROM tmp_chr_item GROUP BY HOME ORDER BY HOME;
-- The ties accepted between two items whose labels differ, and which test accepted them:
-- the folds a reader should look at first.
SELECT 'C2e' AS PART, p.PROP, a.LABEL_EN AS LABEL_A, a.ID_ITEM AS ID_A, a.WORKS AS WORKS_A, b.LABEL_EN AS LABEL_B, b.ID_ITEM AS ID_B,
       (JSON_SEARCH(CASE WHEN JSON_VALID(b.ALIASES) THEN b.ALIASES ELSE '{{}}' END, 'one', a.LABEL_EN) IS NOT NULL) AS A_IS_ALIAS_OF_B,
       (JSON_SEARCH(CASE WHEN JSON_VALID(a.ALIASES) THEN a.ALIASES ELSE '{{}}' END, 'one', b.LABEL_EN) IS NOT NULL) AS B_IS_ALIAS_OF_A
FROM tmp_chr_edge1 e
INNER JOIN tmp_chr_pair p ON p.ID_A = e.ID_A AND p.ID_B = e.ID_B
INNER JOIN tmp_chr_item a ON a.ID_ITEM = e.ID_A
INNER JOIN tmp_chr_item2 b ON b.ID_ITEM = e.ID_B
WHERE a.LABEL_BASE_KEY <> b.LABEL_BASE_KEY AND p.PROP <> 'P1889'
ORDER BY a.WORKS DESC, a.ID_ITEM, b.ID_ITEM LIMIT 200;
-- The 40 most present characters.
SELECT 'C2d' AS PART, ID_CHARACTER, CHARACTER_NAME, CHARACTER_NAME_FR, ID_WIKIDATA, IS_REAL_PERSON, ITEM_COUNT, MOVIE_COUNT, SERIE_COUNT, PERSON_COUNT
FROM TMP_DRY_CHARACTER WHERE DELETED = 0 ORDER BY MOVIE_COUNT + SERIE_COUNT DESC, ID_CHARACTER LIMIT 40;

-- ===== C3. The spellings =====
SELECT 'C3a' AS PART, COUNT(*) AS SPELLINGS, SUM(IS_SAFE) AS SAFE, SUM(N_CHARS > 1) AS SEEN_FOR_SEVERAL_CHARACTERS,
       SUM(IS_SAFE AND LINKED_WORKS >= {h.DBL_CHARACTER_SAFE_SHARE} * NAME_WORKS) AS SAFE_BY_SHARE,
       SUM(IS_SAFE AND LINKED_WORKS < {h.DBL_CHARACTER_SAFE_SHARE} * NAME_WORKS) AS SAFE_BY_NAME,
       SUM(CASE WHEN IS_SAFE = 1 THEN NAME_WORKS - LINKED_WORKS ELSE 0 END) AS WORKS_TO_SPREAD
FROM tmp_chr_spell;
-- The 60 safe spellings that spread the most: a wrong one here is a wrong character on many works.
SELECT 'C3b' AS PART, c.CHARACTER_NAME, s.SAMPLE, s.WORDS, s.NAME_MATCH, s.OWN_WORKS, s.LINKED_WORKS, s.NAME_WORKS
FROM tmp_chr_spell s INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = s.ID_CHARACTER
WHERE s.IS_SAFE = 1 ORDER BY s.NAME_WORKS - s.LINKED_WORKS DESC, s.RAW_KEY LIMIT 60;
-- The 60 spellings of two words or more left unsafe that carry the most works: what a model would judge.
SELECT 'C3c' AS PART, c.CHARACTER_NAME, s.SAMPLE, s.WORDS, s.N_CHARS, s.OWNER_OK, s.NAME_MATCH, s.OWN_WORKS, s.KEY_OWN_WORKS, s.LINKED_WORKS, s.NAME_WORKS
FROM tmp_chr_spell s INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = s.ID_CHARACTER
WHERE s.IS_SAFE = 0 AND s.WORDS >= 2 AND s.NAME_WORKS > s.LINKED_WORKS
ORDER BY s.NAME_WORKS - s.LINKED_WORKS DESC, s.RAW_KEY LIMIT 60;
-- The spellings of Sherlock Holmes and of the Joker, with every figure of the rule.
SELECT 'C3e' AS PART, c.CHARACTER_NAME, s.SAMPLE, s.WORDS, s.N_CHARS, s.OWNER_OK, s.NAME_MATCH, s.OWN_WORKS, s.KEY_OWN_WORKS,
       s.LINKED_WORKS, s.NAME_WORKS, s.IS_SAFE
FROM tmp_chr_spell s INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = s.ID_CHARACTER
WHERE s.RAW_KEY IN ('sherlockholmes', 'joker', 'thejoker', 'q', 'batman', 'napoleonbonaparte', 'napoleon', 'jamesbond', 'maigret')
ORDER BY s.RAW_KEY, s.OWN_WORKS DESC LIMIT 60;
-- The same for one-word spellings.
SELECT 'C3d' AS PART, c.CHARACTER_NAME, s.SAMPLE, s.N_CHARS, s.OWNER_OK, s.NAME_MATCH, s.LINKED_WORKS, s.NAME_WORKS
FROM tmp_chr_spell s INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = s.ID_CHARACTER
WHERE s.IS_SAFE = 0 AND s.WORDS = 1 AND s.NAME_MATCH = 1 AND s.NAME_WORKS > s.LINKED_WORKS
ORDER BY s.LINKED_WORKS DESC, s.RAW_KEY LIMIT 60;

-- ===== C4. The evaluations: the name resolves, and the ids are there =====
CREATE TEMPORARY TABLE TMP_DRY_EVALNAME (EVAL INT NOT NULL PRIMARY KEY, NAME VARCHAR(100) NOT NULL, NAME_KEY VARCHAR(255) NULL{TMP};
INSERT INTO TMP_DRY_EVALNAME (EVAL, NAME) VALUES
  {values(name_rows + probe_rows)};
UPDATE TMP_DRY_EVALNAME SET NAME_KEY = {KEY};
CREATE TEMPORARY TABLE TMP_DRY_EVAL (EVAL INT NOT NULL, KIND VARCHAR(10) NOT NULL, ID INT NOT NULL, MUST TINYINT NOT NULL, PRIMARY KEY (EVAL, KIND, ID){TMP};
INSERT INTO TMP_DRY_EVAL (EVAL, KIND, ID, MUST) VALUES
  {values(eval_rows)};
CREATE TEMPORARY TABLE TMP_DRY_RESOLVED (EVAL INT NOT NULL, ID_CHARACTER INT NOT NULL, PRIMARY KEY (EVAL, ID_CHARACTER){TMP};
INSERT IGNORE INTO TMP_DRY_RESOLVED (EVAL, ID_CHARACTER)
SELECT n.EVAL, a.ID_CHARACTER FROM TMP_DRY_EVALNAME n
INNER JOIN TMP_DRY_CHARACTER_ALIAS a ON a.ALIAS_NAME_KEY = n.NAME_KEY AND a.IS_RESOLVABLE = 1;
-- C4a. What each name resolves to. No row for a name: the question keeps the credit-string path.
SELECT 'C4a' AS PART, n.EVAL, n.NAME, c.ID_CHARACTER, c.CHARACTER_NAME, c.ID_WIKIDATA, c.ITEM_COUNT, c.MOVIE_COUNT, c.SERIE_COUNT, c.PERSON_COUNT
FROM TMP_DRY_EVALNAME n
LEFT JOIN TMP_DRY_RESOLVED r ON r.EVAL = n.EVAL
LEFT JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = r.ID_CHARACTER
ORDER BY n.EVAL;
-- C4b. Why a name does not resolve: every character that bears it, with the figures of the rule.
SELECT 'C4b' AS PART, n.EVAL, n.NAME, c.CHARACTER_NAME, c.ID_WIKIDATA, c.MOVIE_COUNT + c.SERIE_COUNT AS WORKS, a.ALIAS_SOURCE, a.ALIAS_LANGUAGE,
       a.CREDIT_WORK_COUNT, a.LINKED_WORK_COUNT, a.IS_RESOLVABLE
FROM TMP_DRY_EVALNAME n
INNER JOIN TMP_DRY_CHARACTER_ALIAS a ON a.ALIAS_NAME_KEY = n.NAME_KEY
INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = a.ID_CHARACTER
ORDER BY n.EVAL, WORKS DESC LIMIT 400;
-- C4c. Movie ids: MISSING must be empty for the entity to pass the evaluation, FORBIDDEN_FOUND too.
SELECT 'C4c' AS PART, e.EVAL, SUM(e.MUST = 1) AS MUST_IDS, SUM(e.MUST = 1 AND x.ID IS NOT NULL) AS FOUND,
       GROUP_CONCAT(CASE WHEN e.MUST = 1 AND x.ID IS NULL THEN e.ID END ORDER BY e.ID SEPARATOR ' ') AS MISSING,
       GROUP_CONCAT(CASE WHEN e.MUST = 0 AND x.ID IS NOT NULL THEN e.ID END ORDER BY e.ID SEPARATOR ' ') AS FORBIDDEN_FOUND
FROM TMP_DRY_EVAL e
LEFT JOIN (SELECT DISTINCT r.EVAL, l.ID_MOVIE AS ID FROM TMP_DRY_RESOLVED r
           INNER JOIN TMP_DRY_MOVIE_CHARACTER l ON l.ID_CHARACTER = r.ID_CHARACTER) x ON x.EVAL = e.EVAL AND x.ID = e.ID
WHERE e.KIND = 'MOVIE' GROUP BY e.EVAL ORDER BY e.EVAL;
-- C4d. Person ids, same reading.
SELECT 'C4d' AS PART, e.EVAL, SUM(e.MUST = 1) AS MUST_IDS, SUM(e.MUST = 1 AND x.ID IS NOT NULL) AS FOUND,
       GROUP_CONCAT(CASE WHEN e.MUST = 1 AND x.ID IS NULL THEN e.ID END ORDER BY e.ID SEPARATOR ' ') AS MISSING,
       GROUP_CONCAT(CASE WHEN e.MUST = 0 AND x.ID IS NOT NULL THEN e.ID END ORDER BY e.ID SEPARATOR ' ') AS FORBIDDEN_FOUND
FROM TMP_DRY_EVAL e
LEFT JOIN (SELECT DISTINCT r.EVAL, l.ID_PERSON AS ID FROM TMP_DRY_RESOLVED r
           INNER JOIN TMP_DRY_PERSON_CHARACTER l ON l.ID_CHARACTER = r.ID_CHARACTER) x ON x.EVAL = e.EVAL AND x.ID = e.ID
WHERE e.KIND = 'PERSON' GROUP BY e.EVAL ORDER BY e.EVAL;
-- C4e. Evaluation 2584 expects 6 actors of James Bond in the films of the James Bond Collection.
SELECT 'C4e' AS PART, COUNT(DISTINCT l.ID_PERSON) AS BOND_ACTORS_IN_THE_COLLECTION,
       GROUP_CONCAT(DISTINCT p.PERSON_NAME ORDER BY p.PERSON_NAME SEPARATOR ', ') AS ACTORS
FROM TMP_DRY_EVALNAME n
INNER JOIN TMP_DRY_RESOLVED r ON r.EVAL = n.EVAL
INNER JOIN TMP_DRY_MOVIE_CHARACTER l ON l.ID_CHARACTER = r.ID_CHARACTER AND l.ID_PERSON > 0
INNER JOIN T_WC_T2S_MOVIE_COLLECTION mc ON mc.ID_MOVIE = l.ID_MOVIE AND COALESCE(mc.DELETED, 0) = 0
INNER JOIN T_WC_T2S_COLLECTION col ON col.ID_T2S_COLLECTION = mc.ID_T2S_COLLECTION AND col.COLLECTION_NAME = 'James Bond Collection'
INNER JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = l.ID_PERSON
WHERE n.NAME = 'James Bond';

-- ===== C5. What two answers look like =====
-- The films of the Joker, with the actor and where the link comes from.
SELECT 'C5a' AS PART, m.ID_MOVIE, m.MOVIE_TITLE, m.RELEASE_YEAR, l.LINK_SOURCE, l.IS_VOICE, p.PERSON_NAME, l.CAST_CHARACTER
FROM TMP_DRY_EVALNAME n
INNER JOIN TMP_DRY_RESOLVED r ON r.EVAL = n.EVAL
INNER JOIN TMP_DRY_MOVIE_CHARACTER l ON l.ID_CHARACTER = r.ID_CHARACTER
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE
LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = l.ID_PERSON
WHERE n.EVAL = 3052 ORDER BY m.POPULARITY DESC, m.ID_MOVIE LIMIT 60;
-- The actors of Sherlock Holmes by source: how many the spread adds to what Wikidata names.
SELECT 'C5b' AS PART, x.SOURCES, COUNT(*) AS PERSONS
FROM (SELECT l.ID_PERSON, GROUP_CONCAT(DISTINCT l.LINK_SOURCE ORDER BY l.LINK_SOURCE SEPARATOR '+') AS SOURCES
      FROM TMP_DRY_EVALNAME n
      INNER JOIN TMP_DRY_RESOLVED r ON r.EVAL = n.EVAL
      INNER JOIN TMP_DRY_MOVIE_CHARACTER l ON l.ID_CHARACTER = r.ID_CHARACTER AND l.ID_PERSON > 0
      WHERE n.EVAL = 3056 GROUP BY l.ID_PERSON) x
GROUP BY x.SOURCES;
-- The names of five characters, as the API and the embeddings will read them.
SELECT 'C5c' AS PART, c.CHARACTER_NAME, a.ALIAS_NAME, a.ALIAS_LANGUAGE, a.ALIAS_SOURCE, a.CREDIT_WORK_COUNT, a.LINKED_WORK_COUNT, a.IS_RESOLVABLE
FROM TMP_DRY_CHARACTER c INNER JOIN TMP_DRY_CHARACTER_ALIAS a ON a.ID_CHARACTER = c.ID_CHARACTER
WHERE c.ID_WIKIDATA IN ('Q217533', 'Q287297', 'Q830561', 'Q12206942', 'Q3266236')
ORDER BY c.CHARACTER_NAME, a.IS_RESOLVABLE DESC, a.ALIAS_SOURCE, a.ALIAS_NAME LIMIT 150;
-- The resolvable names with the most credits spelled so and not linked: where the entity answers
-- with fewer works than the credit string does today.
SELECT 'C5d' AS PART, c.CHARACTER_NAME, a.ALIAS_NAME, a.ALIAS_SOURCE, c.MOVIE_COUNT + c.SERIE_COUNT AS WORKS, a.CREDIT_WORK_COUNT, a.LINKED_WORK_COUNT
FROM TMP_DRY_CHARACTER_ALIAS a INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = a.ID_CHARACTER
WHERE a.IS_RESOLVABLE = 1 ORDER BY a.CREDIT_WORK_COUNT - a.LINKED_WORK_COUNT DESC, a.ALIAS_NAME LIMIT 50;
SELECT 'END' AS PART, NOW() AS AT_TIME;
"""

# The verdicts of process 83, played with both kinds switched on. A temporary table under the
# name of the real one stands for it (it shadows the real table on this connection, which may
# not exist yet), with four verdicts known to be right: Brainiac 5 is not Brainiac, and the
# three films of evaluation 3070 credit Napoleon under another spelling. Section C6 then
# shows Brainiac 5 as its own character and the three films as 'model' links.
VERDICTS = f"""CREATE TEMPORARY TABLE {h.STR_CHARACTER_VERDICT_TABLE} (
  ID_ROW int NOT NULL AUTO_INCREMENT, VERDICT_KIND varchar(10) NOT NULL, SUBJECT_KEY varchar(400) NOT NULL,
  MODEL varchar(40) NOT NULL, CHARACTER_UID varchar(120) DEFAULT NULL, ID_WIKIDATA varchar(50) DEFAULT NULL,
  ID_WIKIDATA_MAIN varchar(50) DEFAULT NULL, KIND varchar(5) DEFAULT NULL, ID_WORK int DEFAULT NULL,
  CAST_KEY varchar(255) DEFAULT NULL, STATUS varchar(10) NOT NULL DEFAULT 'pending', VERDICT varchar(20) DEFAULT NULL,
  DELETED int DEFAULT NULL, PRIMARY KEY (ID_ROW)
{TMP};
INSERT INTO {h.STR_CHARACTER_VERDICT_TABLE} (VERDICT_KIND, SUBJECT_KEY, MODEL, ID_WIKIDATA, ID_WIKIDATA_MAIN, STATUS, VERDICT)
SELECT 'fold', CONCAT(ci.ID_WIKIDATA, '>', c.ID_WIKIDATA), '{h.STR_CHARACTER_VERDICT_MODEL}', ci.ID_WIKIDATA, c.ID_WIKIDATA, 'done', 'different'
FROM T_WC_T2S_CHARACTER_ITEM ci INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = ci.ID_CHARACTER
WHERE ci.IS_MAIN = 0 AND ci.ITEM_NAME = 'Brainiac 5';
INSERT INTO {h.STR_CHARACTER_VERDICT_TABLE} (VERDICT_KIND, SUBJECT_KEY, MODEL, CHARACTER_UID, KIND, ID_WORK, CAST_KEY, STATUS, VERDICT)
SELECT 'spread', CONCAT('wd:Q517|movie|', pc.ID_MOVIE, '|', pc.CAST_CHARACTER_KEY), '{h.STR_CHARACTER_VERDICT_MODEL}', 'wd:Q517',
       'movie', pc.ID_MOVIE, pc.CAST_CHARACTER_KEY, 'done', 'yes'
FROM T_WC_T2S_PERSON_MOVIE pc
WHERE pc.ID_MOVIE IN (8418, 444373, 89594) AND pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER LIKE 'Napol%';
SELECT 'A2' AS PART, VERDICT_KIND, SUBJECT_KEY, VERDICT FROM {h.STR_CHARACTER_VERDICT_TABLE};
"""
VERDICT_CHECKS = """
-- C7. The actor links (step 12c): how many, the characters that gain the most, and the Tramp.
SELECT 'C7a' AS PART, 'movie' AS KIND, COUNT(*) AS LINKS, COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS, COUNT(DISTINCT ID_PERSON) AS ACTORS
FROM TMP_DRY_MOVIE_CHARACTER WHERE LINK_SOURCE = 'actor'
UNION ALL
SELECT 'C7a', 'serie', COUNT(*), COUNT(DISTINCT ID_CHARACTER), COUNT(DISTINCT ID_PERSON)
FROM TMP_DRY_SERIE_CHARACTER WHERE LINK_SOURCE = 'actor';
SELECT 'C7b' AS PART, c.CHARACTER_NAME, c.ID_WIKIDATA, COUNT(*) AS ACTOR_LINKS, c.MOVIE_COUNT, c.SERIE_COUNT,
       MIN(l.CAST_CHARACTER) AS A_CREDIT, MAX(l.CAST_CHARACTER) AS ANOTHER_CREDIT
FROM TMP_DRY_MOVIE_CHARACTER l INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = l.ID_CHARACTER
WHERE l.LINK_SOURCE = 'actor' GROUP BY c.ID_CHARACTER ORDER BY ACTOR_LINKS DESC LIMIT 40;
-- One-word labels: where a common word could carry an actor to a wrong character.
SELECT 'C7c' AS PART, c.CHARACTER_NAME, p.PERSON_NAME, m.MOVIE_TITLE, m.RELEASE_YEAR, l.CAST_CHARACTER
FROM TMP_DRY_MOVIE_CHARACTER l INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = l.ID_CHARACTER
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = l.ID_PERSON
WHERE l.LINK_SOURCE = 'actor' AND c.CHARACTER_NAME NOT LIKE '% %'
ORDER BY RAND(79) LIMIT 60;
SELECT 'C7d' AS PART, c.CHARACTER_NAME, c.MOVIE_COUNT, c.IS_RESOLVABLE, l.LINK_SOURCE, m.MOVIE_TITLE, m.RELEASE_YEAR, l.CAST_CHARACTER
FROM TMP_DRY_CHARACTER c INNER JOIN TMP_DRY_MOVIE_CHARACTER l ON l.ID_CHARACTER = c.ID_CHARACTER
INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE
WHERE c.ID_WIKIDATA = 'Q765880' ORDER BY m.RELEASE_YEAR;
SELECT 'C7e' AS PART, c.CHARACTER_NAME, a.ALIAS_NAME, a.ALIAS_SOURCE, a.CREDIT_WORK_COUNT, a.LINKED_WORK_COUNT, a.CHARACTER_WORK_COUNT, a.IS_RESOLVABLE
FROM TMP_DRY_CHARACTER c INNER JOIN TMP_DRY_CHARACTER_ALIAS a ON a.ID_CHARACTER = c.ID_CHARACTER
WHERE c.ID_WIKIDATA = 'Q765880';
-- Resolvable characters, to compare with 51,905 on 2026-12-14.
SELECT 'C7f' AS PART, SUM(IS_RESOLVABLE) AS RESOLVABLE FROM TMP_DRY_CHARACTER WHERE DELETED = 0;
-- C6. The verdicts applied: Brainiac 5 on its own, and the links written from a verdict.
SELECT 'C6a' AS PART, ID_CHARACTER, CHARACTER_NAME, ID_WIKIDATA, ITEM_COUNT, MOVIE_COUNT, SERIE_COUNT
FROM TMP_DRY_CHARACTER WHERE CHARACTER_NAME IN ('Brainiac', 'Brainiac 5') AND DELETED = 0;
SELECT 'C6b' AS PART, l.ID_MOVIE, m.MOVIE_TITLE, c.CHARACTER_NAME, l.ID_PERSON, l.CAST_CHARACTER
FROM TMP_DRY_MOVIE_CHARACTER l INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE
INNER JOIN TMP_DRY_CHARACTER c ON c.ID_CHARACTER = l.ID_CHARACTER
WHERE l.LINK_SOURCE = 'model';
"""

with open(OUT, "w", encoding="utf-8", newline="\n") as out:
    out.write(f"""-- TMDB-MOVIE-PREPROCESS-079: dry run of the character rebuild (process 82), before the
-- migration and the code are deployed. Written by test-079-character-build.py, do not edit.
-- Read-only for the database: temporary tables and SELECTs.
-- It plays the statements of f_charactersteps (tmdb_preprocess_characters.py) exactly as the
-- pipeline runs them, table names apart: the six tables under construction and the served
-- T_WC_T2S_CHARACTER are temporary tables here, the served one empty as on a first run.
-- Then it checks the ids the evaluations assert, the names that must not resolve, the
-- spellings that spread a character, and the biggest folds.
--
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/test-079-character-build.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;
SELECT 'START' AS PART, NOW() AS AT_TIME;

-- ===== A. The tables under construction, as temporary tables =====
{DDL}
-- ===== A2. Sample verdicts of process 83 =====
{VERDICTS}
-- ===== B. Process 82 =====
{steps()}
-- ===== C. Checks =====
{CHECKS}
{VERDICT_CHECKS}""")
print("written:", OUT)

# The same checks on the served tables, to run after a real pass of process 82. The parts
# that read the working tables of the pass (excluded items, spellings, accepted folds) have
# no meaning there and are left out; the temporary tables of the dry run become the served
# ones.
POST = os.path.join(ROOT, "doc", "sql", "check-079-character-tables.sql")
chunks = [c for c in CHECKS.split(";\n") if c.strip() and "tmp_chr_" not in c]
post = ";\n".join(chunks) + ";\n"
for short, name in TABLES.items():
    post = post.replace(name, h.ARR_CHARACTER_TABLES[short])
post = post.replace("TMP_DRY_CHARACTER", h.ARR_CHARACTER_TABLES["character"])
with open(POST, "w", encoding="utf-8", newline="\n") as out:
    out.write(f"""-- TMDB-MOVIE-PREPROCESS-079: the character tables after a pass of process 82.
-- Written by test-079-character-build.py, do not edit. Read-only: SELECTs, and three
-- temporary tables for the ids of the evaluations.
-- Same checks as the dry run (test-079-character-build.sql), on the served tables: what
-- was built, the biggest folds, the names of the evaluations and whether their ids are
-- there, the names that must not resolve. Needs migration-079-t2s-character.sql.
--
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/check-079-character-tables.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;
SELECT 'START' AS PART, NOW() AS AT_TIME;
{post}""")
print("written:", POST)
