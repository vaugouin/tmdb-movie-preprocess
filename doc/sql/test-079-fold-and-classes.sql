-- ============================================================================
-- TMDB-MOVIE-PREPROCESS-079 : which character items fold, which classes go out
-- ============================================================================
--
-- READ ONLY (SELECT and temporary tables). Second measurement before the builder
-- of T_WC_T2S_CHARACTER, after test-079-character-sources.sql.
--
-- The design agreed on 2026-12-12 keeps one T2S character per Wikidata item and
-- folds the versions of a character into its main item ("The Joker" has one item
-- per film version; Christian Bale's role in The Dark Knight points at an item
-- labelled "Bruce Wayne", not at "Batman"). Two questions stay open before code:
--
--   J. FOLD. Which properties tie two character items that are the same character,
--      and does the tie need a name test? A character "based on" another one is
--      not always a version of it (Dr House is based on Sherlock Holmes). The name
--      test tried here: same normalised English label, or the label of one item is
--      an alias of the other. P1889 "different from" forbids a fold.
--   K. CLASSES. The decision of 2026-10-07 excludes generic items (a given name, a
--      profession, a role, a kinship, a title, a disambiguation page) and the item
--      "self". How many characters does each excluded class remove, which ones,
--      and how many items are classes themselves (a P279 statement, as "detective")?
--
-- PERFORMANCE. Same working tables as the first file. Part J reads the statements
-- of the 60,000 characters through the (ID_WIKIDATA) index.
-- ============================================================================

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

DROP TEMPORARY TABLE IF EXISTS TMP_079_WORK;
CREATE TEMPORARY TABLE TMP_079_WORK (
  ID_WIKIDATA  VARCHAR(50) NOT NULL,
  KIND         VARCHAR(10) NOT NULL,
  ID_WORK      INT NOT NULL,
  PRIMARY KEY (ID_WIKIDATA, KIND),
  KEY IDX_WORK (KIND, ID_WORK)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_079_WORK (ID_WIKIDATA, KIND, ID_WORK)
SELECT m.ID_WIKIDATA, 'movie', m.ID_MOVIE FROM T_WC_T2S_MOVIE m
WHERE m.ID_WIKIDATA IS NOT NULL AND m.ID_WIKIDATA <> '';

INSERT IGNORE INTO TMP_079_WORK (ID_WIKIDATA, KIND, ID_WORK)
SELECT s.ID_WIKIDATA, 'serie', s.ID_SERIE FROM T_WC_T2S_SERIE s
WHERE s.ID_WIKIDATA IS NOT NULL AND s.ID_WIKIDATA <> '';

DROP TEMPORARY TABLE IF EXISTS TMP_079_LINK;
CREATE TEMPORARY TABLE TMP_079_LINK (
  KIND     VARCHAR(10) NOT NULL,
  ID_WORK  INT NOT NULL,
  ID_CHAR  VARCHAR(50) NOT NULL,
  VIA      VARCHAR(5) NOT NULL,
  PRIMARY KEY (KIND, ID_WORK, ID_CHAR, VIA),
  KEY IDX_CHAR (ID_CHAR)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_079_LINK (KIND, ID_WORK, ID_CHAR, VIA)
SELECT w.KIND, w.ID_WORK, qiv.ID_ITEM, CASE WHEN st.ID_PROPERTY = 'P725' THEN 'P453v' ELSE 'P453' END
FROM T_WC_WIKIDATA_STATEMENT_QUALIFIER sq
INNER JOIN T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE qiv ON qiv.ID_STATEMENT_QUALIFIER = sq.ID_STATEMENT_QUALIFIER
INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_STATEMENT = sq.ID_STATEMENT
INNER JOIN TMP_079_WORK w ON w.ID_WIKIDATA = st.ID_WIKIDATA
WHERE sq.ID_QUALIFIER_PROPERTY = 'P453'
  AND COALESCE(sq.DELETED, 0) = 0
  AND st.ID_PROPERTY IN ('P161', 'P725')
  AND (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated')
  AND COALESCE(st.DELETED, 0) = 0;

INSERT IGNORE INTO TMP_079_LINK (KIND, ID_WORK, ID_CHAR, VIA)
SELECT w.KIND, w.ID_WORK, iv.ID_ITEM, 'P674'
FROM T_WC_WIKIDATA_STATEMENT st
INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT
INNER JOIN TMP_079_WORK w ON w.ID_WIKIDATA = st.ID_WIKIDATA
WHERE st.ID_PROPERTY = 'P674'
  AND (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated')
  AND COALESCE(st.DELETED, 0) = 0;

INSERT IGNORE INTO TMP_079_LINK (KIND, ID_WORK, ID_CHAR, VIA)
SELECT STRAIGHT_JOIN w.KIND, w.ID_WORK, st.ID_WIKIDATA, 'P1441'
FROM T_WC_WIKIDATA_STATEMENT st
INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT
INNER JOIN TMP_079_WORK w ON w.ID_WIKIDATA = iv.ID_ITEM
INNER JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = st.ID_WIKIDATA
WHERE st.ID_PROPERTY = 'P1441'
  AND (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated')
  AND COALESCE(st.DELETED, 0) = 0;

-- One row per character, twice: MariaDB cannot open a temporary table twice in
-- one statement, and part J joins a character to another character.
DROP TEMPORARY TABLE IF EXISTS TMP_079_CHAR;
CREATE TEMPORARY TABLE TMP_079_CHAR (
  ID_CHAR    VARCHAR(50) NOT NULL,
  HOME       VARCHAR(30) NULL,
  WORKS      INT NOT NULL,
  LABEL_EN   VARCHAR(500) NULL,
  LABEL_FR   VARCHAR(500) NULL,
  LABEL_KEY  VARCHAR(500) NULL,
  ALIASES    LONGTEXT NULL,
  PRIMARY KEY (ID_CHAR),
  KEY IDX_KEY (LABEL_KEY(100))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_079_CHAR (ID_CHAR, WORKS)
SELECT ID_CHAR, COUNT(DISTINCT KIND, ID_WORK) FROM TMP_079_LINK GROUP BY ID_CHAR;

UPDATE TMP_079_CHAR c
LEFT JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = c.ID_CHAR
LEFT JOIN T_WC_WIKIDATA_ITEM wi      ON wi.ID_WIKIDATA = c.ID_CHAR
LEFT JOIN T_WC_WIKIDATA_PERSON wp    ON wp.ID_WIKIDATA = c.ID_CHAR
SET c.HOME = CASE WHEN wc.ID_WIKIDATA IS NOT NULL THEN '1 core_character'
                  WHEN wi.ID_WIKIDATA IS NOT NULL THEN '2 cached_item'
                  WHEN wp.ID_WIKIDATA IS NOT NULL THEN '3 core_person'
                  ELSE '4 elsewhere' END,
    c.LABEL_EN = COALESCE(
      JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.en')), NULLIF(wc.LABEL_EN, ''),
      JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.en')), NULLIF(wi.LABEL_EN, ''),
      JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.en')), NULLIF(wp.LABEL_EN, '')),
    c.LABEL_FR = COALESCE(
      JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.fr')),
      JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.fr')),
      JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.fr'))),
    c.ALIASES = COALESCE(wc.ALIASES_JSON, wi.ALIASES_JSON, wp.ALIASES_JSON);

UPDATE TMP_079_CHAR
SET LABEL_KEY = REPLACE(TRIM(REGEXP_REPLACE(LCASE(REGEXP_REPLACE(LABEL_EN, '[^[:alnum:] ]', ' ')), ' +', ' ')), ' ', '')
WHERE LABEL_EN IS NOT NULL;

DROP TEMPORARY TABLE IF EXISTS TMP_079_CHAR2;
CREATE TEMPORARY TABLE TMP_079_CHAR2 LIKE TMP_079_CHAR;
INSERT INTO TMP_079_CHAR2 SELECT * FROM TMP_079_CHAR;

SELECT 'J0' AS PART, HOME, COUNT(*) AS CHARACTERS, SUM(LABEL_EN IS NULL) AS NO_EN_LABEL, SUM(ALIASES IS NOT NULL) AS WITH_ALIASES_JSON
FROM TMP_079_CHAR GROUP BY HOME ORDER BY HOME;

SELECT 'J0b' AS PART, ID_CHAR, LEFT(ALIASES, 300) AS ALIASES_JSON_SAMPLE
FROM TMP_079_CHAR WHERE ID_CHAR IN ('Q2695156', 'Q217533', 'Q287297', 'Q830561', 'Q12206942');

-- ---------------------------------------------------------------------------
-- J. Item-valued statements from one character to another character.
-- ---------------------------------------------------------------------------
DROP TEMPORARY TABLE IF EXISTS TMP_079_PL;
CREATE TEMPORARY TABLE TMP_079_PL (
  ID_A  VARCHAR(50) NOT NULL,
  ID_B  VARCHAR(50) NOT NULL,
  PROP  VARCHAR(20) NOT NULL,
  PRIMARY KEY (ID_A, ID_B, PROP),
  KEY IDX_B (ID_B),
  KEY IDX_PROP (PROP)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_079_PL (ID_A, ID_B, PROP)
SELECT st.ID_WIKIDATA, iv.ID_ITEM, st.ID_PROPERTY
FROM TMP_079_CHAR c
INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = c.ID_CHAR
INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT
INNER JOIN TMP_079_CHAR2 c2 ON c2.ID_CHAR = iv.ID_ITEM
WHERE (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated')
  AND COALESCE(st.DELETED, 0) = 0
  AND st.ID_WIKIDATA <> iv.ID_ITEM;

-- J1. Every property that ties two characters, with its label and the share of
-- the pairs that pass the name test (same key, or the label of one is an alias
-- of the other).
SELECT 'J1' AS PART, pl.PROP, p.LABEL AS PROPERTY_LABEL, COUNT(*) AS PAIRS,
       SUM(a.LABEL_KEY = b.LABEL_KEY) AS SAME_KEY,
       SUM(a.LABEL_KEY <> b.LABEL_KEY AND (JSON_SEARCH(b.ALIASES, 'one', a.LABEL_EN) IS NOT NULL
                                        OR JSON_SEARCH(a.ALIASES, 'one', b.LABEL_EN) IS NOT NULL)) AS ALIAS_OF_OTHER,
       SUM(a.HOME = '3 core_person' OR b.HOME = '3 core_person') AS WITH_A_PERSON
FROM TMP_079_PL pl
INNER JOIN TMP_079_CHAR a ON a.ID_CHAR = pl.ID_A
INNER JOIN TMP_079_CHAR2 b ON b.ID_CHAR = pl.ID_B
LEFT JOIN T_WC_WIKIDATA_PROPERTY p ON p.ID_PROPERTY = pl.PROP
GROUP BY pl.PROP, p.LABEL
ORDER BY PAIRS DESC
LIMIT 45;

-- J2. The candidate fold properties, 25 pairs per property and name relation,
-- the most present first.
SELECT 'J2' AS PART, x.PROP, x.NAME_REL, x.ID_A, x.LABEL_A, x.WORKS_A, x.ID_B, x.LABEL_B, x.WORKS_B
FROM (
  SELECT pl.PROP,
         CASE WHEN a.LABEL_KEY = b.LABEL_KEY THEN '1 same'
              WHEN JSON_SEARCH(b.ALIASES, 'one', a.LABEL_EN) IS NOT NULL
                OR JSON_SEARCH(a.ALIASES, 'one', b.LABEL_EN) IS NOT NULL THEN '2 alias'
              ELSE '3 different' END AS NAME_REL,
         pl.ID_A, LEFT(a.LABEL_EN, 45) AS LABEL_A, a.WORKS AS WORKS_A,
         pl.ID_B, LEFT(b.LABEL_EN, 45) AS LABEL_B, b.WORKS AS WORKS_B,
         ROW_NUMBER() OVER (PARTITION BY pl.PROP,
              CASE WHEN a.LABEL_KEY = b.LABEL_KEY THEN 1
                   WHEN JSON_SEARCH(b.ALIASES, 'one', a.LABEL_EN) IS NOT NULL
                     OR JSON_SEARCH(a.ALIASES, 'one', b.LABEL_EN) IS NOT NULL THEN 2 ELSE 3 END
              ORDER BY a.WORKS + b.WORKS DESC, pl.ID_A, pl.ID_B) AS RN
  FROM TMP_079_PL pl
  INNER JOIN TMP_079_CHAR a ON a.ID_CHAR = pl.ID_A
  INNER JOIN TMP_079_CHAR2 b ON b.ID_CHAR = pl.ID_B
  WHERE pl.PROP IN ('P144', 'P460', 'P1074', 'P4969', 'P11799', 'P1889', 'P2959', 'P1382', 'P527', 'P361', 'P279', 'P31')
) x
WHERE x.RN <= 25
ORDER BY x.PROP, x.NAME_REL, x.RN;

-- J3. Every tie inside the families the evaluations name, whatever the property.
SELECT 'J3' AS PART, pl.PROP, p.LABEL AS PROPERTY_LABEL, pl.ID_A, a.LABEL_EN AS LABEL_A, a.WORKS AS WORKS_A,
       pl.ID_B, b.LABEL_EN AS LABEL_B, b.WORKS AS WORKS_B
FROM TMP_079_PL pl
INNER JOIN TMP_079_CHAR a ON a.ID_CHAR = pl.ID_A
INNER JOIN TMP_079_CHAR2 b ON b.ID_CHAR = pl.ID_B
LEFT JOIN T_WC_WIKIDATA_PROPERTY p ON p.ID_PROPERTY = pl.PROP
WHERE (a.LABEL_EN IN ('Batman', 'Bruce Wayne', 'The Joker', 'Joker', 'James Bond', 'Miss Moneypenny', 'Eve Moneypenny',
                      'Sherlock Holmes', 'Count Dracula', 'Dracula', 'Spider-Man', 'Peter Parker', 'Superman', 'Clark Kent')
    OR b.LABEL_EN IN ('Batman', 'Bruce Wayne', 'The Joker', 'Joker', 'James Bond', 'Miss Moneypenny', 'Eve Moneypenny',
                      'Sherlock Holmes', 'Count Dracula', 'Dracula', 'Spider-Man', 'Peter Parker', 'Superman', 'Clark Kent'))
ORDER BY LEAST(a.LABEL_EN, b.LABEL_EN), pl.PROP, pl.ID_A, pl.ID_B
LIMIT 300;

-- J4. Same-key items with NO tie at all: how many labels, how many items, and the
-- most present (two "Frank" are two characters; nine "Batman" are one).
DROP TEMPORARY TABLE IF EXISTS TMP_079_TIED;
CREATE TEMPORARY TABLE TMP_079_TIED (ID_CHAR VARCHAR(50) NOT NULL PRIMARY KEY)
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_079_TIED SELECT ID_A FROM TMP_079_PL WHERE PROP IN ('P144', 'P460', 'P1074', 'P4969', 'P11799');
INSERT IGNORE INTO TMP_079_TIED SELECT ID_B FROM TMP_079_PL WHERE PROP IN ('P144', 'P460', 'P1074', 'P4969', 'P11799');

SELECT 'J4' AS PART, x.LABEL_KEY, x.ITEMS, x.TIED_ITEMS, x.TOTAL_WORKS, x.SAMPLE
FROM (
  SELECT c.LABEL_KEY, COUNT(*) AS ITEMS, SUM(t.ID_CHAR IS NOT NULL) AS TIED_ITEMS, SUM(c.WORKS) AS TOTAL_WORKS,
         LEFT(GROUP_CONCAT(CONCAT(c.ID_CHAR, ':', c.WORKS) ORDER BY c.WORKS DESC SEPARATOR ' '), 160) AS SAMPLE
  FROM TMP_079_CHAR c
  LEFT JOIN TMP_079_TIED t ON t.ID_CHAR = c.ID_CHAR
  WHERE c.LABEL_KEY IS NOT NULL AND c.LABEL_KEY <> '' AND c.HOME <> '3 core_person'
  GROUP BY c.LABEL_KEY
  HAVING COUNT(*) >= 2
) x
ORDER BY x.TOTAL_WORKS DESC
LIMIT 60;

-- ---------------------------------------------------------------------------
-- K. Classes: the P31 of every character.
-- ---------------------------------------------------------------------------
DROP TEMPORARY TABLE IF EXISTS TMP_079_P31;
CREATE TEMPORARY TABLE TMP_079_P31 (
  ID_CHAR   VARCHAR(50) NOT NULL,
  ID_CLASS  VARCHAR(50) NOT NULL,
  PRIMARY KEY (ID_CHAR, ID_CLASS),
  KEY IDX_CLASS (ID_CLASS)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_079_P31 (ID_CHAR, ID_CLASS)
SELECT st.ID_WIKIDATA, iv.ID_ITEM
FROM TMP_079_CHAR c
INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = c.ID_CHAR AND st.ID_PROPERTY = 'P31'
INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT
WHERE (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated') AND COALESCE(st.DELETED, 0) = 0;

-- K1. The 70 most frequent classes, all homes together.
SELECT 'K1' AS PART, x.ID_CLASS, COALESCE(wi.LABEL_EN, wc.LABEL_EN) AS CLASS_LABEL, x.CHARACTERS, x.CORE, x.CACHED, x.PERSONS, x.WORK_LINKS
FROM (
  SELECT p.ID_CLASS, COUNT(*) AS CHARACTERS,
         SUM(c.HOME = '1 core_character') AS CORE, SUM(c.HOME = '2 cached_item') AS CACHED,
         SUM(c.HOME = '3 core_person') AS PERSONS, SUM(c.WORKS) AS WORK_LINKS
  FROM TMP_079_P31 p
  INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = p.ID_CHAR
  GROUP BY p.ID_CLASS
) x
LEFT JOIN T_WC_WIKIDATA_ITEM wi ON wi.ID_WIKIDATA = x.ID_CLASS
LEFT JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = x.ID_CLASS
ORDER BY x.CHARACTERS DESC
LIMIT 70;

-- K2. The exclusion list of 2026-10-07 by Q-id: what each class removes.
DROP TEMPORARY TABLE IF EXISTS TMP_079_EXCL;
CREATE TEMPORARY TABLE TMP_079_EXCL (ID_CLASS VARCHAR(50) NOT NULL PRIMARY KEY, WHAT VARCHAR(60) NOT NULL)
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_079_EXCL (ID_CLASS, WHAT) VALUES
  ('Q202444', 'given name'), ('Q12308941', 'male given name'), ('Q11879590', 'female given name'),
  ('Q3409032', 'unisex given name'), ('Q1130279', 'hypocorism'), ('Q101352', 'family name'),
  ('Q28640', 'profession'), ('Q12737077', 'occupation'), ('Q4164871', 'position'),
  ('Q108300140', 'occupation group ISCO-08'), ('Q1707847', 'role'), ('Q109682310', 'narrative role'),
  ('Q636497', 'stock character'), ('Q171318', 'kinship'), ('Q355567', 'noble title'),
  ('Q56019', 'military rank'), ('Q11488158', 'corporate title'), ('Q4167410', 'disambiguation page'),
  ('Q63032896', 'list of fictional characters'), ('Q13406463', 'Wikimedia list article');

SELECT 'K2' AS PART, e.ID_CLASS, e.WHAT, COUNT(*) AS CHARACTERS,
       SUM(c.HOME = '1 core_character') AS CORE, SUM(c.HOME = '2 cached_item') AS CACHED, SUM(c.HOME = '3 core_person') AS PERSONS,
       SUM(c.WORKS) AS WORK_LINKS,
       LEFT(GROUP_CONCAT(CONCAT(COALESCE(c.LABEL_EN, c.ID_CHAR), ':', c.WORKS) ORDER BY c.WORKS DESC SEPARATOR ' | '), 230) AS MOST_PRESENT
FROM TMP_079_EXCL e
INNER JOIN TMP_079_P31 p ON p.ID_CLASS = e.ID_CLASS
INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = p.ID_CHAR
GROUP BY e.ID_CLASS, e.WHAT
ORDER BY CHARACTERS DESC;

-- One row per character with its classes folded: a temporary table can be opened
-- only once per statement, so the parts below read this one instead of the pairs.
DROP TEMPORARY TABLE IF EXISTS TMP_079_CLS;
CREATE TEMPORARY TABLE TMP_079_CLS (
  ID_CHAR   VARCHAR(50) NOT NULL PRIMARY KEY,
  CLASSES   VARCHAR(400) NULL,
  EXCLUDED  INT NOT NULL,
  REALCHAR  INT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_079_CLS (ID_CHAR, CLASSES, EXCLUDED, REALCHAR)
SELECT p.ID_CHAR, LEFT(GROUP_CONCAT(p.ID_CLASS ORDER BY p.ID_CLASS SEPARATOR ' '), 400),
       SUM(e.ID_CLASS IS NOT NULL),
       SUM(p.ID_CLASS IN ('Q5', 'Q95074', 'Q15632617', 'Q15773347', 'Q15773317', 'Q3658341', 'Q1114461', 'Q13002315'))
FROM TMP_079_P31 p
LEFT JOIN TMP_079_EXCL e ON e.ID_CLASS = p.ID_CLASS
GROUP BY p.ID_CHAR;

-- K2b. Excluded characters that ALSO carry a class of real character or of human
-- (human Q5, fictional character Q95074, fictional human Q15632617, film character
-- Q15773347, television character Q15773317, literary character Q3658341, comics
-- character Q1114461, legendary figure Q13002315): the exclusion would remove a
-- true character there.
SELECT 'K2b' AS PART, c.ID_CHAR, c.LABEL_EN, c.HOME, c.WORKS, cl.CLASSES
FROM TMP_079_CLS cl
INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = cl.ID_CHAR
WHERE cl.EXCLUDED > 0 AND cl.REALCHAR > 0
ORDER BY c.WORKS DESC
LIMIT 40;

SELECT 'K2c' AS PART, c.HOME, COUNT(*) AS EXCLUDED_CHARACTERS, SUM(cl.REALCHAR > 0) AS ALSO_REAL, SUM(c.WORKS) AS WORK_LINKS
FROM TMP_079_CLS cl
INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = cl.ID_CHAR
WHERE cl.EXCLUDED > 0
GROUP BY c.HOME ORDER BY c.HOME;

-- K3. Items that are classes themselves (a P279 statement): with and without P31.
DROP TEMPORARY TABLE IF EXISTS TMP_079_P279;
CREATE TEMPORARY TABLE TMP_079_P279 (ID_CHAR VARCHAR(50) NOT NULL PRIMARY KEY)
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_079_P279 (ID_CHAR)
SELECT st.ID_WIKIDATA
FROM TMP_079_CHAR c
INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = c.ID_CHAR AND st.ID_PROPERTY = 'P279'
WHERE (st.`RANK` IS NULL OR st.`RANK` <> 'deprecated') AND COALESCE(st.DELETED, 0) = 0;

SELECT 'K3' AS PART, c.HOME, COUNT(*) AS WITH_P279, SUM(cl.ID_CHAR IS NULL) AS AND_NO_P31,
       SUM(COALESCE(cl.REALCHAR, 0) > 0) AS AND_REAL_CLASS, SUM(c.WORKS) AS WORK_LINKS
FROM TMP_079_P279 k
INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = k.ID_CHAR
LEFT JOIN TMP_079_CLS cl ON cl.ID_CHAR = k.ID_CHAR
GROUP BY c.HOME ORDER BY c.HOME;

SELECT 'K3b' AS PART, c.ID_CHAR, c.LABEL_EN, c.HOME, c.WORKS, LEFT(cl.CLASSES, 90) AS P31_CLASSES
FROM TMP_079_P279 k
INNER JOIN TMP_079_CHAR c ON c.ID_CHAR = k.ID_CHAR
LEFT JOIN TMP_079_CLS cl ON cl.ID_CHAR = k.ID_CHAR
ORDER BY c.WORKS DESC
LIMIT 60;

-- K4. Characters without any P31, by home.
SELECT 'K4' AS PART, c.HOME, COUNT(*) AS CHARACTERS, SUM(cl.ID_CHAR IS NULL) AS WITHOUT_P31
FROM TMP_079_CHAR c
LEFT JOIN TMP_079_CLS cl ON cl.ID_CHAR = c.ID_CHAR
GROUP BY c.HOME ORDER BY c.HOME;

-- K5. The item "self" and its neighbours: generic values met as characters, the
-- most present items whose label is one common word.
SELECT 'K5' AS PART, c.ID_CHAR, c.LABEL_EN, c.HOME, c.WORKS, LEFT(cl.CLASSES, 90) AS P31_CLASSES
FROM TMP_079_CHAR c
LEFT JOIN TMP_079_CLS cl ON cl.ID_CHAR = c.ID_CHAR
WHERE c.ID_CHAR = 'Q18086706'
   OR c.LABEL_EN IN ('self', 'himself', 'herself', 'themselves', 'narrator', 'host', 'presenter', 'extra', 'cameo',
                     'man', 'woman', 'boy', 'girl', 'child', 'mother', 'father', 'doctor', 'nurse', 'police officer',
                     'policeman', 'soldier', 'teacher', 'waiter', 'bartender', 'priest', 'king', 'queen', 'prince',
                     'princess', 'detective', 'demon', 'angel', 'ghost', 'witch', 'vampire', 'zombie', 'God', 'Devil', 'Death')
ORDER BY c.WORKS DESC
LIMIT 60;
