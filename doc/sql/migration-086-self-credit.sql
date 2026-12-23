-- TMDB-MOVIE-PREPROCESS-086. Adds IS_SELF_CREDIT to T_WC_T2S_PERSON_MOVIE: 1 when a cast credit
-- shows the person as themselves or only through archive footage, 0 otherwise (crew credits are
-- always 0). Such a person did not act in that movie, and the text2sql prompt of fastapi-text2sql
-- drops these credits from every filmography.
--
-- Why a column: the prompt used an exact list of seven spellings ('Self', 'Self (archive footage)',
-- ...), which missed "Self - Actor in 'Casablanca' (archive footage) (uncredited)", "archive
-- footage", "Self - Host" and about 34,600 other cast credits (2026-12-23: 192,426 dropped by the
-- list, 227,038 by this expression, on 3,493,456 cast credits). A leading-wildcard LIKE in the
-- generated SQL is refused by the API's guard before execution, so the test is computed once here
-- and the prompt reads IS_SELF_CREDIT = 0. Preview and false positives checked in
-- check-086-self-credit-preview.sql (a glued hyphen such as "Self-Defense Instructor" stays 0).
--
-- STORED generated column, like CAST_CHARACTER_KEY: MariaDB computes it on every INSERT and on the
-- ON DUPLICATE KEY UPDATE of tmdb-movie-preprocess.py, so no code change is needed there.
-- REGEXP and LIKE follow the column collation (utf8mb4_unicode_ci), hence case-insensitive.
-- The two x{...} escapes in the REGEXP are the en and em dashes (U+2013, U+2014), written as code points.
--
-- Run it when tmdb-movie-preprocess is not running: the ALTER copies the whole table, which stays
-- readable (the API keeps answering) but blocks writes until the copy ends.
-- Voie 2 (DDL): ~/docker/tools/runsqlvaugouindb.sh, then structurevaugouindb.sh / z-structure.

ALTER TABLE T_WC_T2S_PERSON_MOVIE
  ADD COLUMN IF NOT EXISTS IS_SELF_CREDIT TINYINT(1) GENERATED ALWAYS AS (
    IF(CREDIT_TYPE = 'cast' AND (
         CAST_CHARACTER IN ('Self', 'Himself', 'Herself')
         OR CAST_CHARACTER LIKE '%archive footage%'
         OR CAST_CHARACTER LIKE '%archival footage%'
         OR CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*([(/,:&\\[]|\\x{2013}|\\x{2014}|-[[:space:](])'
       ), 1, 0)
  ) STORED COMMENT 'TMDB-MOVIE-PREPROCESS-086: 1 = cast credit as self or through archive footage, not an acting role';

-- Checks after the ALTER.
-- 1. The column exists, and its counts match the preview (cast: 227,038 at 1, crew: all 0).
SHOW COLUMNS FROM T_WC_T2S_PERSON_MOVIE LIKE 'IS_SELF_CREDIT';
SELECT CREDIT_TYPE, IS_SELF_CREDIT, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
GROUP BY CREDIT_TYPE, IS_SELF_CREDIT
ORDER BY CREDIT_TYPE, IS_SELF_CREDIT;

-- 2. Everything the old exact list dropped is at 1: must return 0 rows.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast' AND IS_SELF_CREDIT = 0
  AND CAST_CHARACTER IN ('Self', 'Himself', 'Herself', '(archive footage)', 'Self (archive footage)', 'Self (archive footage) (uncredited)', 'Self (uncredited)')
GROUP BY CAST_CHARACTER;

-- 3. The case that opened the ticket: Humphrey Bogart's colour films. Expected: The African Queen,
--    The Caine Mutiny, The Barefoot Contessa, The Left Hand of God, We're No Angels (5 rows, no
--    The Happy Ending, no Women He's Undressed).
SELECT m.ID_MOVIE, m.MOVIE_TITLE, m.RELEASE_YEAR, pm.CAST_CHARACTER
FROM T_WC_T2S_PERSON p
JOIN T_WC_T2S_PERSON_MOVIE pm ON pm.ID_PERSON = p.ID_PERSON
JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = pm.ID_MOVIE
WHERE p.PERSON_NAME = 'Humphrey Bogart' AND pm.CREDIT_TYPE = 'cast' AND pm.IS_SELF_CREDIT = 0 AND m.IS_COLOR = 1
ORDER BY m.RELEASE_YEAR;
