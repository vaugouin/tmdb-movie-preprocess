-- TMDB-MOVIE-PREPROCESS-086. Preview of the IS_SELF_CREDIT column before it is added to
-- T_WC_T2S_PERSON_MOVIE. A cast credit is a self credit when the person appears as themselves or
-- only through archive footage: they did not act in that movie, and the text2sql prompt drops these
-- credits from every filmography. The prompt used to do it with an exact list of spellings, which
-- missed "Self - Actor in 'Casablanca' (archive footage) (uncredited)", "archive footage",
-- "Self – Host" and hundreds more; a leading-wildcard LIKE in the generated SQL is refused by the
-- API's guard, hence a stored column computed once here.
-- Expression tested (the same as in migration-086-self-credit.sql):
--   cast credit AND (exactly Self / Himself / Herself
--                    OR contains "archive footage" or "archival footage" (case-insensitive)
--                    OR starts with Self / Himself / Herself followed by "(", "/", ",", ":", "&",
--                       "[", an en or em dash, or a hyphen followed by a space or "(")
-- "Self-Defense Instructor" (hyphen glued to a word) is not a self credit and must stay 0.
-- Read-only.

-- 1. Totals: cast rows, what the old exact list drops, what the expression drops, NULL characters
--    (the old NOT IN dropped them silently, the column keeps them as 0).
SELECT COUNT(*) AS CAST_ROWS,
       SUM(CAST_CHARACTER IN ('Self', 'Himself', 'Herself', '(archive footage)', 'Self (archive footage)', 'Self (archive footage) (uncredited)', 'Self (uncredited)')) AS OLD_LIST,
       SUM(CAST_CHARACTER IN ('Self', 'Himself', 'Herself')
           OR CAST_CHARACTER LIKE '%archive footage%' OR CAST_CHARACTER LIKE '%archival footage%'
           OR CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*([(/,:&\\[]|\\x{2013}|\\x{2014}|-[[:space:](])') AS NEW_EXPRESSION,
       SUM(CAST_CHARACTER IS NULL) AS NULL_CHARACTER,
       SUM(CAST_CHARACTER = '') AS EMPTY_CHARACTER
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast';

-- 2. Dropped by the expression and not by the old list: the most frequent spellings.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast'
  AND (CAST_CHARACTER IN ('Self', 'Himself', 'Herself')
       OR CAST_CHARACTER LIKE '%archive footage%' OR CAST_CHARACTER LIKE '%archival footage%'
       OR CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*([(/,:&\\[]|\\x{2013}|\\x{2014}|-[[:space:](])')
  AND CAST_CHARACTER NOT IN ('Self', 'Himself', 'Herself', '(archive footage)', 'Self (archive footage)', 'Self (archive footage) (uncredited)', 'Self (uncredited)')
GROUP BY CAST_CHARACTER ORDER BY N DESC LIMIT 60;

-- 3. Dropped by the old list and kept by the expression: must be empty.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast'
  AND CAST_CHARACTER IN ('Self', 'Himself', 'Herself', '(archive footage)', 'Self (archive footage)', 'Self (archive footage) (uncredited)', 'Self (uncredited)')
  AND NOT (CAST_CHARACTER IN ('Self', 'Himself', 'Herself')
           OR CAST_CHARACTER LIKE '%archive footage%' OR CAST_CHARACTER LIKE '%archival footage%'
           OR CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*([(/,:&\\[]|\\x{2013}|\\x{2014}|-[[:space:](])')
GROUP BY CAST_CHARACTER;

-- 4. Starts with self / himself / herself and kept: the false positives avoided, and what is missed.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast'
  AND CAST_CHARACTER REGEXP '^(self|himself|herself)'
  AND NOT (CAST_CHARACTER IN ('Self', 'Himself', 'Herself')
           OR CAST_CHARACTER LIKE '%archive footage%' OR CAST_CHARACTER LIKE '%archival footage%'
           OR CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*([(/,:&\\[]|\\x{2013}|\\x{2014}|-[[:space:](])')
GROUP BY CAST_CHARACTER ORDER BY N DESC LIMIT 40;

-- 5. The "Self / <role>" credits the expression drops, to judge the slash: a host or a cameo is a
--    self credit, "Self / Various Characters" in a sketch film is arguable.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast'
  AND CAST_CHARACTER REGEXP '^(self|himself|herself)[[:space:]]*/'
  AND CAST_CHARACTER NOT LIKE '%archive footage%'
GROUP BY CAST_CHARACTER ORDER BY N DESC LIMIT 30;

-- 6. Real roles that mention archive footage (a character seen through old footage): dropped too,
--    since the actor did not act in that movie.
SELECT CAST_CHARACTER, COUNT(*) AS N
FROM T_WC_T2S_PERSON_MOVIE
WHERE CREDIT_TYPE = 'cast'
  AND CAST_CHARACTER LIKE '%archive footage%'
  AND CAST_CHARACTER NOT REGEXP '^(self|himself|herself|various|archive|[(])'
GROUP BY CAST_CHARACTER ORDER BY N DESC LIMIT 30;
