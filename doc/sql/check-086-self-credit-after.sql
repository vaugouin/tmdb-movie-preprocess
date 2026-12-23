-- TMDB-MOVIE-PREPROCESS-086. The checks of migration-086-self-credit.sql, read-only, run by the agent
-- after Philippe's run of the migration, before the text2sql prompt switches to IS_SELF_CREDIT = 0.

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
