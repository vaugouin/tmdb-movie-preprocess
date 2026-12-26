-- TMDB-MOVIE-PREPROCESS-086, read-only. Process 9 writes "Self" for a cast credit without a
-- label in a documentary. Run before and after a full run of the preprocess.

-- 1. The label Process 9 computes (NEW_LABEL) against the stored one, on test films:
--    924917 and 34848 documentaries (empty labels become Self), 940721 Godzilla Minus One
--    (fiction, empty labels stay empty)
SELECT s.ID_MOVIE, s.CREDIT_TYPE, s.CAST_CHARACTER AS TMDB_LABEL, s.NEW_LABEL,
       t.CAST_CHARACTER AS STORED_LABEL, t.IS_SELF_CREDIT, COUNT(*) AS CREDITS
FROM (
    SELECT ID_TMDB_PERSON_MOVIE, ID_MOVIE, CREDIT_TYPE, CAST_CHARACTER,
        CASE WHEN CREDIT_TYPE = 'cast' AND TRIM(COALESCE(CAST_CHARACTER, '')) = ''
                  AND ID_MOVIE IN (SELECT ID_MOVIE FROM T_WC_T2S_MOVIE WHERE IS_DOCUMENTARY = 1)
             THEN 'Self' ELSE CAST_CHARACTER END AS NEW_LABEL
    FROM T_WC_TMDB_PERSON_MOVIE WHERE ID_MOVIE IN (924917, 34848, 940721)
) s
JOIN T_WC_T2S_PERSON_MOVIE t ON t.ID_T2S_PERSON_MOVIE = s.ID_TMDB_PERSON_MOVIE
WHERE TRIM(COALESCE(s.CAST_CHARACTER, '')) = ''
GROUP BY 1, 2, 3, 4, 5, 6;

-- 2. Empty cast labels left in the read-model: documentaries 22,302 before (2026-12-25), 0 after;
--    fiction about 614,000 before and after
SELECT m.IS_DOCUMENTARY, COUNT(*) AS EMPTY_CAST_LABELS
FROM T_WC_T2S_PERSON_MOVIE pm JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = pm.ID_MOVIE
WHERE pm.CREDIT_TYPE = 'cast' AND pm.CAST_CHARACTER = ''
GROUP BY 1;

-- 3. Films with Bacall and Bogart both in an acting role: 924917 before, absent after
SELECT m.ID_MOVIE, m.MOVIE_TITLE, m.RELEASE_YEAR
FROM T_WC_T2S_PERSON p
JOIN T_WC_T2S_PERSON_MOVIE a ON a.ID_PERSON = p.ID_PERSON AND a.CREDIT_TYPE = 'cast' AND a.IS_SELF_CREDIT = 0
JOIN T_WC_T2S_PERSON_MOVIE b ON b.ID_MOVIE = a.ID_MOVIE AND b.ID_PERSON = 4110 AND b.CREDIT_TYPE = 'cast' AND b.IS_SELF_CREDIT = 0
JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = a.ID_MOVIE
WHERE p.PERSON_NAME = 'Lauren Bacall' ORDER BY m.RELEASE_YEAR;
