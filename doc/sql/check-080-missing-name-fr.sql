-- check-080-missing-name-fr.sql: read-only list of the live keywords that process 80 has
-- not translated (TMDB-MOVIE-PREPROCESS-080). Writes nothing.
-- Process 80 selects the live keywords with a non-empty NAME whose NAME_FR is missing or was
-- made from another English name (NAME_FR_FROM differs). A keyword it sends and gets no valid
-- answer for keeps its NULL and is sent again the next night: the "skipped 3" of each night.
-- A keyword with no NAME is never sent at all. The columns below tell the two apart, and show
-- what is special about the name (length in bytes and characters, non-ASCII, symbols).
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- 1. Counts by reason.
SELECT CASE
         WHEN NAME IS NULL OR NAME = '' THEN 'no NAME: never sent'
         WHEN NAME_FR IS NULL OR NAME_FR = '' THEN 'no NAME_FR: sent, no valid answer'
         ELSE 'stale: NAME_FR made from another NAME'
       END AS REASON,
       COUNT(*) AS KEYWORDS
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0
  AND (NAME IS NULL OR NAME = '' OR NAME_FR IS NULL OR NAME_FR = ''
       OR NAME_FR_FROM IS NULL OR BINARY NAME_FR_FROM <> BINARY NAME)
GROUP BY REASON;

-- 2. Every such keyword, with the usage that orders process 80 (topic keywords first).
SELECT ID_KEYWORD, NAME, NAME_FR, NAME_FR_FROM,
       COALESCE(MOVIE_COUNT, 0) + COALESCE(SERIE_COUNT, 0) AS N_USED,
       USED_FOR_T2S_TOPIC, USE_FOR_TAGGING, DAT_CREAT,
       CHAR_LENGTH(NAME) AS N_CHARS, LENGTH(NAME) AS N_BYTES,
       HEX(NAME) AS NAME_HEX
FROM T_WC_TMDB_KEYWORD
WHERE COALESCE(DELETED, 0) = 0
  AND (NAME IS NULL OR NAME = '' OR NAME_FR IS NULL OR NAME_FR = ''
       OR NAME_FR_FROM IS NULL OR BINARY NAME_FR_FROM <> BINARY NAME)
ORDER BY (NAME IS NULL OR NAME = ''), ID_KEYWORD
LIMIT 300;

-- 3. The movies and series of the keywords that were sent (the titles process 80 shows the
-- model), to see whether an adult or empty context explains a refusal.
SELECT k.ID_KEYWORD, k.NAME, 'movie' AS KIND, m.ID_MOVIE AS ID_WORK, m.TITLE, m.RELEASE_YEAR AS YR,
       m.ADULT, m.POPULARITY
FROM T_WC_TMDB_KEYWORD k
JOIN T_WC_TMDB_MOVIE_KEYWORD mk ON mk.ID_KEYWORD = k.ID_KEYWORD AND COALESCE(mk.DELETED, 0) = 0
JOIN T_WC_TMDB_MOVIE m ON m.ID_MOVIE = mk.ID_MOVIE AND COALESCE(m.DELETED, 0) = 0
WHERE COALESCE(k.DELETED, 0) = 0 AND k.NAME IS NOT NULL AND k.NAME <> ''
  AND (k.NAME_FR IS NULL OR k.NAME_FR = '')
UNION ALL
SELECT k.ID_KEYWORD, k.NAME, 'serie', s.ID_SERIE, s.TITLE, s.FIRST_AIR_YEAR, s.ADULT, s.POPULARITY
FROM T_WC_TMDB_KEYWORD k
JOIN T_WC_TMDB_SERIE_KEYWORD sk ON sk.ID_KEYWORD = k.ID_KEYWORD AND COALESCE(sk.DELETED, 0) = 0
JOIN T_WC_TMDB_SERIE s ON s.ID_SERIE = sk.ID_SERIE AND COALESCE(s.DELETED, 0) = 0
WHERE COALESCE(k.DELETED, 0) = 0 AND k.NAME IS NOT NULL AND k.NAME <> ''
  AND (k.NAME_FR IS NULL OR k.NAME_FR = '')
ORDER BY ID_KEYWORD, POPULARITY DESC
LIMIT 200;
