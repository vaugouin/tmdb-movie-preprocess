-- Wikipedia sections against structured data, one worked example: movie 589026.
-- Read-only. Shows the titles of the English and French sections of its Wikipedia pages, the
-- text of the sections about awards, and the award and nomination rows the T2S tables hold for
-- it today, so the gap between prose and structured data can be read side by side.

-- 1. The movie.
SELECT ID_MOVIE, ID_WIKIDATA, MOVIE_TITLE, DAT_RELEASE, ID_IMDB
FROM T_WC_T2S_MOVIE WHERE ID_MOVIE = 589026;

-- 2. Its sections, both languages: title, order, size.
SELECT s.LANG, s.DISPLAY_ORDER, s.TITLE, CHAR_LENGTH(s.CONTENT) AS HTML_CHARS, CHAR_LENGTH(s.CONTENT_MD) AS MD_CHARS,
       s.DELETED, s.TIM_UPDATED
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = s.ID_WIKIDATA
WHERE m.ID_MOVIE = 589026
ORDER BY s.LANG, s.DISPLAY_ORDER;

-- 3. Awards held today.
SELECT 'award' AS KIND, a.ID_AWARD, a.AWARD_NAME, a.AWARD_SOURCE, a.AWARD_TYPE, a.ID_WIKIDATA, ma.AWARD_YEAR, ma.ID_STATEMENT
FROM T_WC_T2S_MOVIE_AWARD ma JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = ma.ID_AWARD
WHERE ma.ID_MOVIE = 589026
UNION ALL
SELECT 'nomination', n.ID_NOMINATION, n.NOMINATION_NAME, n.NOMINATION_SOURCE, n.NOMINATION_TYPE, n.ID_WIKIDATA, NULL, NULL
FROM T_WC_T2S_MOVIE_NOMINATION mn JOIN T_WC_T2S_NOMINATION n ON n.ID_NOMINATION = mn.ID_NOMINATION
WHERE mn.ID_MOVIE = 589026;

-- 4. Person awards won for this movie.
SELECT p.PERSON_NAME, a.AWARD_NAME, pa.AWARD_YEAR
FROM T_WC_T2S_PERSON_AWARD pa
JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = pa.ID_PERSON
JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = pa.ID_AWARD
WHERE pa.ID_MOVIE_FOR = 589026;

-- 5. The text of the sections about awards (Markdown form), both languages.
SELECT s.LANG, s.TITLE, s.CONTENT_MD
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = s.ID_WIKIDATA
WHERE m.ID_MOVIE = 589026
  AND (s.TITLE LIKE '%ccolade%' OR s.TITLE LIKE '%ward%' OR s.TITLE LIKE '%istinction%' OR s.TITLE LIKE '%compense%' OR s.TITLE LIKE '%omination%')
ORDER BY s.LANG, s.DISPLAY_ORDER;

-- 6. Size of the section table, by language and item type.
SELECT LANG, ITEM_TYPE, COUNT(*) AS SECTIONS, COUNT(DISTINCT ID_WIKIDATA) AS PAGES
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0
GROUP BY LANG, ITEM_TYPE ORDER BY LANG, SECTIONS DESC;
