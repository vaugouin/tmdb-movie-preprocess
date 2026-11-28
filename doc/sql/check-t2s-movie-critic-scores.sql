-- check-t2s-movie-critic-scores.sql (TMDB-MOVIE-PREPROCESS-076). Read-only, voie 1.
-- After a run of process 4: how many movies carry a Rotten Tomatoes score per source and a
-- Metacritic score, against what the two source tables hold. Expected on 2026-11-28 figures:
-- about 17,000 'omdb' and 9,000 'wikipedia' among the films read by the reception labelling
-- (OMDb also covers films the labelling did not read, so 'omdb' can be higher).

SELECT RT_SCORE_SOURCE, COUNT(*) AS MOVIES, MIN(RT_SCORE) AS MIN_RT, MAX(RT_SCORE) AS MAX_RT,
       ROUND(AVG(RT_SCORE), 1) AS AVG_RT
FROM T_WC_T2S_MOVIE
WHERE COALESCE(DELETED, 0) = 0
GROUP BY RT_SCORE_SOURCE
ORDER BY RT_SCORE_SOURCE;

SELECT SUM(METACRITIC_SCORE IS NOT NULL) AS WITH_METACRITIC,
       SUM(RT_SCORE IS NOT NULL AND RT_SCORE_SOURCE IS NULL) AS RT_WITHOUT_SOURCE,
       SUM(RT_SCORE IS NULL AND RT_SCORE_SOURCE IS NOT NULL) AS SOURCE_WITHOUT_RT
FROM T_WC_T2S_MOVIE
WHERE COALESCE(DELETED, 0) = 0;

-- Spot checks: the four reference titles of omdb-crawler, plus Oppenheimer.
SELECT ID_MOVIE, MOVIE_TITLE, RELEASE_YEAR, ID_IMDB, IMDB_RATING, RT_SCORE, RT_SCORE_SOURCE, METACRITIC_SCORE
FROM T_WC_T2S_MOVIE
WHERE ID_IMDB IN ('tt1375666', 'tt0111161', 'tt0120338', 'tt15398776')
ORDER BY ID_IMDB;
