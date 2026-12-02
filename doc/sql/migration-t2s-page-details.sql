-- migration-t2s-page-details.sql. DDL: run by Philippe (voie 2).
--
-- Adds to five read-model tables the columns the movie, series, person, season and episode
-- pages of the web front show and the read-model did not hold, so that those pages can be
-- served from the read-model through the API, with no access to the T_WC_TMDB_* and
-- T_WC_OMDB_* tables:
--
--   T_WC_T2S_MOVIE    refresh dates of the credits, release dates and watch providers, the
--                     Wikipedia format line and its date, the social ids (Facebook,
--                     Instagram, X) and their refresh date, the OMDb awards summary and US
--                     box office.
--   T_WC_T2S_SERIE    the same refresh dates (credits, watch providers), social ids, and the
--                     critics scores and OMDb lines the movie table already carried or now
--                     carries (RT_SCORE, METACRITIC_SCORE, OMDB_AWARDS, OMDB_BOX_OFFICE_USD).
--   T_WC_T2S_PERSON   place of birth, credits refresh date, social ids (with TikTok and
--                     YouTube) and their refresh date.
--   T_WC_T2S_SEASON   credits refresh date.
--   T_WC_T2S_EPISODE  credits refresh date.
--
-- Same types as in the source tables. Process 76 of tmdb-movie-preprocess.py fills every
-- column that exists and ignores the others, so code and migration deploy in any order.
-- Fill at once after this migration, without waiting for the nightly run:
--   tmdb-movie-preprocess-page-details.sh
-- The same process creates and fills by itself its new tables (keywords, watch providers,
-- release dates, country and language names, translated season and episode titles): they
-- need no migration.
--
-- None of these columns is described to the text-to-SQL search, which keeps generating SQL
-- on the columns it knows.

ALTER TABLE T_WC_T2S_MOVIE
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN TIM_RELEASE_DATES_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN TIM_WATCH_PROVIDERS_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN WIKIPEDIA_FORMAT_LINE mediumtext DEFAULT NULL,
  ADD COLUMN DAT_WIKIPEDIA_FORMAT_LINE datetime DEFAULT NULL,
  ADD COLUMN FACEBOOK_ID varchar(100) DEFAULT NULL,
  ADD COLUMN INSTAGRAM_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TWITTER_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TIM_EXTERNAL_IDS datetime DEFAULT NULL,
  ADD COLUMN OMDB_AWARDS varchar(1000) DEFAULT NULL,
  ADD COLUMN OMDB_BOX_OFFICE_USD bigint(20) DEFAULT NULL;

ALTER TABLE T_WC_T2S_SERIE
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN TIM_WATCH_PROVIDERS_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN FACEBOOK_ID varchar(100) DEFAULT NULL,
  ADD COLUMN INSTAGRAM_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TWITTER_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TIM_EXTERNAL_IDS datetime DEFAULT NULL,
  ADD COLUMN RT_SCORE int(11) DEFAULT NULL,
  ADD COLUMN METACRITIC_SCORE int(11) DEFAULT NULL,
  ADD COLUMN OMDB_AWARDS varchar(1000) DEFAULT NULL,
  ADD COLUMN OMDB_BOX_OFFICE_USD bigint(20) DEFAULT NULL;

ALTER TABLE T_WC_T2S_PERSON
  ADD COLUMN PLACE_OF_BIRTH varchar(200) DEFAULT NULL,
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL,
  ADD COLUMN FACEBOOK_ID varchar(100) DEFAULT NULL,
  ADD COLUMN INSTAGRAM_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TWITTER_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TIKTOK_ID varchar(100) DEFAULT NULL,
  ADD COLUMN YOUTUBE_ID varchar(100) DEFAULT NULL,
  ADD COLUMN TIM_EXTERNAL_IDS datetime DEFAULT NULL;

ALTER TABLE T_WC_T2S_SEASON
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL;

ALTER TABLE T_WC_T2S_EPISODE
  ADD COLUMN TIM_CREDITS_COMPLETED datetime DEFAULT NULL;

SELECT TABLE_NAME, COUNT(*) AS COLUMNS_ADDED
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME IN ('T_WC_T2S_MOVIE', 'T_WC_T2S_SERIE', 'T_WC_T2S_PERSON', 'T_WC_T2S_SEASON', 'T_WC_T2S_EPISODE')
  AND COLUMN_NAME IN ('TIM_CREDITS_COMPLETED', 'TIM_RELEASE_DATES_COMPLETED', 'TIM_WATCH_PROVIDERS_COMPLETED',
                      'WIKIPEDIA_FORMAT_LINE', 'DAT_WIKIPEDIA_FORMAT_LINE', 'FACEBOOK_ID', 'INSTAGRAM_ID',
                      'TWITTER_ID', 'TIKTOK_ID', 'YOUTUBE_ID', 'TIM_EXTERNAL_IDS', 'OMDB_AWARDS',
                      'OMDB_BOX_OFFICE_USD', 'RT_SCORE', 'METACRITIC_SCORE', 'PLACE_OF_BIRTH')
GROUP BY TABLE_NAME
ORDER BY TABLE_NAME;
-- Expected: T_WC_T2S_EPISODE 1, T_WC_T2S_MOVIE 13 (the 11 added plus RT_SCORE and
-- METACRITIC_SCORE, which it already had), T_WC_T2S_PERSON 8, T_WC_T2S_SEASON 1,
-- T_WC_T2S_SERIE 10.
