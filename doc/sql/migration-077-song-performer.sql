-- migration-077-song-performer.sql (TMDB-MOVIE-PREPROCESS-077). DDL, route 2 (Philippe), once,
-- before the first run of process 77 (T2S_SONG). Rerunnable: every statement is IF NOT EXISTS.
-- Afterwards: structurevaugouindb.sh (z-structure), and if DB_GENERATED_USER is set on an API
-- instance, SELECT on T_WC_T2S_SONG_PERFORMER for that user.
--
-- What it adds:
--   T_WC_T2S_SONG.PERFORMER_NAME      the performers of the song (Wikidata P175), English labels
--                                     joined with ' & ', for display and simple filters
--   T_WC_T2S_SONG_PERFORMER           one row per song and performer (P175 target): its Q-id, its
--                                     English and French labels, and ID_PERSON when the performer is
--                                     a person of T_WC_T2S_PERSON (a band stays a Q-id and a label)
--   T_WC_T2S_MOVIE_SONG and
--   T_WC_T2S_SERIE_SONG .USAGE_CODE   how the work uses the song (theme, end_credits, featured...),
--                                     from the Wikipedia rows Claude read (source llm)
--                     .PAGE_PERFORMER who performs it in the work, as the page writes it (a cover:
--                                     "Hallelujah" by Jeff Buckley in a film, Leonard Cohen on the item)
-- SONG_KIND also takes 'work' since process 77: a musical work or composition that is neither a
-- song nor a single on Wikidata (carols, hymns, anthems, standards and classical pieces: most of
-- them carry P31 Q105543609 "musical work/composition" and nothing else).
-- The process does not run without this migration: it says so in strtmdbmoviepreprocesssongskipped.

ALTER TABLE T_WC_T2S_SONG
  ADD COLUMN IF NOT EXISTS `PERFORMER_NAME` varchar(500) DEFAULT NULL COMMENT 'P175 performers, English labels joined with '' & ''' AFTER `RELEASE_YEAR`,
  MODIFY COLUMN `SONG_KIND` varchar(10) DEFAULT NULL COMMENT 'song, single or work (musical work or composition); single wins, then song';

CREATE TABLE IF NOT EXISTS `T_WC_T2S_SONG_PERFORMER` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_SONG` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_SONG.ID_SONG',
  `SONG_ID_WIKIDATA` varchar(20) NOT NULL,
  `PERFORMER_ID_WIKIDATA` varchar(20) NOT NULL COMMENT 'target of the P175 statement',
  `PERFORMER_NAME` varchar(500) DEFAULT NULL COMMENT 'English label, else the French one',
  `PERFORMER_NAME_FR` varchar(500) DEFAULT NULL,
  `ID_PERSON` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_PERSON.ID_PERSON when the performer is a person we hold',
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_SONG_PERFORMER` (`SONG_ID_WIKIDATA`, `PERFORMER_ID_WIKIDATA`),
  KEY `ID_SONG` (`ID_SONG`),
  KEY `PERFORMER_ID_WIKIDATA` (`PERFORMER_ID_WIKIDATA`),
  KEY `ID_PERSON` (`ID_PERSON`),
  KEY `PERFORMER_NAME` (`PERFORMER_NAME`(191))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE T_WC_T2S_MOVIE_SONG
  ADD COLUMN IF NOT EXISTS `USAGE_CODE` varchar(30) DEFAULT NULL COMMENT 'theme, original, end_credits, performed_on_screen, featured, soundtrack_album (source llm)' AFTER `LANG`,
  ADD COLUMN IF NOT EXISTS `PAGE_PERFORMER` varchar(300) DEFAULT NULL COMMENT 'who performs it in the work, as the Wikipedia page writes it' AFTER `USAGE_CODE`;
ALTER TABLE T_WC_T2S_SERIE_SONG
  ADD COLUMN IF NOT EXISTS `USAGE_CODE` varchar(30) DEFAULT NULL COMMENT 'theme, original, end_credits, performed_on_screen, featured, soundtrack_album (source llm)' AFTER `LANG`,
  ADD COLUMN IF NOT EXISTS `PAGE_PERFORMER` varchar(300) DEFAULT NULL COMMENT 'who performs it in the work, as the Wikipedia page writes it' AFTER `USAGE_CODE`;

-- Check.
SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE()
  AND ((TABLE_NAME = 'T_WC_T2S_SONG' AND COLUMN_NAME = 'PERFORMER_NAME')
    OR (TABLE_NAME IN ('T_WC_T2S_MOVIE_SONG', 'T_WC_T2S_SERIE_SONG') AND COLUMN_NAME IN ('USAGE_CODE', 'PAGE_PERFORMER'))
    OR (TABLE_NAME = 'T_WC_T2S_SONG_PERFORMER' AND COLUMN_NAME = 'PERFORMER_ID_WIKIDATA'))
ORDER BY TABLE_NAME, COLUMN_NAME;
