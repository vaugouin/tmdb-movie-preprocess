-- TMDB-MOVIE-PREPROCESS-079, model step: the table of the verdicts Claude gives on characters.
--
-- Process 83 (tmdb_preprocess_character_judge.py) asks two kinds of questions through the
-- Message Batches API, and keeps one row per question and model here:
--   fold    a Wikidata item that process 82 folded into a character it is not the main item
--           of: is it the same character in another version, or a different one? (Jamie
--           Moriarty of Elementary, also its Irene Adler, folded into Professor Moriarty;
--           Brainiac 5 into Brainiac.) 683 items on 2026-12-14.
--   spread  a cast credit spelled as a resolvable name of a character, in a work the
--           character has no link to: is it this character? ("Napoléon Ier" in Kolberg is
--           Napoleon; "Bonaparte" in The Expendables 3 is not.) 25,320 questions on 2026-12-14.
-- Claude Haiku 5.5 answers every question; Claude Opus 5.5 answers a sample, to measure the
-- agreement before process 82 applies a kind of verdict.
--
-- A batch takes up to 24 hours: a row is written STATUS 'pending' when its question is sent,
-- and the next night collects it ('done', or 'error' to ask again). The custom_id of a
-- request is 'v' followed by ID_ROW.
--
-- ROUTING: DDL, route 2 (Philippe):
--   cd ~/docker/tmdb-movie-preprocess
--   git pull
--   ~/docker/tools/runsqlvaugouindb.sh ~/docker/tmdb-movie-preprocess/doc/sql/migration-079-character-verdict.sql
-- Idempotent. Process 83 skips itself, and process 82 applies nothing, while the table is missing.

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS T_WC_T2S_CHARACTER_VERDICT (
  ID_ROW int(11) NOT NULL AUTO_INCREMENT,
  VERDICT_KIND varchar(10) NOT NULL COMMENT 'fold: is a folded item the same character as the main item. spread: is a credit spelled as a name of the character this character',
  SUBJECT_KEY varchar(400) NOT NULL COMMENT 'fold: <item>><main item>. spread: <CHARACTER_UID>|<movie or serie>|<work id>|<credit key>',
  MODEL varchar(40) NOT NULL COMMENT 'The model that answered: claude-haiku-5-5 for every question, claude-opus-5-5 for the sample that measures agreement',
  CHARACTER_UID varchar(120) DEFAULT NULL COMMENT 'The character asked about (its identity, stable from one night to the next)',
  ID_WIKIDATA varchar(50) DEFAULT NULL COMMENT 'fold: the folded item',
  ID_WIKIDATA_MAIN varchar(50) DEFAULT NULL COMMENT 'fold: the main item it was folded into',
  KIND varchar(5) DEFAULT NULL COMMENT 'spread: movie or serie',
  ID_WORK int(11) DEFAULT NULL COMMENT 'spread: ID_MOVIE or ID_SERIE',
  CAST_KEY varchar(255) DEFAULT NULL COMMENT 'spread: the key of the credit spelling (CAST_CHARACTER_KEY of the cast credits)',
  QUESTION_HASH char(64) NOT NULL COMMENT 'SHA-256 of the prompt version and the facts asked about: a change sends the question again',
  PROMPT_VERSION varchar(20) NOT NULL,
  STATUS varchar(10) NOT NULL DEFAULT 'pending' COMMENT 'pending (sent or to send), done, error (asked again next night)',
  ID_BATCH varchar(100) DEFAULT NULL COMMENT 'The Message Batch the question went in, NULL when not sent yet',
  VERDICT varchar(20) DEFAULT NULL COMMENT 'fold: same, different, unsure. spread: yes, no, unsure',
  REASON varchar(500) DEFAULT NULL COMMENT 'One sentence from the model, or the error',
  INPUT_TOKENS int(11) DEFAULT NULL,
  OUTPUT_TOKENS int(11) DEFAULT NULL,
  DELETED int(5) DEFAULT NULL,
  DAT_CREAT date DEFAULT NULL,
  TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW),
  UNIQUE KEY UK_T2S_CHARACTER_VERDICT (VERDICT_KIND, SUBJECT_KEY, MODEL),
  KEY IDX_VERDICT_STATUS (STATUS, ID_BATCH),
  KEY IDX_VERDICT_FOLD (VERDICT_KIND, ID_WIKIDATA, ID_WIKIDATA_MAIN),
  KEY IDX_VERDICT_CHARACTER (CHARACTER_UID),
  KEY IDX_VERDICT_WORK (KIND, ID_WORK)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Check: the table and its columns.
SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'T_WC_T2S_CHARACTER_VERDICT'
ORDER BY ORDINAL_POSITION;
