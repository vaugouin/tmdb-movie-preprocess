-- ============================================================================
-- TMDB-MOVIE-PREPROCESS-079 : characters as a T2S entity, the tables
-- ============================================================================
--
-- DDL: route 2, run by Philippe.
--   cd ~/docker/tmdb-movie-preprocess
--   git pull
--   ~/docker/tools/runsqlvaugouindb.sh ~/docker/tmdb-movie-preprocess/doc/sql/migration-079-t2s-character.sql
-- Then structurevaugouindb.sh (z-structure) so that T2S-tables.sql follows.
--
-- WHAT IT DOES
-- T_WC_T2S_CHARACTER and its three link tables exist since 2025 and were never
-- filled: they were shaped for one row per TMDb cast string (unique key on
-- CAST_CHARACTER_KEY), and no process writes them. This file reshapes them in
-- place for the entity agreed on 2026-12-12, and adds two tables:
--
--   T_WC_T2S_CHARACTER            one character. Its identity is CHARACTER_UID:
--                                 'wd:<Q-id>' for a Wikidata character (the main
--                                 item when several items are versions of one
--                                 character), later 'tmdb:<collection>:<name key>'
--                                 for a character TMDb repeats inside a collection
--                                 and Wikidata does not know.
--   T_WC_T2S_CHARACTER_ITEM       every Wikidata item folded into a character
--                                 ("The Joker" of The Dark Knight is its own item).
--   T_WC_T2S_CHARACTER_ALIAS      every name of a character, English and French:
--                                 labels, Wikidata aliases, labels of the folded
--                                 versions, TMDb spellings. IS_RESOLVABLE says
--                                 whether a question naming it may be answered by
--                                 the entity ("Batman": yes; "Philippe", borne by
--                                 hundreds of unrelated credits: no).
--   T_WC_T2S_MOVIE_CHARACTER      the fact everything derives from: a work, a
--   T_WC_T2S_SERIE_CHARACTER      character, the person who plays it (0 when no
--                                 actor is known), and where the link comes from.
--   T_WC_T2S_PERSON_CHARACTER     derived: one row per actor and character.
--
-- Every statement is idempotent (IF EXISTS / IF NOT EXISTS): the file can be run
-- twice. Process 82 of tmdb-movie-preprocess rebuilds the six tables in _BUILD
-- copies swapped by one RENAME, so nothing here needs data.
--
-- The four tables are expected empty. The counts below are printed first; a
-- non-zero count is not an error for the ALTERs (the removed columns are the
-- cast-string key of the old shape), but it would be a surprise to report.
-- ============================================================================

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

SELECT 'before' AS WHEN_READ,
       (SELECT COUNT(*) FROM T_WC_T2S_CHARACTER) AS CHARACTERS,
       (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_CHARACTER) AS MOVIE_LINKS,
       (SELECT COUNT(*) FROM T_WC_T2S_SERIE_CHARACTER) AS SERIE_LINKS,
       (SELECT COUNT(*) FROM T_WC_T2S_PERSON_CHARACTER) AS PERSON_LINKS;

-- ---------------------------------------------------------------------------
-- 1. T_WC_T2S_CHARACTER
-- ---------------------------------------------------------------------------
-- The cast-string identity goes: the generated norm, the byte-exact key, the
-- string itself. Dropping a column drops the indexes that hold only that column.
ALTER TABLE T_WC_T2S_CHARACTER
  DROP INDEX IF EXISTS ft_cast_character_norm,
  DROP INDEX IF EXISTS uq_t2s_character_cast_character_key,
  DROP INDEX IF EXISTS IDX_T2S_CAST_CHARACTER_KEY,
  DROP INDEX IF EXISTS IDX_T2S_CAST_CHARACTER_NORM,
  DROP INDEX IF EXISTS CAST_CHARACTER;

ALTER TABLE T_WC_T2S_CHARACTER
  DROP COLUMN IF EXISTS CAST_CHARACTER_NORM,
  DROP COLUMN IF EXISTS CAST_CHARACTER_KEY,
  DROP COLUMN IF EXISTS CAST_CHARACTER;

ALTER TABLE T_WC_T2S_CHARACTER
  ADD COLUMN IF NOT EXISTS CHARACTER_UID varchar(120) DEFAULT NULL
      COMMENT 'Identity that never changes: wd:<Q-id of the main Wikidata item>, or tmdb:<ID_T2S_COLLECTION>:<name key>' AFTER ID_CHARACTER,
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME varchar(250) DEFAULT NULL
      COMMENT 'English name: Wikidata label, else the multilingual or French label' AFTER CHARACTER_UID,
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME_FR varchar(250) DEFAULT NULL
      COMMENT 'French name: Wikidata French label, else CHARACTER_NAME' AFTER CHARACTER_NAME,
  ADD COLUMN IF NOT EXISTS OVERVIEW mediumtext DEFAULT NULL
      COMMENT 'Wikidata English description' AFTER WIKIDATA_NAME,
  ADD COLUMN IF NOT EXISTS OVERVIEW_FR mediumtext DEFAULT NULL
      COMMENT 'Wikidata French description' AFTER OVERVIEW,
  ADD COLUMN IF NOT EXISTS CHARACTER_SOURCE varchar(20) DEFAULT NULL
      COMMENT 'wikidata: a Wikidata item. tmdb: a name TMDb repeats inside a collection' AFTER OVERVIEW_FR,
  ADD COLUMN IF NOT EXISTS IS_REAL_PERSON tinyint(1) NOT NULL DEFAULT 0
      COMMENT '1 when the character is a real person portrayed (Napoleon, Charlotte Corday)' AFTER CHARACTER_SOURCE,
  ADD COLUMN IF NOT EXISTS ID_PERSON int(11) DEFAULT NULL
      COMMENT 'The T2S person portrayed, when IS_REAL_PERSON = 1 and the person is in T_WC_T2S_PERSON' AFTER IS_REAL_PERSON,
  ADD COLUMN IF NOT EXISTS ID_T2S_COLLECTION int(11) DEFAULT NULL
      COMMENT 'Scope of a tmdb character: the collection inside which the name is one character' AFTER ID_PERSON,
  ADD COLUMN IF NOT EXISTS ITEM_COUNT int(11) DEFAULT NULL
      COMMENT 'Number of Wikidata items folded into this character' AFTER PERSON_COUNT,
  ADD COLUMN IF NOT EXISTS IS_RESOLVABLE tinyint(1) NOT NULL DEFAULT 0
      COMMENT '1 when at least one name of the character resolves (T_WC_T2S_CHARACTER_ALIAS.IS_RESOLVABLE): the characters a question may be answered by, and the only ones embedded' AFTER ITEM_COUNT,
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME_NORM varchar(255)
      GENERATED ALWAYS AS (lcase(regexp_replace(regexp_replace(`CHARACTER_NAME`,'[^[:alnum:] ]',' '),' +',' '))) STORED,
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME_KEY varchar(255)
      GENERATED ALWAYS AS (replace(`CHARACTER_NAME_NORM`,' ','')) STORED;

ALTER TABLE T_WC_T2S_CHARACTER
  DROP INDEX IF EXISTS ID_WIKIDATA,
  ADD UNIQUE KEY IF NOT EXISTS UK_T2S_CHARACTER_UID (CHARACTER_UID),
  ADD UNIQUE KEY IF NOT EXISTS UK_T2S_CHARACTER_ID_WIKIDATA (ID_WIKIDATA),
  ADD KEY IF NOT EXISTS CHARACTER_NAME (CHARACTER_NAME),
  ADD KEY IF NOT EXISTS CHARACTER_NAME_FR (CHARACTER_NAME_FR),
  ADD KEY IF NOT EXISTS CHARACTER_SOURCE (CHARACTER_SOURCE),
  ADD KEY IF NOT EXISTS IS_REAL_PERSON (IS_REAL_PERSON),
  ADD KEY IF NOT EXISTS IS_RESOLVABLE (IS_RESOLVABLE),
  ADD KEY IF NOT EXISTS ID_PERSON (ID_PERSON),
  ADD KEY IF NOT EXISTS ID_T2S_COLLECTION (ID_T2S_COLLECTION),
  ADD KEY IF NOT EXISTS IDX_T2S_CHARACTER_NAME_NORM (CHARACTER_NAME_NORM),
  ADD KEY IF NOT EXISTS IDX_T2S_CHARACTER_NAME_KEY (CHARACTER_NAME_KEY),
  ADD FULLTEXT KEY IF NOT EXISTS ft_character_name_norm (CHARACTER_NAME_NORM);

-- ---------------------------------------------------------------------------
-- 2. The work links: the person who plays the character, and the source.
-- ---------------------------------------------------------------------------
ALTER TABLE T_WC_T2S_MOVIE_CHARACTER
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME varchar(250) DEFAULT NULL
      COMMENT 'English name of the character, copied from T_WC_T2S_CHARACTER so that a query filters on the name without a join' AFTER ID_CHARACTER,
  ADD COLUMN IF NOT EXISTS ID_PERSON int(11) NOT NULL DEFAULT 0
      COMMENT 'T2S person who plays the character in this movie, 0 when no actor is known' AFTER CHARACTER_NAME,
  ADD COLUMN IF NOT EXISTS LINK_SOURCE varchar(20) NOT NULL DEFAULT 'role'
      COMMENT 'role: Wikidata names work, actor and character. credit: Wikidata names the work, the actor comes from the TMDb credit. spelling: TMDb credit under a spelling proper to the character. work: Wikidata names the work, no actor found' AFTER ID_PERSON,
  ADD COLUMN IF NOT EXISTS IS_VOICE tinyint(1) NOT NULL DEFAULT 0
      COMMENT '1 for a voice role (Wikidata voice actor, or a TMDb credit marked voice)' AFTER LINK_SOURCE,
  ADD COLUMN IF NOT EXISTS CAST_CHARACTER varchar(600) DEFAULT NULL
      COMMENT 'The TMDb credit string of that person in that movie, when there is one' AFTER IS_VOICE,
  ADD UNIQUE KEY IF NOT EXISTS UK_T2S_MOVIE_CHARACTER (ID_MOVIE, ID_CHARACTER, ID_PERSON),
  ADD KEY IF NOT EXISTS IDX_T2S_MOVIE_CHARACTER_CHARACTER (ID_CHARACTER, DELETED, ID_MOVIE),
  ADD KEY IF NOT EXISTS IDX_T2S_MOVIE_CHARACTER_NAME (CHARACTER_NAME, ID_MOVIE),
  ADD KEY IF NOT EXISTS IDX_T2S_MOVIE_CHARACTER_PERSON (ID_PERSON, ID_CHARACTER),
  ADD KEY IF NOT EXISTS LINK_SOURCE (LINK_SOURCE);

ALTER TABLE T_WC_T2S_SERIE_CHARACTER
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME varchar(250) DEFAULT NULL
      COMMENT 'English name of the character, copied from T_WC_T2S_CHARACTER so that a query filters on the name without a join' AFTER ID_CHARACTER,
  ADD COLUMN IF NOT EXISTS ID_PERSON int(11) NOT NULL DEFAULT 0
      COMMENT 'T2S person who plays the character in this series, 0 when no actor is known' AFTER CHARACTER_NAME,
  ADD COLUMN IF NOT EXISTS LINK_SOURCE varchar(20) NOT NULL DEFAULT 'role'
      COMMENT 'role: Wikidata names work, actor and character. credit: Wikidata names the work, the actor comes from the TMDb credit. spelling: TMDb credit under a spelling proper to the character. work: Wikidata names the work, no actor found' AFTER ID_PERSON,
  ADD COLUMN IF NOT EXISTS IS_VOICE tinyint(1) NOT NULL DEFAULT 0
      COMMENT '1 for a voice role (Wikidata voice actor, or a TMDb credit marked voice)' AFTER LINK_SOURCE,
  ADD COLUMN IF NOT EXISTS CAST_CHARACTER varchar(600) DEFAULT NULL
      COMMENT 'The TMDb credit string of that person in that series, when there is one' AFTER IS_VOICE,
  ADD UNIQUE KEY IF NOT EXISTS UK_T2S_SERIE_CHARACTER (ID_SERIE, ID_CHARACTER, ID_PERSON),
  ADD KEY IF NOT EXISTS IDX_T2S_SERIE_CHARACTER_CHARACTER (ID_CHARACTER, DELETED, ID_SERIE),
  ADD KEY IF NOT EXISTS IDX_T2S_SERIE_CHARACTER_NAME (CHARACTER_NAME, ID_SERIE),
  ADD KEY IF NOT EXISTS IDX_T2S_SERIE_CHARACTER_PERSON (ID_PERSON, ID_CHARACTER),
  ADD KEY IF NOT EXISTS LINK_SOURCE (LINK_SOURCE);

-- ---------------------------------------------------------------------------
-- 3. The actor link, derived from the two work links.
-- ---------------------------------------------------------------------------
ALTER TABLE T_WC_T2S_PERSON_CHARACTER
  ADD COLUMN IF NOT EXISTS CHARACTER_NAME varchar(250) DEFAULT NULL
      COMMENT 'English name of the character, copied from T_WC_T2S_CHARACTER so that a query filters on the name without a join' AFTER ID_CHARACTER,
  ADD COLUMN IF NOT EXISTS MOVIE_COUNT int(11) NOT NULL DEFAULT 0
      COMMENT 'Movies in which the person plays the character' AFTER CHARACTER_NAME,
  ADD COLUMN IF NOT EXISTS SERIE_COUNT int(11) NOT NULL DEFAULT 0
      COMMENT 'Series in which the person plays the character' AFTER MOVIE_COUNT,
  ADD COLUMN IF NOT EXISTS FIRST_YEAR int(11) DEFAULT NULL
      COMMENT 'Year of the first work (release, or first air date of a series)' AFTER SERIE_COUNT,
  ADD COLUMN IF NOT EXISTS LAST_YEAR int(11) DEFAULT NULL
      COMMENT 'Year of the last work' AFTER FIRST_YEAR,
  ADD COLUMN IF NOT EXISTS IS_VOICE_ONLY tinyint(1) NOT NULL DEFAULT 0
      COMMENT '1 when every role of the person as this character is a voice role' AFTER LAST_YEAR,
  ADD UNIQUE KEY IF NOT EXISTS UK_T2S_PERSON_CHARACTER (ID_PERSON, ID_CHARACTER),
  ADD KEY IF NOT EXISTS IDX_T2S_PERSON_CHARACTER_CHARACTER (ID_CHARACTER, DELETED, ID_PERSON),
  ADD KEY IF NOT EXISTS IDX_T2S_PERSON_CHARACTER_NAME (CHARACTER_NAME, ID_PERSON);

-- ---------------------------------------------------------------------------
-- 4. The Wikidata items of a character.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS T_WC_T2S_CHARACTER_ITEM (
  ID_ROW int(11) NOT NULL AUTO_INCREMENT,
  ID_CHARACTER int(11) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL COMMENT 'A Wikidata item that is this character: the main item or a version folded into it',
  IS_MAIN tinyint(1) NOT NULL DEFAULT 0 COMMENT '1 for the item whose Q-id is the identity of the character',
  ITEM_NAME varchar(250) DEFAULT NULL COMMENT 'English label of the item',
  WORK_COUNT int(11) DEFAULT NULL COMMENT 'T2S works Wikidata ties to this item',
  DELETED int(5) DEFAULT NULL,
  DAT_CREAT date DEFAULT NULL,
  TIM_UPDATED datetime DEFAULT NULL,
  PRIMARY KEY (ID_ROW),
  UNIQUE KEY UK_T2S_CHARACTER_ITEM (ID_WIKIDATA),
  KEY ID_CHARACTER (ID_CHARACTER),
  KEY DELETED (DELETED)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- 5. The names of a character.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS T_WC_T2S_CHARACTER_ALIAS (
  ID_ROW int(11) NOT NULL AUTO_INCREMENT,
  ID_CHARACTER int(11) NOT NULL,
  ALIAS_NAME varchar(250) NOT NULL COMMENT 'A name of the character',
  ALIAS_LANGUAGE varchar(5) NOT NULL DEFAULT 'en' COMMENT 'en, fr, or xx for a TMDb spelling, which carries no language',
  ALIAS_SOURCE varchar(20) NOT NULL DEFAULT 'label' COMMENT 'label: Wikidata label of the main item. alias: Wikidata alias. version: label of a folded item. tmdb: spelling of a TMDb credit of the character',
  CREDIT_WORK_COUNT int(11) NOT NULL DEFAULT 0 COMMENT 'T2S works with a cast credit spelled exactly so, whoever the character',
  LINKED_WORK_COUNT int(11) NOT NULL DEFAULT 0 COMMENT 'Of those works, the ones where the credit spelled so is a link of this character',
  IS_RESOLVABLE tinyint(1) NOT NULL DEFAULT 0 COMMENT '1 when a question naming this alias may be answered by the character: no better-known character bears it, and the character has enough works against the unrelated credits spelled so',
  CHARACTER_WORK_COUNT int(11) NOT NULL DEFAULT 0 COMMENT 'Works of the character, copied here so that the names of the best-known character come first among candidates',
  DELETED int(5) DEFAULT NULL,
  DAT_CREAT date DEFAULT NULL,
  TIM_UPDATED datetime DEFAULT NULL,
  ALIAS_NAME_NORM varchar(255) GENERATED ALWAYS AS (lcase(regexp_replace(regexp_replace(`ALIAS_NAME`,'[^[:alnum:] ]',' '),' +',' '))) STORED,
  ALIAS_NAME_KEY varchar(255) GENERATED ALWAYS AS (replace(`ALIAS_NAME_NORM`,' ','')) STORED,
  RESOLVE_NAME_NORM varchar(255) GENERATED ALWAYS AS (case when `IS_RESOLVABLE` = 1 then lcase(regexp_replace(regexp_replace(`ALIAS_NAME`,'[^[:alnum:] ]',' '),' +',' ')) end) STORED COMMENT 'The normalised name when the alias resolves, NULL otherwise: the column a name lexicon is built on, so that it holds the resolvable names and no other',
  RESOLVE_NAME_KEY varchar(255) GENERATED ALWAYS AS (replace(`RESOLVE_NAME_NORM`,' ','')) STORED,
  PRIMARY KEY (ID_ROW),
  UNIQUE KEY UK_T2S_CHARACTER_ALIAS (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE),
  KEY ALIAS_NAME (ALIAS_NAME),
  KEY IS_RESOLVABLE (IS_RESOLVABLE, DELETED),
  KEY IDX_T2S_CHARACTER_ALIAS_NORM (ALIAS_NAME_NORM),
  KEY IDX_T2S_CHARACTER_ALIAS_KEY (ALIAS_NAME_KEY),
  KEY IDX_T2S_CHARACTER_RESOLVE_NORM (RESOLVE_NAME_NORM),
  KEY IDX_T2S_CHARACTER_RESOLVE_KEY (RESOLVE_NAME_KEY),
  KEY ID_CHARACTER (ID_CHARACTER),
  KEY DELETED (DELETED),
  FULLTEXT KEY ft_character_alias_norm (ALIAS_NAME_NORM),
  FULLTEXT KEY ft_character_resolve_norm (RESOLVE_NAME_NORM)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- Checks
-- ---------------------------------------------------------------------------
SELECT TABLE_NAME, COUNT(*) AS COLUMNS_NOW
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME IN ('T_WC_T2S_CHARACTER', 'T_WC_T2S_MOVIE_CHARACTER', 'T_WC_T2S_SERIE_CHARACTER',
                     'T_WC_T2S_PERSON_CHARACTER', 'T_WC_T2S_CHARACTER_ITEM', 'T_WC_T2S_CHARACTER_ALIAS')
GROUP BY TABLE_NAME ORDER BY TABLE_NAME;

-- Expected 0: the cast-string columns are gone.
SELECT COUNT(*) AS OLD_CAST_COLUMNS_LEFT
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'T_WC_T2S_CHARACTER' AND COLUMN_NAME LIKE 'CAST_CHARACTER%';

-- Expected 7 rows: the unique keys the builder relies on.
SELECT TABLE_NAME, INDEX_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) AS COLUMNS_OF_KEY
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = DATABASE() AND NON_UNIQUE = 0 AND INDEX_NAME LIKE 'UK_T2S_%CHARACTER%'
GROUP BY TABLE_NAME, INDEX_NAME ORDER BY TABLE_NAME, INDEX_NAME;
