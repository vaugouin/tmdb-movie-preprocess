#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Writes the dry run of the screenplay carry (LLM-TASKS-015), a read-only .sql.

    uv run --no-project python test-llm-tasks-015-screenplay-carry.py

No database, no network: it only writes doc/sql/test-llm-tasks-015-screenplay-carry.sql, which
is then run against the live database (temporary tables and SELECTs, nothing else).

The file plays, on temporary copies of T_WC_T2S_MOVIE_TOPIC, T_WC_T2S_TOPIC and
T_WC_T2S_MOVIE_LOCATION, the very statements the pipeline runs: the two ALTER of
doc/sql/migration-llm-tasks-015-link-source.sql, the steps of process 79
(f_screenplaytopicsteps) and the INSERT of step 3c-bis of process 72
(f_screenplaylocationsql), with only the table names replaced. It then checks what the code
promises: no pair held twice, ranks 1 to n in every topic that changed, MOVIE_COUNT equal to
the links, a second pass that changes nothing, and a link the facts do not give removed by
the next pass.

The file gives the same proof before and after the migration and the first carry: each junction
is copied whole, the ALTER adds SOURCE only if the copy lacks it, and the screenplay rows the
live junction may already hold are deleted from the copy, so the carry is always played from
nothing. (A copy that kept them would find nothing to insert and prove nothing.)

Run this again, and the .sql through the database, after any change to those two functions.
The modules the helpers file imports and this machine may not have are replaced by empty ones.
"""
import os
import sys
import types

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
for name in ("pymysql", "pymysql.cursors", "requests", "pandas", "psutil", "citizenphil"):
    try:
        __import__(name)
    except Exception:
        sys.modules[name] = types.ModuleType(name)
import tmdb_preprocess_helpers as h  # noqa: E402

MIGRATION = os.path.join(ROOT, "doc", "sql", "migration-llm-tasks-015-link-source.sql")
OUT = os.path.join(ROOT, "doc", "sql", "test-llm-tasks-015-screenplay-carry.sql")
NOW = "2026-12-12 12:00:00"  # fixed, the file must not change from one writing to the next
LINK, TOPIC, PLACE_LINK = "TMP_DRY_MOVIE_TOPIC", "TMP_DRY_TOPIC", "TMP_DRY_MOVIE_LOCATION"
JFK = 820  # TMDb id of JFK (1991): government cover-up, government conspiracy and criminal trial are read in its screenplay


def alter(table, copy):
    """The ALTER of the migration for one table, pointed at its temporary copy."""
    ddl = open(MIGRATION, encoding="utf-8").read()
    start = ddl.index(f"ALTER TABLE {table}\n")
    return ddl[start:ddl.index(";", start) + 1].replace(f"ALTER TABLE {table}", f"ALTER TABLE {copy}")


def topic_pass(label):
    """The steps of process 79 on the copies, each counted step followed by its row count."""
    lines = [f"-- {label}"]
    for key, step, sql in h.f_screenplaytopicsteps(NOW, LINK, TOPIC):
        lines.append(sql + ";")
        if key:
            lines.append(f"SELECT '{label}' AS PASS, '{step}' AS STEP, ROW_COUNT() AS ROWS_AFFECTED;")
    return "\n".join(lines) + "\n"


CHECKS = f"""SELECT SOURCE, COUNT(*) AS LINKS, COUNT(DISTINCT ID_MOVIE) AS MOVIES, COUNT(DISTINCT ID_TOPIC) AS TOPICS
  FROM {LINK} GROUP BY SOURCE;
-- Expected 0: a screenplay link never doubles a link the movie has.
SELECT COUNT(*) AS PAIRS_HELD_TWICE_WITH_A_SCREENPLAY_ROW FROM (
  SELECT ID_MOVIE, ID_TOPIC FROM {LINK} GROUP BY ID_MOVIE, ID_TOPIC
  HAVING COUNT(*) > 1 AND SUM(SOURCE = '{h.STR_SCREENPLAY_SOURCE}') > 0) d;
-- Expected 0 and 0: in a topic that changed, DISPLAY_ORDER runs from 1 to the number of links,
-- and MOVIE_COUNT is that number.
SELECT COUNT(*) AS TOPICS_THAT_CHANGED, COALESCE(SUM(x.N <> x.MX OR x.N <> x.DN), 0) AS TOPICS_WITH_A_BROKEN_RANK
  FROM (SELECT mt.ID_TOPIC, COUNT(*) AS N, MAX(mt.DISPLAY_ORDER) AS MX, COUNT(DISTINCT mt.DISPLAY_ORDER) AS DN
          FROM {LINK} mt INNER JOIN tmp_screenplay_touched tt ON tt.ID_TOPIC = mt.ID_TOPIC GROUP BY mt.ID_TOPIC) x;
SELECT COALESCE(SUM(t.MOVIE_COUNT <> c.C), 0) AS TOPICS_WITH_A_WRONG_MOVIE_COUNT
  FROM {TOPIC} t INNER JOIN tmp_screenplay_count c ON c.ID_TOPIC = t.ID_TOPIC;
"""

with open(OUT, "w", encoding="utf-8", newline="\n") as out:
    out.write(f"""-- LLM-TASKS-015: dry run of the carry of the screenplay facts into T2S, before the migration
-- and the code are deployed. Written by test-llm-tasks-015-screenplay-carry.py, do not edit.
-- Read-only for the database: temporary tables and SELECTs.
-- It plays on temporary copies the two ALTER of migration-llm-tasks-015-link-source.sql, the
-- statements of process 79 (themes of confidence high into the movie-topic junction) and the
-- INSERT of step 3c-bis of process 72 (main settings into the movie-place junction, as
-- narrative places), exactly as the pipeline runs them, table names apart.
-- Valid before and after the migration and the first carry: the screenplay rows already live
-- are left out of the copies, so the carry is always played from nothing.

-- ===== A. Themes: process 79 =====
CREATE TEMPORARY TABLE {TOPIC} LIKE T_WC_T2S_TOPIC;
INSERT INTO {TOPIC} SELECT * FROM T_WC_T2S_TOPIC;
CREATE TEMPORARY TABLE {LINK} LIKE T_WC_T2S_MOVIE_TOPIC;
INSERT INTO {LINK} SELECT * FROM T_WC_T2S_MOVIE_TOPIC;
{alter("T_WC_T2S_MOVIE_TOPIC", LINK)}
-- The screenplay links the live junction already holds (none before the first carry) leave the
-- copy: the carry below is played from nothing.
DELETE FROM {LINK} WHERE SOURCE = '{h.STR_SCREENPLAY_SOURCE}';
SELECT ROW_COUNT() AS SCREENPLAY_LINKS_ALREADY_LIVE_LEFT_OUT_OF_THE_COPY;
SELECT COUNT(*) AS LINKS_BEFORE, COUNT(DISTINCT ID_TOPIC) AS TOPICS_BEFORE FROM {LINK};
SELECT t.TOPIC_NAME, COUNT(mt.ID_ROW) AS MOVIES_BEFORE, COALESCE(SUM(mt.ID_MOVIE = {JFK}), 0) AS JFK_AMONG_THEM
  FROM {TOPIC} t LEFT JOIN {LINK} mt ON mt.ID_TOPIC = t.ID_TOPIC
 WHERE t.TOPIC_NAME IN ('government cover-up', 'government conspiracy', 'criminal trial') AND t.TOPIC_SOURCE = 'keyword'
 GROUP BY t.TOPIC_NAME;

{topic_pass("first pass")}
{CHECKS}
SELECT t.TOPIC_NAME, COUNT(mt.ID_ROW) AS MOVIES_AFTER, t.MOVIE_COUNT, COALESCE(SUM(mt.ID_MOVIE = {JFK}), 0) AS JFK_AMONG_THEM
  FROM {TOPIC} t LEFT JOIN {LINK} mt ON mt.ID_TOPIC = t.ID_TOPIC
 WHERE t.TOPIC_NAME IN ('government cover-up', 'government conspiracy', 'criminal trial') AND t.TOPIC_SOURCE = 'keyword'
 GROUP BY t.TOPIC_NAME, t.MOVIE_COUNT;
SELECT t.TOPIC_NAME, mt.SOURCE, mt.DISPLAY_ORDER, t.MOVIE_COUNT
  FROM {LINK} mt INNER JOIN {TOPIC} t ON t.ID_TOPIC = mt.ID_TOPIC
 WHERE mt.ID_MOVIE = {JFK} AND mt.SOURCE = '{h.STR_SCREENPLAY_SOURCE}' ORDER BY t.TOPIC_NAME;

-- Expected on the second pass: the same links given by the facts, and 0 everywhere else.
{topic_pass("second pass, nothing to do")}
-- A screenplay link the facts do not give (JFK on the first keyword topic it does not have),
-- with the topic's count raised by one: the next pass must delete the link (1 row), find one
-- topic changed and bring MOVIE_COUNT back.
SELECT MIN(t.ID_TOPIC) INTO @fake FROM {TOPIC} t LEFT JOIN {LINK} mt ON mt.ID_TOPIC = t.ID_TOPIC AND mt.ID_MOVIE = {JFK}
 WHERE mt.ID_ROW IS NULL AND t.TOPIC_SOURCE = 'keyword' AND t.MOVIE_COUNT > 0;
SELECT MOVIE_COUNT INTO @before FROM {TOPIC} WHERE ID_TOPIC = @fake;
INSERT INTO {LINK} (ID_MOVIE, ID_TOPIC, SOURCE, DELETED, DISPLAY_ORDER) VALUES ({JFK}, @fake, '{h.STR_SCREENPLAY_SOURCE}', 0, 999999);
UPDATE {TOPIC} SET MOVIE_COUNT = MOVIE_COUNT + 1 WHERE ID_TOPIC = @fake;
{topic_pass("third pass, one link to remove")}
SELECT @before AS MOVIE_COUNT_BEFORE, t.MOVIE_COUNT AS MOVIE_COUNT_AFTER,
       (SELECT COUNT(*) FROM {LINK} mt WHERE mt.ID_TOPIC = @fake AND mt.ID_MOVIE = {JFK}) AS FAKE_LINK_LEFT
  FROM {TOPIC} t WHERE t.ID_TOPIC = @fake;
{CHECKS}
-- ===== B. Main settings: process 72, step 3c-bis =====
-- The served location table stands for the one under construction: same rows the night it runs.
CREATE TEMPORARY TABLE {PLACE_LINK} LIKE T_WC_T2S_MOVIE_LOCATION;
INSERT INTO {PLACE_LINK} SELECT * FROM T_WC_T2S_MOVIE_LOCATION;
{alter("T_WC_T2S_MOVIE_LOCATION", PLACE_LINK)}
DELETE FROM {PLACE_LINK} WHERE SOURCE = '{h.STR_SCREENPLAY_SOURCE}';
SELECT ROW_COUNT() AS SCREENPLAY_PLACE_LINKS_ALREADY_LIVE_LEFT_OUT_OF_THE_COPY;
{h.f_screenplaylocationsql(PLACE_LINK, "T_WC_T2S_LOCATION")};
SELECT 'first insert' AS PASS, ROW_COUNT() AS ROWS_AFFECTED;
SELECT LOCATION_ROLE, SOURCE, COUNT(*) AS LINKS, COUNT(DISTINCT ID_MOVIE) AS MOVIES, COUNT(DISTINCT ID_LOCATION) AS PLACES
  FROM {PLACE_LINK} GROUP BY LOCATION_ROLE, SOURCE;
-- Movies that had no narrative place at all and get one.
SELECT COUNT(*) AS MOVIES_THAT_GET_THEIR_FIRST_NARRATIVE_PLACE FROM (
  SELECT ID_MOVIE FROM {PLACE_LINK} WHERE LOCATION_ROLE = 'narrative'
   GROUP BY ID_MOVIE HAVING SUM(SOURCE = 'wikidata') = 0) x;
SELECT l.LOCATION_NAME, ml.LOCATION_ROLE, ml.SOURCE
  FROM {PLACE_LINK} ml INNER JOIN T_WC_T2S_LOCATION l ON l.ID_LOCATION = ml.ID_LOCATION
 WHERE ml.ID_MOVIE = {JFK} ORDER BY ml.LOCATION_ROLE, l.LOCATION_NAME;
-- Expected 0 on the second insert: the unique key keeps one row per movie, place and role.
{h.f_screenplaylocationsql(PLACE_LINK, "T_WC_T2S_LOCATION")};
SELECT 'second insert, nothing to do' AS PASS, ROW_COUNT() AS ROWS_AFFECTED;
""")
print("written:", os.path.relpath(OUT, ROOT))
