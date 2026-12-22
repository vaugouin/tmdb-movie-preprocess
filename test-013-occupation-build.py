#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Writes the dry run of the occupation rebuild (TMDB-MOVIE-PREPROCESS-013), a read-only .sql.

    uv run --no-project python test-013-occupation-build.py

No database, no network: it only writes doc/sql/test-013-occupation-build.sql, which is then run
against the live database (temporary tables and SELECTs, nothing else).

f_buildoccupationtables() runs here on a fake cursor that records its statements. The file plays
them on temporary tables, with the table names replaced and the final RENAME left out (a
temporary table is private to its session, there is nothing to swap). It plays them twice: a
first run on empty tables, then a second one on a "served" table where one common occupation was
removed and one nobody holds was added with a high id, to check that the ids do not move.

Run this again, and the .sql through the database, after any change to the builder.
The modules this machine may not have are replaced by empty ones.
"""
import collections
import os
import sys
import types

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
for name in ("pymysql", "pymysql.cursors", "requests", "pandas", "psutil"):
    try:
        __import__(name)
    except Exception:
        sys.modules[name] = types.ModuleType(name)
# Always a stand-in, never the real module: it reads .env and would know the live base.
cp = types.ModuleType("citizenphil")
cp.paris_tz = None
sys.modules["citizenphil"] = cp
import tmdb_preprocess_occupations as o  # noqa: E402

OUT = os.path.join(ROOT, "doc", "sql", "test-013-occupation-build.sql")
NOW = "2026-12-22 12:00:00"  # fixed, the file must not change from one writing to the next
RETIRED_ID = 1000000         # the id of the invented occupation of the second run
OCC, LINK = "TMP_DRY_OCCUPATION", "TMP_DRY_PERSON_OCCUPATION"


class FakeCursor:
    """Records every statement, parameters written in."""

    def __init__(self, nextid):
        self.nextid, self.statements, self.rowcount = nextid, [], 1

    def execute(self, sql, params=None):
        if params:
            values = [f"'{NOW}'" if len(p) > 10 else f"'{NOW[:10]}'" for p in params]
            assert sql.count("%s") == len(values), sql
            sql = sql % tuple(values)
        self.statements.append(sql.strip())

    def fetchone(self):
        return collections.defaultdict(int, NEXT_ID=self.nextid, LOGBIN=0, FORMAT="ROW")

    def close(self):
        pass


def run(nextid, label):
    """The statements of one run of the builder, on the temporary tables."""
    cursor = FakeCursor(nextid)
    cp.connectioncp = types.SimpleNamespace(cursor=lambda: cursor, commit=lambda: None)
    o.f_buildoccupationtables()
    lines = [f"-- {label}"]
    for sql in cursor.statements:
        if sql.startswith("RENAME") or "_OLD" in sql or sql.startswith("SELECT @@"):
            continue
        sql = sql.replace("T_WC_T2S_PERSON_OCCUPATION", LINK).replace("T_WC_T2S_OCCUPATION", OCC)
        sql = sql.replace("CREATE TABLE", "CREATE TEMPORARY TABLE").replace("DROP TABLE", "DROP TEMPORARY TABLE")
        lines.append(sql + ";")
        if sql.startswith(("INSERT", "UPDATE")):
            lines.append(f"SELECT '{label}' AS RUN, '{sql.split('(')[0].split('SET')[0].strip()[:60]}' AS STEP, "
                         "ROW_COUNT() AS ROWS_AFFECTED, NOW() AS AT_TIME;")
    while lines[-1].startswith("DROP TEMPORARY TABLE"):
        lines.pop()  # the final clean-up, which the next run does at its start anyway
    return "\n".join(lines) + "\n"


FIRST = run(1, "first run")
SECOND = run(RETIRED_ID + 1, "second run")
for text in (FIRST, SECOND):
    for line in text.splitlines():
        word = line.split(" ")[0]
        if word in ("INSERT", "UPDATE", "DELETE", "ALTER", "DROP", "CREATE", "TRUNCATE", "RENAME"):
            assert "TMP_DRY_" in line or "tmp_" in line, "would write to a real table: " + line

with open(OUT, "w", encoding="utf-8", newline="\n") as out:
    out.write(f"""-- TMDB-MOVIE-PREPROCESS-013: dry run of the occupation rebuild (process 88), before it is
-- deployed. Written by test-013-occupation-build.py, do not edit.
-- Read-only for the database: temporary tables and SELECTs.
--
--   ssh vps-agent pull tmdb-movie-preprocess
--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/test-013-occupation-build.sql

SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;
SELECT 'START' AS PART, NOW() AS AT_TIME;

{FIRST}
-- ===== What the first run gives =====
SELECT COUNT(*) AS OCCUPATIONS, SUM(OCCUPATION_NAME IS NULL) AS WITHOUT_NAME,
       SUM(OVERVIEW IS NULL) AS WITHOUT_OVERVIEW, SUM(PERSON_COUNT = 1) AS HELD_BY_ONE_PERSON,
       SUM(PERSON_COUNT >= 100) AS HELD_BY_100_OR_MORE FROM {OCC}_BUILD;
SELECT COUNT(*) AS LINKS, COUNT(DISTINCT ID_PERSON) AS PERSONS, MAX(DISPLAY_ORDER) AS MOST_FOR_ONE_PERSON FROM {LINK}_BUILD;
SELECT COUNT(*) AS PERSONS_OF_T2S FROM T_WC_T2S_PERSON WHERE COALESCE(DELETED, 0) = 0;
SELECT ID_OCCUPATION, ID_WIKIDATA, OCCUPATION_NAME, OCCUPATION_NAME_FR, PERSON_COUNT, ROUND(POPULARITY, 3) AS POPULARITY
  FROM {OCC}_BUILD ORDER BY PERSON_COUNT DESC LIMIT 60;
-- Names shared by several Wikidata items: a search by name must expect more than one id.
SELECT OCCUPATION_NAME, COUNT(*) AS ITEMS, SUM(PERSON_COUNT) AS PERSONS, GROUP_CONCAT(ID_WIKIDATA ORDER BY PERSON_COUNT DESC) AS IDS
  FROM {OCC}_BUILD WHERE OCCUPATION_NAME IS NOT NULL GROUP BY OCCUPATION_NAME HAVING COUNT(*) > 1 ORDER BY PERSONS DESC LIMIT 30;
SELECT ID_WIKIDATA, OCCUPATION_NAME, PERSON_COUNT FROM {OCC}_BUILD WHERE OCCUPATION_NAME IS NULL ORDER BY PERSON_COUNT DESC LIMIT 20;
-- Witnesses: Schwarzenegger (1100), Eastwood (190), Agnes Varda (6817).
SELECT p.ID_PERSON, p.PERSON_NAME, l.DISPLAY_ORDER, b.OCCUPATION_NAME, b.OCCUPATION_NAME_FR
  FROM T_WC_T2S_PERSON p INNER JOIN {LINK}_BUILD l ON l.ID_PERSON = p.ID_PERSON
  INNER JOIN {OCC}_BUILD b ON b.ID_OCCUPATION = l.ID_OCCUPATION
 WHERE p.ID_PERSON IN (1100, 190, 6817) ORDER BY p.ID_PERSON, l.DISPLAY_ORDER;

-- ===== The "served" table of the second run: the first result, one common occupation (id 2) removed, one retired added =====
CREATE TEMPORARY TABLE TMP_DRY_FIRST LIKE {OCC};
INSERT INTO TMP_DRY_FIRST SELECT * FROM {OCC}_BUILD;
INSERT INTO {OCC} SELECT * FROM {OCC}_BUILD WHERE ID_OCCUPATION <> 2;
INSERT INTO {OCC} (ID_OCCUPATION, ID_WIKIDATA, OCCUPATION_NAME, DELETED) VALUES ({RETIRED_ID}, 'Q0-RETIRED', 'retired', 0);

{SECOND}
-- ===== The ids =====
-- Expected 0: an occupation known before the second run changed its id.
SELECT COUNT(*) AS IDS_THAT_MOVED FROM TMP_DRY_FIRST f INNER JOIN {OCC}_BUILD b ON b.ID_WIKIDATA = f.ID_WIKIDATA
 WHERE f.ID_OCCUPATION <> 2 AND b.ID_OCCUPATION <> f.ID_OCCUPATION;
-- Expected {RETIRED_ID} with DELETED 1 and PERSON_COUNT 0, then {RETIRED_ID + 1} (the removed one, numbered as new).
SELECT ID_OCCUPATION, ID_WIKIDATA, OCCUPATION_NAME, DELETED, PERSON_COUNT FROM {OCC}_BUILD WHERE ID_OCCUPATION >= {RETIRED_ID} ORDER BY 1;
-- Expected 0 and 0: a link to no occupation or to a deleted one, a PERSON_COUNT that is not the number of links.
SELECT COUNT(*) AS LINKS_WITHOUT_A_LIVING_OCCUPATION FROM {LINK}_BUILD l
  LEFT JOIN {OCC}_BUILD b ON b.ID_OCCUPATION = l.ID_OCCUPATION AND b.DELETED = 0 WHERE b.ID_OCCUPATION IS NULL;
SELECT COUNT(*) AS WRONG_PERSON_COUNTS FROM {OCC}_BUILD b
  LEFT JOIN (SELECT ID_OCCUPATION, COUNT(*) AS N FROM {LINK}_BUILD GROUP BY ID_OCCUPATION) c ON c.ID_OCCUPATION = b.ID_OCCUPATION
 WHERE b.PERSON_COUNT <> COALESCE(c.N, 0);
SELECT 'END' AS PART, NOW() AS AT_TIME;
""")
print("written:", OUT)
