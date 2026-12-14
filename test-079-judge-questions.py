#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Writes doc/sql/test-079-judge-questions.sql, the read-only test of the queries of
process 83 (tmdb_preprocess_character_judge.py, TMDB-MOVIE-PREPROCESS-079).

    uv run --no-project python test-079-judge-questions.py

No database, no network. The .sql plays the very statements process 83 reads its facts
with (temporary tables and SELECTs), counts the questions of each kind, and shows a few of
each, so that the queries are proven on the live base before the first night runs them.
Run it again after any change to the SQL of the module.
"""
import os
import sys
import types

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
for name in ("requests", "citizenphil"):
    try:
        __import__(name)
    except Exception:
        sys.modules[name] = types.ModuleType(name)
import tmdb_preprocess_character_judge as j  # noqa: E402

OUT = os.path.join(ROOT, "doc", "sql", "test-079-judge-questions.sql")
parts = [
    "-- TMDB-MOVIE-PREPROCESS-079: test of the queries of process 83, read-only (temporary tables",
    "-- and SELECTs). Written by test-079-judge-questions.py, do not edit.",
    "--",
    "--   ssh vps-agent pull tmdb-movie-preprocess",
    "--   ssh vps-agent run tmdb-movie-preprocess/doc/sql/test-079-judge-questions.sql",
    "",
    "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;",
    "SELECT 'START' AS PART, NOW() AS AT_TIME;",
    "-- 1. The best-known works of each character (sample).",
    j.SQL_CHARACTER_WORKS.strip().replace("%s", str(j.INT_JUDGE_SAMPLE_WORKS)) + "\nLIMIT 12;",
    "SELECT 'WORKS' AS PART, NOW() AS AT_TIME;",
    "-- 2. The folds.",
    "SELECT COUNT(*) AS FOLD_QUESTIONS FROM (" + j.SQL_FOLD.strip() + ") x;",
    "SELECT x.ITEM, x.ITEM_NAME, x.MAIN, x.MAIN_NAME, LEFT(x.ITEM_DESC, 80) AS ITEM_DESC, LEFT(x.ITEM_ALIASES_JSON, 80) AS ALIASES\nFROM ("
    + j.SQL_FOLD.strip() + ") x\nORDER BY x.ITEM_NAME LIMIT 15;",
]
for side_a, side_b in (("ci.ID_WIKIDATA", "c.ID_WIKIDATA"), ("c.ID_WIKIDATA", "ci.ID_WIKIDATA")):
    parts.append("SELECT COUNT(*) AS PROPERTY_ROWS FROM (" + j.SQL_FOLD_PROPS.format(side_a=side_a, side_b=side_b).strip() + ") x;")
parts += ["SELECT 'FOLDS' AS PART, NOW() AS AT_TIME;", "-- 3. The spread."]
parts += [s + ";" for s in j.ARR_SQL_SPREAD_SETUP]
parts += [
    "SELECT KIND, COUNT(*) AS SPREAD_QUESTIONS, COUNT(DISTINCT ID_CHARACTER) AS CHARACTERS FROM tmp_judge_spread GROUP BY KIND;",
    "SELECT x.CHARACTER_NAME, x.KIND, x.ID_WORK, x.TITLE, x.YEAR, x.CAST_KEY FROM (" + j.SQL_SPREAD.strip()
    + ") x\nWHERE x.CHARACTER_UID IN ('wd:Q517', 'wd:Q287297') ORDER BY x.CHARACTER_NAME, x.YEAR LIMIT 20;",
]
parts += ["SELECT COUNT(*) AS CREDIT_ROWS FROM (" + s + ") x;" for s in j.ARR_SQL_SPREAD_CREDITS]
parts += ["DROP TEMPORARY TABLE IF EXISTS tmp_judge_name, tmp_judge_spread;", "SELECT 'END' AS PART, NOW() AS AT_TIME;", ""]
with open(OUT, "w", encoding="utf-8", newline="\n") as out:
    out.write("\n".join(parts))
print("written:", OUT)
