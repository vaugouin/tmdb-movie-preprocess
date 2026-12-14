#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Process 83, the model step of the characters (TMDB-MOVIE-PREPROCESS-079).

Process 82 builds the characters from Wikidata with rules. Two kinds of decision are beyond
its rules, and Claude answers them here, one question per decision, through the Message
Batches API (half the price, answers within 24 hours):

  fold    Process 82 folds two Wikidata items into one character when a version property
          ties them (based on, derivative work, alternate universe counterpart, said to be
          the same as) and their names agree. Some folds are wrong: Brainiac 5 is not
          Brainiac, and Jamie Moriarty of the series Elementary, also its Irene Adler, is
          not simply Professor Moriarty. Question: is the folded item the same character as
          the main item, in another version? 683 folded items on 2026-12-14.
  spread  A cast credit spelled as a resolvable name of a character, in a work the character
          has no link to. Process 82 spreads a spelling by counts only (80 % of the roles so
          spelled are the character's), so "Napoléon Ier" in Kolberg (1945) or "Napoleon I."
          in Andreas Hofer (2002) stay unlinked, and a one-word name never spreads.
          Question: is this credit this character? 25,320 questions on 2026-12-14.

Claude Haiku 5.5 answers every question; Claude Opus 5.5 answers a sample (every fold, one
spread question in INT_JUDGE_OPUS_SPREAD_MODULO), so that the agreement of the two can be
measured (doc/sql/check-079-character-verdicts.sql) before process 82 applies a kind of
verdict (ARR_CHARACTER_VERDICT_APPLIED in tmdb_preprocess_characters.py).

Each night: collect the batches sent before (a row per question in
T_WC_T2S_CHARACTER_VERDICT, STATUS 'pending' until its answer is read), then build the
questions from the served character tables and send the ones that are new, changed (the
hash of the prompt version and of the facts asked about), or failed. Nothing is ever sent
twice for the same facts.

No SDK, like processes 80 and 81: the repository depends on `requests` only, and a batch is
three HTTP calls. Claude 5.x models reject `temperature`, `top_p` and `top_k`: none is sent.
"""

import hashlib
import json
import zlib

import requests

import citizenphil as cp

STR_JUDGE_TABLE = "T_WC_T2S_CHARACTER_VERDICT"
STR_JUDGE_MIGRATION = "doc/sql/migration-079-character-verdict.sql"

STR_JUDGE_BATCH_URL = "https://api.anthropic.com/v1/messages/batches"
# Same version as the direct calls of processes 80 and 81 (tmdb_preprocess_helpers.py).
STR_JUDGE_API_VERSION = "2026-10-21"
INT_JUDGE_TIMEOUT_SECONDS = 300

STR_JUDGE_MODEL = "claude-haiku-5-5"
STR_JUDGE_REFEREE_MODEL = "claude-opus-5-5"
# Bump when a prompt changes: every question is asked again (the version is in the hash).
STR_JUDGE_PROMPT_VERSION = "079-v1"
# Haiku at low effort: a yes or no on facts given in the prompt. Opus at medium (its
# default), the referee whose answer the agreement is measured against.
STR_JUDGE_EFFORT = "low"
STR_JUDGE_REFEREE_EFFORT = "medium"
# Thinking tokens count in max_tokens: room for them, the answer itself is one sentence.
INT_JUDGE_MAX_TOKENS = 2000
INT_JUDGE_REFEREE_MAX_TOKENS = 8000

# Opus answers every fold (683) and one spread question in this many (about 320 of 25,320),
# chosen by the CRC32 of the subject so the sample is the same every night.
INT_JUDGE_OPUS_SPREAD_MODULO = 80
# Questions sent per night, all models together, and per batch (the API takes 100,000).
INT_JUDGE_DEFAULT_CAP = 30000
INT_JUDGE_BATCH_SIZE = 10000
# Facts given about the character: its best-known works.
INT_JUDGE_SAMPLE_WORKS = 6
INT_JUDGE_OVERVIEW_CHARS = 400

STR_JUDGE_SYSTEM = (
    "You check a database of film and television characters built from Wikidata and TMDb. "
    "Each question gives facts about one character and asks for one decision. Base the "
    "decision on the facts given and on what you know of the works and characters named. "
    "Answer 'unsure' when the facts do not settle it: a wrong 'yes' or 'same' does more harm "
    "than an 'unsure'. The reason is one short sentence in English that names the decisive "
    "fact.")

ARR_JUDGE_SCHEMA = {
    "fold": {
        "type": "object",
        "properties": {
            "verdict": {"type": "string", "enum": ["same", "different", "unsure"]},
            "reason": {"type": "string"},
        },
        "required": ["verdict", "reason"],
        "additionalProperties": False,
    },
    "spread": {
        "type": "object",
        "properties": {
            "verdict": {"type": "string", "enum": ["yes", "no", "unsure"]},
            "reason": {"type": "string"},
        },
        "required": ["verdict", "reason"],
        "additionalProperties": False,
    },
}

# USD per million tokens, Message Batches price (half the list price, 2026-12): input,
# output. Only used to print an estimate.
ARR_JUDGE_PRICE = {
    STR_JUDGE_MODEL: (0.05, 0.25),
    STR_JUDGE_REFEREE_MODEL: (2.0, 10.0),
}


# ---------------------------------------------------------------------------
# The questions
# ---------------------------------------------------------------------------

def _f_line(strlabel, strvalue):
    return f"{strlabel}: {strvalue}\n" if strvalue not in (None, "") else ""


def _f_works(arrworks):
    return "; ".join(f"{w['TITLE']} ({w['YEAR'] or '?'})" for w in arrworks) or "none known"


def f_foldprompt(arrrow, arrworks):
    """The question on a folded item. arrrow: ITEM, ITEM_NAME, ITEM_DESC, ITEM_ALIASES, MAIN,
    MAIN_NAME, MAIN_DESC, PROPS (the Wikidata properties that tie the two, both ways);
    arrworks: the best-known works of the character as served today."""
    return (
        "Two Wikidata items were merged into one character, so that a question about the "
        "main character also finds the works of the other item.\n\n"
        "MAIN CHARACTER\n"
        + _f_line("Wikidata", arrrow["MAIN"])
        + _f_line("Name", arrrow["MAIN_NAME"])
        + _f_line("Description", arrrow["MAIN_DESC"])
        + _f_line("Known works", _f_works(arrworks))
        + "\nMERGED ITEM\n"
        + _f_line("Wikidata", arrrow["ITEM"])
        + _f_line("Name", arrrow["ITEM_NAME"])
        + _f_line("Description", arrrow["ITEM_DESC"])
        + _f_line("Other names", arrrow["ITEM_ALIASES"])
        + _f_line("Wikidata ties between the two", arrrow["PROPS"])
        + "\nIs the merged item the same character as the main one, in another version "
        "(another adaptation, actor, medium or continuity), such that someone asking for the "
        "films of the main character wants its films too? Answer 'different' when it is "
        "another character, even a related one (a successor who takes the name, a descendant, "
        "a parody, a character derived from it, or one that is also a second character).")


def f_spreadprompt(arrrow, arrworks):
    """The question on a credit. arrrow: CHARACTER_NAME, CHARACTER_DESC, TITLE, YEAR, KIND,
    OVERVIEW, CREDITS (actor and credit, as TMDb writes them); arrworks as above."""
    strkind = "film" if arrrow["KIND"] == "movie" else "television series"
    return (
        "CHARACTER\n"
        + _f_line("Name", arrrow["CHARACTER_NAME"])
        + _f_line("Description", arrrow["CHARACTER_DESC"])
        + _f_line("Works already linked to it", _f_works(arrworks))
        + f"\nA {strkind} that is not linked to it\n"
        + _f_line("Title", f"{arrrow['TITLE']} ({arrrow['YEAR'] or '?'})")
        + _f_line("Overview", (arrrow["OVERVIEW"] or "")[:INT_JUDGE_OVERVIEW_CHARS])
        + _f_line("Cast credit spelled as a name of the character", arrrow["CREDITS"])
        + f"\nIs the role in this credit this very character (the same person or the same "
        f"fictional character, whatever the version), so that this {strkind} belongs in "
        "the answer to 'works where this character appears'? Answer 'no' when it is "
        "another character who shares the name, someone nicknamed after it, an animal or "
        "object called so, or an actor playing an actor.")


def _f_hash(*arrparts):
    strtext = STR_JUDGE_PROMPT_VERSION + "\x1f" + "\x1f".join("" if p is None else str(p) for p in arrparts)
    return hashlib.sha256(strtext.encode("utf-8")).hexdigest()


def _f_crc(strsubject):
    return zlib.crc32(strsubject.encode("utf-8")) & 0xFFFFFFFF


# ---------------------------------------------------------------------------
# Reading the facts (served tables of process 82)
# ---------------------------------------------------------------------------

SQL_FOLD = """
SELECT ci.ID_WIKIDATA AS ITEM, ci.ITEM_NAME, c.ID_WIKIDATA AS MAIN, c.CHARACTER_NAME AS MAIN_NAME,
       c.OVERVIEW AS MAIN_DESC, c.CHARACTER_UID, c.ID_CHARACTER,
       COALESCE(NULLIF(wc.DESCRIPTION_EN, ''), NULLIF(wi.DESCRIPTION_EN, ''), NULLIF(wp.DESCRIPTION_EN, '')) AS ITEM_DESC,
       COALESCE(wc.ALIASES_JSON, wi.ALIASES_JSON, wp.ALIASES_JSON) AS ITEM_ALIASES_JSON
FROM T_WC_T2S_CHARACTER_ITEM ci
INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = ci.ID_CHARACTER AND c.DELETED = 0
LEFT JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = ci.ID_WIKIDATA
LEFT JOIN T_WC_WIKIDATA_ITEM wi ON wi.ID_WIKIDATA = ci.ID_WIKIDATA
LEFT JOIN T_WC_WIKIDATA_PERSON wp ON wp.ID_WIKIDATA = ci.ID_WIKIDATA
WHERE ci.IS_MAIN = 0 AND COALESCE(ci.DELETED, 0) = 0
"""

# The properties that tie two items, read both ways, for the folds only.
SQL_FOLD_PROPS = """
SELECT st.ID_WIKIDATA AS A, iv.ID_ITEM AS B, st.ID_PROPERTY AS P
FROM T_WC_T2S_CHARACTER_ITEM ci
INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = ci.ID_CHARACTER
INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = {side_a}
INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT AND iv.ID_ITEM = {side_b}
WHERE ci.IS_MAIN = 0 AND COALESCE(ci.DELETED, 0) = 0 AND COALESCE(st.DELETED, 0) = 0
"""

ARR_JUDGE_PROPERTY_NAMES = {
    "P144": "based on", "P4969": "derivative work", "P460": "said to be the same as",
    "P11799": "alternate universe counterpart", "P1074": "fictional analog of",
    "P1889": "different from",
}

# Credits spelled exactly as a resolvable name of the character, in works it has no link
# to (same query as doc/sql/check-079-model-step-sizing.sql, section 3). The temporary
# tables live on the connection of process 83 only.
ARR_SQL_SPREAD_SETUP = (
    "DROP TEMPORARY TABLE IF EXISTS tmp_judge_name, tmp_judge_spread",
    "CREATE TEMPORARY TABLE tmp_judge_name (NAME_KEY VARCHAR(255) NOT NULL, ID_CHARACTER INT NOT NULL, "
    "PRIMARY KEY (NAME_KEY, ID_CHARACTER)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
    "INSERT IGNORE INTO tmp_judge_name (NAME_KEY, ID_CHARACTER) "
    "SELECT ALIAS_NAME_KEY, ID_CHARACTER FROM T_WC_T2S_CHARACTER_ALIAS "
    "WHERE IS_RESOLVABLE = 1 AND COALESCE(DELETED, 0) = 0 AND ALIAS_NAME_KEY <> ''",
    "CREATE TEMPORARY TABLE tmp_judge_spread (KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, "
    "ID_CHARACTER INT NOT NULL, CAST_KEY VARCHAR(255) NOT NULL, PRIMARY KEY (KIND, ID_WORK, ID_CHARACTER, CAST_KEY)) "
    "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
    "INSERT IGNORE INTO tmp_judge_spread (KIND, ID_WORK, ID_CHARACTER, CAST_KEY) "
    "SELECT STRAIGHT_JOIN 'movie', pc.ID_MOVIE, n.ID_CHARACTER, n.NAME_KEY FROM tmp_judge_name n "
    "INNER JOIN T_WC_T2S_PERSON_MOVIE pc ON pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = n.NAME_KEY "
    "LEFT JOIN T_WC_T2S_MOVIE_CHARACTER l ON l.ID_MOVIE = pc.ID_MOVIE AND l.ID_CHARACTER = n.ID_CHARACTER AND COALESCE(l.DELETED, 0) = 0 "
    "WHERE l.ID_MOVIE IS NULL",
    "INSERT IGNORE INTO tmp_judge_spread (KIND, ID_WORK, ID_CHARACTER, CAST_KEY) "
    "SELECT STRAIGHT_JOIN 'serie', pc.ID_SERIE, n.ID_CHARACTER, n.NAME_KEY FROM tmp_judge_name n "
    "INNER JOIN T_WC_T2S_PERSON_SERIE pc ON pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = n.NAME_KEY "
    "LEFT JOIN T_WC_T2S_SERIE_CHARACTER l ON l.ID_SERIE = pc.ID_SERIE AND l.ID_CHARACTER = n.ID_CHARACTER AND COALESCE(l.DELETED, 0) = 0 "
    "WHERE l.ID_SERIE IS NULL",
)

SQL_SPREAD = """
SELECT s.KIND, s.ID_WORK, s.CAST_KEY, c.ID_CHARACTER, c.CHARACTER_UID, c.CHARACTER_NAME, c.OVERVIEW AS CHARACTER_DESC,
       COALESCE(m.MOVIE_TITLE, se.SERIE_TITLE) AS TITLE, COALESCE(m.RELEASE_YEAR, se.FIRST_AIR_YEAR) AS YEAR,
       COALESCE(m.OVERVIEW, se.OVERVIEW) AS OVERVIEW
FROM tmp_judge_spread s
INNER JOIN T_WC_T2S_CHARACTER c ON c.ID_CHARACTER = s.ID_CHARACTER AND c.DELETED = 0
LEFT JOIN T_WC_T2S_MOVIE m ON s.KIND = 'movie' AND m.ID_MOVIE = s.ID_WORK
LEFT JOIN T_WC_T2S_SERIE se ON s.KIND = 'serie' AND se.ID_SERIE = s.ID_WORK
"""

# The credits behind each question: actor and credit string, as TMDb writes them.
ARR_SQL_SPREAD_CREDITS = (
    "SELECT 'movie' AS KIND, s.ID_WORK, s.CAST_KEY, p.PERSON_NAME, pc.CAST_CHARACTER "
    "FROM tmp_judge_spread s INNER JOIN T_WC_T2S_PERSON_MOVIE pc ON pc.ID_MOVIE = s.ID_WORK "
    "AND pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = s.CAST_KEY "
    "LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = pc.ID_PERSON WHERE s.KIND = 'movie'",
    "SELECT 'serie' AS KIND, s.ID_WORK, s.CAST_KEY, p.PERSON_NAME, pc.CAST_CHARACTER "
    "FROM tmp_judge_spread s INNER JOIN T_WC_T2S_PERSON_SERIE pc ON pc.ID_SERIE = s.ID_WORK "
    "AND pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = s.CAST_KEY "
    "LEFT JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = pc.ID_PERSON WHERE s.KIND = 'serie'",
)

# The best-known works linked to each character (movies and series by IMDb votes).
SQL_CHARACTER_WORKS = """
SELECT x.ID_CHARACTER, x.TITLE, x.YEAR FROM (
  SELECT y.*, ROW_NUMBER() OVER (PARTITION BY y.ID_CHARACTER ORDER BY y.VOTES DESC) AS RN FROM (
    SELECT DISTINCT l.ID_CHARACTER, m.MOVIE_TITLE AS TITLE, m.RELEASE_YEAR AS YEAR, COALESCE(m.IMDB_VOTES, 0) AS VOTES
    FROM T_WC_T2S_MOVIE_CHARACTER l INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_MOVIE
    WHERE COALESCE(l.DELETED, 0) = 0
    UNION ALL
    SELECT DISTINCT l.ID_CHARACTER, s.SERIE_TITLE, s.FIRST_AIR_YEAR, COALESCE(s.IMDB_VOTES, 0)
    FROM T_WC_T2S_SERIE_CHARACTER l INNER JOIN T_WC_T2S_SERIE s ON s.ID_SERIE = l.ID_SERIE
    WHERE COALESCE(l.DELETED, 0) = 0) y) x
WHERE x.RN <= %s
"""


def _f_aliases(strjson):
    try:
        arrjson = json.loads(strjson) if strjson else {}
    except (TypeError, ValueError):
        return ""
    if not isinstance(arrjson, dict):
        return ""
    arrnames = []
    for strlang in ("en", "fr"):
        for strname in arrjson.get(strlang) or []:
            if isinstance(strname, str) and strname not in arrnames:
                arrnames.append(strname)
    return ", ".join(arrnames[:12])


def f_judgequestions(cursor):
    """Every question of tonight, as dicts: VERDICT_KIND, SUBJECT_KEY, CHARACTER_UID,
    ID_WIKIDATA, ID_WIKIDATA_MAIN, KIND, ID_WORK, CAST_KEY, QUESTION_HASH, PROMPT."""
    cursor.execute(SQL_CHARACTER_WORKS, (INT_JUDGE_SAMPLE_WORKS,))
    arrworks = {}
    for row in cursor.fetchall():
        arrworks.setdefault(int(row["ID_CHARACTER"]), []).append(row)

    arrquestions = []

    # Folds.
    arrprops = {}
    for strside_a, strside_b in (("ci.ID_WIKIDATA", "c.ID_WIKIDATA"), ("c.ID_WIKIDATA", "ci.ID_WIKIDATA")):
        cursor.execute(SQL_FOLD_PROPS.format(side_a=strside_a, side_b=strside_b))
        for row in cursor.fetchall():
            if row["P"] in ARR_JUDGE_PROPERTY_NAMES:
                arrprops.setdefault(frozenset((row["A"], row["B"])), set()).add(
                    f"{row['A']} {ARR_JUDGE_PROPERTY_NAMES[row['P']]} {row['B']}")
    cursor.execute(SQL_FOLD)
    for row in cursor.fetchall():
        row["ITEM_ALIASES"] = _f_aliases(row.pop("ITEM_ALIASES_JSON", None))
        row["PROPS"] = "; ".join(sorted(arrprops.get(frozenset((row["ITEM"], row["MAIN"])), ()))) or "none direct"
        strsubject = f"{row['ITEM']}>{row['MAIN']}"
        arrquestions.append({
            "VERDICT_KIND": "fold", "SUBJECT_KEY": strsubject, "CHARACTER_UID": row["CHARACTER_UID"],
            "ID_WIKIDATA": row["ITEM"], "ID_WIKIDATA_MAIN": row["MAIN"], "KIND": None, "ID_WORK": None, "CAST_KEY": None,
            # The works sampled are left out of the hash: they move every night.
            "QUESTION_HASH": _f_hash("fold", strsubject, row["ITEM_NAME"], row["ITEM_DESC"], row["ITEM_ALIASES"],
                                     row["MAIN_NAME"], row["MAIN_DESC"], row["PROPS"]),
            "PROMPT": f_foldprompt(row, arrworks.get(int(row["ID_CHARACTER"]), [])),
        })

    # Spread.
    for strsql in ARR_SQL_SPREAD_SETUP:
        cursor.execute(strsql)
    arrcredits = {}
    for strsql in ARR_SQL_SPREAD_CREDITS:
        cursor.execute(strsql)
        for row in cursor.fetchall():
            strcredit = f"{row['PERSON_NAME'] or 'unknown actor'} as \"{row['CAST_CHARACTER']}\""
            arrlist = arrcredits.setdefault((row["KIND"], int(row["ID_WORK"]), row["CAST_KEY"]), [])
            if strcredit not in arrlist:
                arrlist.append(strcredit)
    cursor.execute(SQL_SPREAD)
    for row in cursor.fetchall():
        row["CREDITS"] = "; ".join(arrcredits.get((row["KIND"], int(row["ID_WORK"]), row["CAST_KEY"]), [])[:5])
        strsubject = f"{row['CHARACTER_UID']}|{row['KIND']}|{row['ID_WORK']}|{row['CAST_KEY']}"
        arrquestions.append({
            "VERDICT_KIND": "spread", "SUBJECT_KEY": strsubject[:400], "CHARACTER_UID": row["CHARACTER_UID"],
            "ID_WIKIDATA": None, "ID_WIKIDATA_MAIN": None, "KIND": row["KIND"], "ID_WORK": int(row["ID_WORK"]),
            "CAST_KEY": row["CAST_KEY"],
            "QUESTION_HASH": _f_hash("spread", strsubject, row["CHARACTER_NAME"], row["CHARACTER_DESC"], row["TITLE"],
                                     row["YEAR"], row["CREDITS"]),
            "PROMPT": f_spreadprompt(row, arrworks.get(int(row["ID_CHARACTER"]), [])),
        })
    cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_judge_name, tmp_judge_spread")
    return arrquestions


def f_judgemodels(arrquestion):
    """The models that answer a question: Haiku always, Opus on the sample."""
    if arrquestion["VERDICT_KIND"] == "fold" or _f_crc(arrquestion["SUBJECT_KEY"]) % INT_JUDGE_OPUS_SPREAD_MODULO == 0:
        return (STR_JUDGE_MODEL, STR_JUDGE_REFEREE_MODEL)
    return (STR_JUDGE_MODEL,)


# ---------------------------------------------------------------------------
# The Message Batches API
# ---------------------------------------------------------------------------

def _f_headers(strapikey):
    return {"x-api-key": strapikey, "anthropic-version": STR_JUDGE_API_VERSION, "content-type": "application/json"}


def f_judgerequest(strcustomid, strmodel, strkind, strprompt):
    """One request of a batch. Haiku 5.5 and Opus 5.5 think by default (adaptive); the
    effort sets how much. The answer is constrained to the JSON schema of its kind."""
    booreferee = strmodel == STR_JUDGE_REFEREE_MODEL
    return {
        "custom_id": strcustomid,
        "params": {
            "model": strmodel,
            "max_tokens": INT_JUDGE_REFEREE_MAX_TOKENS if booreferee else INT_JUDGE_MAX_TOKENS,
            "system": STR_JUDGE_SYSTEM,
            "messages": [{"role": "user", "content": strprompt}],
            "output_config": {
                "effort": STR_JUDGE_REFEREE_EFFORT if booreferee else STR_JUDGE_EFFORT,
                "format": {"type": "json_schema", "schema": ARR_JUDGE_SCHEMA[strkind]},
            },
        },
    }


def f_judgeparse(arrmessage, strkind):
    """(verdict, reason) from a message of the API, (None, why) when it cannot be read."""
    if arrmessage.get("stop_reason") == "refusal":
        return None, "refused by the model"
    strtext = "".join(b.get("text", "") for b in arrmessage.get("content") or [] if b.get("type") == "text")
    try:
        arranswer = json.loads(strtext)
    except ValueError:
        return None, f"unreadable answer ({arrmessage.get('stop_reason')}): {strtext[:200]}"
    strverdict = arranswer.get("verdict") if isinstance(arranswer, dict) else None
    if strverdict not in ARR_JUDGE_SCHEMA[strkind]["properties"]["verdict"]["enum"]:
        return None, f"verdict out of the schema: {strtext[:200]}"
    return strverdict, str(arranswer.get("reason") or "")[:500]


def f_judgecollect(connection, strapikey):
    """Read the answers of every batch sent before and ended since. Returns counts."""
    cursor = connection.cursor()
    arrcounts = {"batches_ended": 0, "batches_running": 0, "done": 0, "error": 0, "usage": {}}
    try:
        cursor.execute(f"SELECT DISTINCT ID_BATCH FROM {STR_JUDGE_TABLE} WHERE STATUS = 'pending' AND ID_BATCH IS NOT NULL")
        arrbatches = [row["ID_BATCH"] for row in cursor.fetchall()]
        for strbatch in arrbatches:
            response = requests.get(f"{STR_JUDGE_BATCH_URL}/{strbatch}", headers=_f_headers(strapikey),
                                    timeout=INT_JUDGE_TIMEOUT_SECONDS)
            response.raise_for_status()
            arrbatch = response.json()
            if arrbatch.get("processing_status") != "ended":
                arrcounts["batches_running"] += 1
                print(f"83: batch {strbatch} still {arrbatch.get('processing_status')}, collected next run")
                continue
            arrcounts["batches_ended"] += 1
            cursor.execute(f"SELECT ID_ROW, VERDICT_KIND, MODEL FROM {STR_JUDGE_TABLE} WHERE ID_BATCH = %s AND STATUS = 'pending'",
                           (strbatch,))
            arrrows = {f"v{row['ID_ROW']}": row for row in cursor.fetchall()}
            response = requests.get(arrbatch["results_url"], headers=_f_headers(strapikey),
                                    timeout=INT_JUDGE_TIMEOUT_SECONDS, stream=True)
            response.raise_for_status()
            arrupdates = []
            for strline in response.iter_lines(decode_unicode=True):
                if not strline:
                    continue
                arrresult = json.loads(strline)
                arrrow = arrrows.pop(arrresult.get("custom_id"), None)
                if arrrow is None:
                    continue
                arrinner = arrresult.get("result") or {}
                if arrinner.get("type") == "succeeded":
                    arrmessage = arrinner.get("message") or {}
                    arrusage = arrmessage.get("usage") or {}
                    strverdict, strreason = f_judgeparse(arrmessage, arrrow["VERDICT_KIND"])
                    arrtotal = arrcounts["usage"].setdefault(arrrow["MODEL"], [0, 0])
                    arrtotal[0] += int(arrusage.get("input_tokens") or 0)
                    arrtotal[1] += int(arrusage.get("output_tokens") or 0)
                    arrupdates.append(("done" if strverdict else "error", strverdict, strreason,
                                       arrusage.get("input_tokens"), arrusage.get("output_tokens"), arrrow["ID_ROW"]))
                else:
                    strerror = json.dumps(arrinner.get("error") or {})[:300]
                    arrupdates.append(("error", None, f"{arrinner.get('type')}: {strerror}", None, None, arrrow["ID_ROW"]))
            # A request the results do not mention is asked again.
            for arrrow in arrrows.values():
                arrupdates.append(("error", None, "absent from the batch results", None, None, arrrow["ID_ROW"]))
            cursor.executemany(
                f"UPDATE {STR_JUDGE_TABLE} SET STATUS = %s, VERDICT = %s, REASON = %s, INPUT_TOKENS = %s, "
                "OUTPUT_TOKENS = %s, TIM_UPDATED = NOW() WHERE ID_ROW = %s", arrupdates)
            connection.commit()
            arrcounts["done"] += sum(1 for u in arrupdates if u[0] == "done")
            arrcounts["error"] += sum(1 for u in arrupdates if u[0] == "error")
            print(f"83: batch {strbatch} collected, {len(arrupdates)} answers")
    finally:
        cursor.close()
    return arrcounts


def f_judgesubmit(connection, strapikey, arrquestions, lngcap, boodryrun=False):
    """Send the questions that need an answer: new, changed, failed, or never sent. Returns
    counts. With boodryrun, counts only."""
    cursor = connection.cursor()
    arrcounts = {"asked": 0, "batches": 0, "by_kind": {}, "dry_run": boodryrun}
    try:
        cursor.execute(f"SELECT ID_ROW, VERDICT_KIND, SUBJECT_KEY, MODEL, QUESTION_HASH, STATUS, ID_BATCH FROM {STR_JUDGE_TABLE}")
        arrknown = {(r["VERDICT_KIND"], r["SUBJECT_KEY"], r["MODEL"]): r for r in cursor.fetchall()}
        arrtoask = []
        for arrq in arrquestions:
            for strmodel in f_judgemodels(arrq):
                arrrow = arrknown.get((arrq["VERDICT_KIND"], arrq["SUBJECT_KEY"], strmodel))
                if arrrow is not None and arrrow["QUESTION_HASH"] == arrq["QUESTION_HASH"] and (
                        arrrow["STATUS"] == "done" or (arrrow["STATUS"] == "pending" and arrrow["ID_BATCH"])):
                    continue
                arrtoask.append((arrq, strmodel))
        # Haiku first: the referee sample only matters once Haiku answered.
        arrtoask.sort(key=lambda x: (x[1] != STR_JUDGE_MODEL, x[0]["VERDICT_KIND"]))
        arrtoask = arrtoask[:max(0, lngcap)]
        for arrq, strmodel in arrtoask:
            strkey = f"{arrq['VERDICT_KIND']} {strmodel}"
            arrcounts["by_kind"][strkey] = arrcounts["by_kind"].get(strkey, 0) + 1
        arrcounts["asked"] = len(arrtoask)
        if boodryrun or not arrtoask:
            return arrcounts

        for lngstart in range(0, len(arrtoask), INT_JUDGE_BATCH_SIZE):
            arrchunk = arrtoask[lngstart:lngstart + INT_JUDGE_BATCH_SIZE]
            # The rows first, STATUS pending without a batch: a failed POST leaves them to be
            # sent by the next run.
            cursor.executemany(
                f"INSERT INTO {STR_JUDGE_TABLE} (VERDICT_KIND, SUBJECT_KEY, MODEL, CHARACTER_UID, ID_WIKIDATA, "
                "ID_WIKIDATA_MAIN, KIND, ID_WORK, CAST_KEY, QUESTION_HASH, PROMPT_VERSION, STATUS, ID_BATCH, VERDICT, "
                "REASON, DELETED, DAT_CREAT, TIM_UPDATED) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', NULL, NULL, NULL, 0, CURDATE(), NOW()) "
                "ON DUPLICATE KEY UPDATE CHARACTER_UID = VALUES(CHARACTER_UID), QUESTION_HASH = VALUES(QUESTION_HASH), "
                "PROMPT_VERSION = VALUES(PROMPT_VERSION), STATUS = 'pending', ID_BATCH = NULL, VERDICT = NULL, "
                "REASON = NULL, TIM_UPDATED = NOW()",
                [(q["VERDICT_KIND"], q["SUBJECT_KEY"], m, q["CHARACTER_UID"], q["ID_WIKIDATA"], q["ID_WIKIDATA_MAIN"],
                  q["KIND"], q["ID_WORK"], q["CAST_KEY"], q["QUESTION_HASH"], STR_JUDGE_PROMPT_VERSION) for q, m in arrchunk])
            connection.commit()
            cursor.execute(f"SELECT ID_ROW, VERDICT_KIND, SUBJECT_KEY, MODEL FROM {STR_JUDGE_TABLE} "
                           "WHERE STATUS = 'pending' AND ID_BATCH IS NULL")
            arrids = {(r["VERDICT_KIND"], r["SUBJECT_KEY"], r["MODEL"]): int(r["ID_ROW"]) for r in cursor.fetchall()}
            arrrequests, arrrowids = [], []
            for arrq, strmodel in arrchunk:
                lngid = arrids.get((arrq["VERDICT_KIND"], arrq["SUBJECT_KEY"], strmodel))
                if lngid is None:
                    continue
                arrrequests.append(f_judgerequest(f"v{lngid}", strmodel, arrq["VERDICT_KIND"], arrq["PROMPT"]))
                arrrowids.append(lngid)
            response = requests.post(STR_JUDGE_BATCH_URL, headers=_f_headers(strapikey),
                                     data=json.dumps({"requests": arrrequests}), timeout=INT_JUDGE_TIMEOUT_SECONDS)
            if response.status_code >= 400:
                raise RuntimeError(f"batch refused, HTTP {response.status_code}: {response.text[:300]}")
            strbatch = response.json()["id"]
            for lngrow in range(0, len(arrrowids), 1000):
                arrpart = arrrowids[lngrow:lngrow + 1000]
                cursor.execute(f"UPDATE {STR_JUDGE_TABLE} SET ID_BATCH = %s WHERE ID_ROW IN ("
                               + ", ".join(["%s"] * len(arrpart)) + ")", [strbatch] + arrpart)
            connection.commit()
            arrcounts["batches"] += 1
            print(f"83: batch {strbatch} sent, {len(arrrequests)} questions")
    finally:
        cursor.close()
    return arrcounts


def f_judgetablemissing():
    """"" when the verdict table exists, else why process 83 must skip."""
    cursor = cp.f_getconnection().cursor()
    try:
        cursor.execute("SELECT COUNT(*) AS N FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
                       "AND TABLE_NAME = %s", (STR_JUDGE_TABLE,))
        if int((cursor.fetchone() or {}).get("N") or 0):
            return ""
    finally:
        cursor.close()
    return f"{STR_JUDGE_TABLE} is missing ({STR_JUDGE_MIGRATION} not applied)"


def f_judgecost(arrusage):
    dblcost = 0.0
    for strmodel, (lngin, lngout) in arrusage.items():
        dblin, dblout = ARR_JUDGE_PRICE.get(strmodel, (0.0, 0.0))
        dblcost += lngin / 1e6 * dblin + lngout / 1e6 * dblout
    return dblcost


def f_characterjudge(strapikey, lngcap, boodryrun=False):
    """Process 83: collect, then ask. Returns a one-line summary."""
    connection = cp.connectioncp
    arrcollect = {"done": 0, "error": 0, "batches_ended": 0, "batches_running": 0, "usage": {}}
    if not boodryrun:
        arrcollect = f_judgecollect(connection, strapikey)
    cursor = connection.cursor()
    try:
        arrquestions = f_judgequestions(cursor)
    finally:
        cursor.close()
    arrsubmit = f_judgesubmit(connection, strapikey, arrquestions, lngcap, boodryrun)
    return (f"collected {arrcollect['done']} answers ({arrcollect['error']} errors) from {arrcollect['batches_ended']} "
            f"batches, {arrcollect['batches_running']} still running, cost ${f_judgecost(arrcollect['usage']):.2f}; "
            f"{len(arrquestions)} questions tonight, {'would send' if boodryrun else 'sent'} {arrsubmit['asked']} "
            f"in {arrsubmit['batches']} batches {arrsubmit['by_kind']}")
