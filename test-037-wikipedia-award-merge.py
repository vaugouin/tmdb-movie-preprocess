#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Offline tests of the merge of the Wikipedia awards, process 89 (WIKIPEDIA-CRAWLER-037).

    uv run --no-project python test-037-wikipedia-award-merge.py          # the tests
    uv run --no-project python test-037-wikipedia-award-merge.py --sql    # writes the .sql below

No database, no network. Pins the rules of tmdb_preprocess_wikipedia_awards.py, runs the whole merge
on a fake cursor, and checks that processes 44 and 47 leave the 'wikipedia' rows alone. The SQL is
played on the live base by doc/sql/test-037-wikipedia-award-merge.sql. Exit code 1 on a failure.
"""
import os
import re
import sys
import types
from datetime import timezone

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
cp = types.ModuleType("citizenphil")
cp.paris_tz = timezone.utc
sys.modules["citizenphil"] = cp
import tmdb_preprocess_wikipedia_awards as w  # noqa: E402

MA, SA, PA = "T_WC_T2S_MOVIE_AWARD", "T_WC_T2S_SERIE_AWARD", "T_WC_T2S_PERSON_AWARD"
MN, PN = "T_WC_T2S_MOVIE_NOMINATION", "T_WC_T2S_PERSON_NOMINATION"


def res(row=1, lang="en", kind="movie", work=10, result="won", award=5, year=2024, cer=None, who=None, name="Oscar for Best Actor", cat="", ev=""):
    return {"ID_ROW": row, "LANG": lang, "KIND": kind, "ID_WORK": work, "RESULT": result, "ID_DICT": award,
            "AWARD_YEAR": year, "CEREMONY": cer, "RECIPIENTS": who, "DICT_NAME": name, "CATEGORY": cat, "EVIDENCE": ev, "ID_WIKIDATA": "Q1"}


def got(results, held=None, persons=None, release=None, ceremony=None):
    wanted, _ = w.f_wantedrows(results, persons or {}, held or {}, 2027, release or {}, ceremony or {})
    return {t: s for t, s in wanted.items() if s}


WORK_YES = ["Academy Award for Best Picture", "Filmfare Award for Best Film \u2013 Telugu", "Primetime Emmy Award for Outstanding Drama Series",
            "BAFTA Award for Best Film Not in the English Language", "Golden Globe Award for Best Motion Picture \u2013 Musical or Comedy",
            "Academy Award for Best Documentary (Short Subject)", "Palme d'Or", "Cam\u00e9ra d'Or", "L'\u0152il d'or", "C\u00e9sar Award for Best First Film",
            "Hugo Award for Best Dramatic Presentation", "Golden Raspberry Award for Worst Picture", "Independent Spirit Award for Best First Feature",
            "London Film Critics' Circle Award for Foreign Language Film of the Year", "Satellite Award for Best Miniseries or Television Film"]
WORK_NO = ["Golden Globe Award for Best Actor \u2013 Motion Picture Drama", "Goya Award for Best Production Supervision", "BMI Film & TV Awards",
           "National Film Award for Best Audiography", "Kerala State Film Award for Best Processing Lab", "Asianet Film Awards", "Silver Bear",
           "Teen Choice Award for Choice Movie: Liplock", "TVyNovelas Award for Best Musical Theme", "Screen Actors Guild Award for Outstanding "
           "Performance by a Cast in a Motion Picture", "C\u00e9sar Award for Best Adaptation", "Film Critics Award for Best Director", "Palm Dog Award", None, "",
           "Platino Award for Best Series Creator", "American Cinema Editors Award for Best Edited Animated Feature Film",
           "MTV Video Music Award for Best Video from a Film", "European Film Award for European Discovery of the Year"]
GL, GB, PO = "Golden Lion", "Golden Bear", "Palme d'Or"
SIDE_YES = [(GB, "", "it won the [Golden Bear (Documentaries)](Golden_Bear) award."), (GB, "", "[Golden Bear](Golden_Bear) (Best Documentary)"),
            (GB, "", "[Ours d'Or](Ours_d'or) (Prix du Public) au [Festival du film de Berlin](Festival_du_film_de_Berlin) de 1956"),
            (GB, "", "John Hurt a \u00e9t\u00e9 r\u00e9compens\u00e9 par l'[Ours d'or](Ours_d'or) pour la Meilleure Interpr\u00e9tation au festival"),
            (GB, "", "[Ours d'Or](Ours_d'Or) du meilleur court-m\u00e9trage"), (GB, "Generation Kplus International Jury Award", ""),
            (GL, "", "[Golden Lion](Golden_Lion) in the animated film category"), (GL, "", "1960 : [Lion d'or](Lion_d'or) de la premi\u00e8re \u0153uvre"),
            (GL, "", "[Lion d'or](Lion_d'or) de la meilleure premi\u00e8re \u0153uvre au [festival de Venise](Mostra_de_Venise)"),
            (GL, "", "[Lion d'or du court m\u00e9trage](Lion_d'or)"), (GL, "", "- [Lion d'or du nouveau cin\u00e9ma](Lion_d'or#Autres_Lions_d\u2019or)"),
            (GL, "", "12 received a special [Golden Lion](Golden_Lion) for the"), (GL, "", "[Petit Lion d\u2019or](Lion_d'or)"),
            (PO, "", "Le cin\u00e9aste re\u00e7oit une [Palme d'or](Palme_d'or) sp\u00e9ciale, sur d\u00e9rogation"),
            (PO, "", "received the annual [Palme d'Or](Palme_d'Or) award for best short film.")]
SIDE_NO = [(PO, "", "A special jury awarded it the [Palme d'Or](Palme_d'Or)."), (PO, "Palme d'Or", "| [Palme d'Or](Palme_d'Or) | Carol Reed | Won | |"),
           (PO, "Grand Prix", '[Grand Prix](Palme_d\'Or) for "Best feature film" | Won'), (GB, "", "| [Golden Bear](Golden_Bear) | Yellow Letters | Won"),
           (GL, "", "won the [Golden Lion](Golden_Lion), and the audience award for best short film"), (GL, "Golden Lion", "| Golden Lion | Lav Diaz | Won |"),
           ("Primetime Emmy Award for Outstanding Writing for a Limited Series or Movie", "Outstanding Writing for a Miniseries or a Special", "")]
P = {(1, "Ann"): 7, (2, "Ann"): 7, (1, "Bob"): 8}
cases = [
 ("movie win", got([res(cer="Q49")]), {MA: {(10, 5, 2024, "Q49")}}),
 ("movie win held, other year", got([res()], {MA: {(10, 5): [(2023, None, None)]}}), {}),
 ("both languages, one row, English year", got([res(1, "fr", year=2023), res(2, "en", year=2024)]), {MA: {(10, 5, 2024, None)}}),
 ("year from the French page", got([res(1, "en", year=None), res(2, "fr", year=2023)]), {MA: {(10, 5, 2023, None)}}),
 ("impossible year dropped", got([res(year=2045)]), {MA: {(10, 5, None, None)}}),
 ("series, several years", got([res(1, kind="serie", year=2001), res(2, kind="serie", year=2002)], {SA: {(10, 5): [(2001, None, None)]}}), {SA: {(10, 5, 2002, None)}}),
 ("series held without a year", got([res(kind="serie")], {SA: {(10, 5): [(None, None, None)]}}), {}),
 ("series, no year, held", got([res(kind="serie", year=None)], {SA: {(10, 5): [(2001, None, None)]}}), {}),
 ("series, French years ignored when English has some", got([res(1, kind="serie", year=2001), res(2, "fr", "serie", year=2000)]), {SA: {(10, 5, 2001, None)}}),
 ("named recipients go to the persons, not the work", got([res(who="Ann ; Bob")], persons=P), {PA: {(7, 5, 2024, None, 10, None), (8, 5, 2024, None, 10, None)}}),
 ("unknown recipient gives nothing", got([res(who="Acme Films")], persons=P), {}),
 ("person held for the same work, any year", got([res(who="Ann")], {PA: {(7, 5): [(2020, 10, None)]}}, P), {}),
 ("person held, no work, year apart by one", got([res(who="Ann")], {PA: {(7, 5): [(2023, None, None)]}}, P), {}),
 ("person held, no work, far year", got([res(who="Ann")], {PA: {(7, 5): [(1990, None, None)]}}, P), {PA: {(7, 5, 2024, None, 10, None)}}),
 ("one Oscar for several films (Gaynor)", got([res(1, who="Ann", work=20, year=1927), res(2, who="Ann", work=30, year=None)], {PA: {(7, 5): [(1929, 10, None)]}}, P, {10: 1927, 20: 1927, 30: 1928}), {}),
 ("held for another film, far year", got([res(who="Ann")], {PA: {(7, 5): [(2020, 99, None)]}}, P), {PA: {(7, 5, 2024, None, 10, None)}}),
 ("two films, one year, on the pages alone", got([res(1, who="Ann", work=30), res(2, who="Ann", work=20)], persons=P), {PA: {(7, 5, 2024, None, 20, None)}}),
 ("two films, two years, on the pages alone", got([res(1, who="Ann", work=20, year=2023), res(2, who="Ann", work=30)], persons=P, release={20: 2022, 30: 2023}), {PA: {(7, 5, 2023, None, 20, None), (7, 5, 2024, None, 30, None)}}),
 ("an undated win beside a dated one", got([res(1, who="Ann", work=20, year=None), res(2, who="Ann", work=30)], persons=P), {PA: {(7, 5, 2024, None, 30, None)}}),
 ("a second win, undated, held for an older film (Hopkins)", got([res(who="Ann", year=None)], {PA: {(7, 5): [(1991, 99, None)]}}, P, {10: 1993, 99: 1991}), {PA: {(7, 5, None, None, 10, None)}}),
 ("a second win, dated, held undated for an older film (Tony Leung)", got([res(who="Ann", year=2023)], {PA: {(7, 5): [(None, 99, None)]}}, P, {10: 2023, 99: 2007}), {PA: {(7, 5, 2023, None, 10, None)}}),
 ("a second win two years later (Edlund)", got([res(who="Ann", year=1984)], {PA: {(7, 5): [(1982, 99, None)]}}, P, {10: 1983, 99: 1981}), {PA: {(7, 5, 1984, None, 10, None)}}),
 ("one win for two films of a year, dated apart (Norton)", got([res(who="Ann", year=1997)], {PA: {(7, 5): [(1996, 99, None)]}}, P, {10: 1996, 99: 1996}), {}),
 ("undated on two pages, films of a year (Malkovich)", got([res(1, who="Ann", work=20, year=None), res(2, who="Ann", work=30, year=None)], None, P, {20: 1984, 30: 1984}), {PA: {(7, 5, None, None, 20, None)}}),
 ("undated on two pages, films years apart (Blanchett)", got([res(1, who="Ann", work=20, year=None), res(2, who="Ann", work=30, year=None)], None, P, {20: 2004, 30: 2007}), {PA: {(7, 5, None, None, 20, None), (7, 5, None, None, 30, None)}}),
 ("series, years in a row stay", got([res(1, kind="serie", who="Ann", year=2001), res(2, kind="serie", who="Ann", year=2002)], persons=P), {PA: {(7, 5, 2001, None, None, 10), (7, 5, 2002, None, None, 10)}}),
 ("the ceremony gives the year (Borzage)", got([res(who="Ann", year=1927, cer="Q1")], persons=P, ceremony={"Q1": 1929}), {PA: {(7, 5, 1929, "Q1", 10, None)}}),
 ("the ceremony dates an undated win", got([res(year=None, cer="Q1")], ceremony={"Q1": 1929}), {MA: {(10, 5, 1929, "Q1")}}),
 ("a ceremony far from the page's year is not believed", got([res(year=1990, cer="Q1")], ceremony={"Q1": 1929}), {MA: {(10, 5, 1990, "Q1")}}),
 ("the page's later year stays (Love Story)", got([res(year=1971, cer="Q1")], ceremony={"Q1": 1970}), {MA: {(10, 5, 1971, "Q1")}}),
 ("two films dated apart, one ceremony: one win", got([res(1, who="Ann", work=20, year=2010, cer="Q1"), res(2, who="Ann", work=30, year=2011, cer="Q1")], None, P, {20: 2009, 30: 2010}, {"Q1": 2011}), {PA: {(7, 5, 2011, "Q1", 20, None)}}),
 ("ceremony years", w.f_ceremonyyears([("Q1", 1929)] * 3 + [("Q1", 1928), ("Q2", 2001), ("Q3", 2001), ("Q3", 2002), ("Q3", 2003), (None, 2001), ("Q4", None)],
                                      [("Q1", 1950)] * 9 + [("Q2", 2002)] * 3 + [("Q5", 2005)] * 2), {"Q1": 1929, "Q2": 2002}),
 ("side prizes", [x for x in SIDE_YES if not w.f_issideprize(*x)], []),
 ("not side prizes", [x for x in SIDE_NO if w.f_issideprize(*x)], []),
 ("a side prize gives nothing", got([res(name="Golden Lion", ev="- Petit [Lion d'or](Lion_d'or) (prix du Jeune Public)")]), {}),
 ("person, series, held another year", got([res(kind="serie", who="Ann")], {PA: {(7, 5): [(2023, None, 10)]}}, P), {PA: {(7, 5, 2024, None, None, 10)}}),
 ("nominations, one per pair", got([res(1, result="nominated"), res(2, "fr", result="nominated", year=2023)]), {MN: {(10, 5)}}),
 ("nomination held", got([res(result="nominated")], {MN: {(10, 5): [(None, None, None)]}}), {}),
 ("person nomination", got([res(result="nominated", who="Ann")], persons=P), {PN: {(7, 5)}}),
 ("best picture: the persons and the film", got([res(who="Ann", name="Academy Award for Best Picture")], persons=P), {PA: {(7, 5, 2024, None, 10, None)}, MA: {(10, 5, 2024, None)}}),
 ("best picture, a company named: the film alone", got([res(who="Fox", name="Academy Award for Best Picture")], persons=P), {MA: {(10, 5, 2024, None)}}),
 ("best picture nomination", got([res(result="nominated", who="Ann", name="Academy Award for Best Picture")], persons=P), {PN: {(7, 5)}, MN: {(10, 5)}}),
 ("work awards", [n for n in WORK_YES if not w.f_isworkaward(n)], []),
 ("not work awards", [n for n in WORK_NO if w.f_isworkaward(n)], []),
 ("pick: one link", w.f_pickperson({1}, {2}), 1),
 ("pick: two links, one credited", w.f_pickperson({1, 2}, {2, 3}), 2),
 ("pick: two homonyms credited", w.f_pickperson(set(), {2, 3}), None),
 ("pick: one credit", w.f_pickperson(set(), {3}), 3),
 ("sync", tuple(map(sorted, w.f_syncplan({(1, 2), (3, 4)}, [(50, (1, 2)), (51, (1, 2)), (52, (9, 9))]))), ([(3, 4)], [51, 52])),
 ("staging being loaded", bool(w.f_mergeskipreason(0, 10, 0)), True),
 ("half the rows would go", bool(w.f_mergeskipreason(9, 400, 1000)), True),
 ("first run", w.f_mergeskipreason(9, 5000, 0), ""),
]


class Cursor:
    """Answers the reads of f_mergewikipediaawards with one win of a person, records the writes."""
    def __init__(self):
        self.log, self.rows = [], []
    def execute(self, sql, args=None):
        self.log.append((sql, args))
        if args is not None:
            assert len(re.findall(r"%s", sql)) == len(args), sql
        self.rows = []
        if "WIKIPEDIA_LLM_READ" in sql:
            self.rows = [{"N": 3}]
        elif "FROM T_WC_T2S_WIKIPEDIA_AWARD" in sql and args == ("movie", "won"):
            self.rows = [res(who="Ann"), res(row=2)]
        elif "PAGE_LANG_LINK" in sql:
            self.rows = [{"NID": 0, "ID_PERSON": 7}]
        elif sql.startswith("SELECT ID_ROW, SOURCE") and f"FROM {MA}" in sql:
            self.rows = [{"ID_ROW": 60, "SOURCE": "wikipedia", "ID_MOVIE": 1, "ID_AWARD": 2, "AWARD_YEAR": None, "ID_CEREMONY_WIKIDATA": None}]
    def executemany(self, sql, rows):
        for r in rows:
            assert len(re.findall(r"%s", sql)) == len(r), sql
        self.log.append((sql, rows))
    def fetchone(self):
        return self.rows[0]
    def fetchall(self):
        return self.rows
    def close(self):
        pass


cur, calls = Cursor(), []
cp.connectioncp = types.SimpleNamespace(cursor=lambda: cur, commit=lambda: calls.append("commit"), rollback=lambda: calls.append("rollback"))
dry = w.f_mergewikipediaawards(True)
writes = [s for s, _ in cur.log if re.match(r"(INSERT INTO|DELETE FROM|UPDATE) T_WC", s)]
cases += [("dry run writes nothing", (writes, list(calls), dry["wanted"]), ([], [], 2))]
cur.log.clear()
out = w.f_mergewikipediaawards()
deletes = [(s, a) for s, a in cur.log if s.startswith("DELETE FROM")]
cases += [
 ("whole merge", (out["inserted"], out["deleted"], calls), (2, 1, ["commit"])),
 ("deletes only wikipedia rows", [("SOURCE = 'wikipedia'" in s, a) for s, a in deletes], [(True, [60])]),
]
helpers = open(os.path.join(ROOT, "tmdb_preprocess_helpers.py"), encoding="utf-8").read()
main = open(os.path.join(ROOT, "tmdb-movie-preprocess.py"), encoding="utf-8").read()
cases += [
 ("44 reads back without the wikipedia rows", helpers.count("WHERE ID_AWARD = %s AND SOURCE <> 'wikipedia' ORDER BY ID_ROW ASC"), 1),
 ("47 deletes without the wikipedia rows", len(re.findall(r"DELETE FROM T_WC_T2S_(?:MOVIE|SERIE|PERSON)_NOMINATION WHERE SOURCE <> 'wikipedia' AND ID_NOMINATION", main)), 3),
 ("47 has no other delete by pair", len(re.findall(r"DELETE FROM T_WC_T2S_(?:MOVIE|SERIE|PERSON)_NOMINATION WHERE", main)), 3),
 ("47 takes a pair over", main.count("'SOURCE': 'wikidata',"), 3),
 ("89 follows 47", "47: 'T2S_NOMINATION', 89: 'T2S_WIKIPEDIA_AWARD', 45:" in main, True),
]


def save(name, lines):
    with open(os.path.join(ROOT, "doc", "sql", name), "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")
    print("doc/sql/" + name + " written")


def write_sql():
    """The statements of the module, read-only: the reads in one file, the ranking in another."""
    out = ["-- WIKIPEDIA-CRAWLER-037, process 89: the reads and the ranking of f_mergewikipediaawards on the",
           "-- live base. Read-only (temporary tables). Generated by test-037-wikipedia-award-merge.py --sql.",
           "-- Only the first recipient of each result is looked up here, the process looks up all of them.", ""]
    parts = []
    for kind, table, wid in (("movie", "T_WC_T2S_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_SERIE", "ID_SERIE")):
        for result, d, did in (("won", "T_WC_T2S_AWARD", "ID_AWARD"), ("nominated", "T_WC_T2S_NOMINATION", "ID_NOMINATION")):
            parts.append(w.STR_RESULTS_SQL.format(id=wid, table=table, dict=d, dictid=did, dictname=did[3:] + "_NAME").replace("%s", f"'{kind}'", 1).replace("%s", f"'{result}'", 1))
    out += ["CREATE TEMPORARY TABLE TMP_RESULT AS" + "\nUNION ALL".join(parts) + ";", "",
            "SELECT KIND, RESULT, COUNT(*) AS RESULTS, SUM(RECIPIENTS IS NULL) AS FOR_THE_WORK FROM TMP_RESULT GROUP BY KIND, RESULT;", ""]
    cur.log.clear()
    w.f_resolvepersons(cur, [res(who="Ann")])
    sqls = [(q, a) for q, a in cur.log]
    out += [next(q for q, _ in sqls if q.startswith("CREATE TEMP")) + ";",
            "INSERT INTO tmp_wiki_award_name SELECT ROW_NUMBER() OVER (ORDER BY ID_WIKIDATA), ID_WIKIDATA, LANG, KIND, ID_WORK, NAME FROM (",
            "  SELECT DISTINCT ID_WIKIDATA, LANG, KIND, ID_WORK, LEFT(SUBSTRING_INDEX(RECIPIENTS, ' ; ', 1), 300) AS NAME FROM TMP_RESULT WHERE RECIPIENTS IS NOT NULL) x;",
            "SELECT 'names' AS STEP, COUNT(*) AS N FROM tmp_wiki_award_name;",
            "CREATE TEMPORARY TABLE TMP_L (NID INT NOT NULL, ID_PERSON INT NOT NULL, KEY (NID));",
            "CREATE TEMPORARY TABLE TMP_C (NID INT NOT NULL, ID_PERSON INT NOT NULL, KEY (NID));"]
    out += [q + ";" for q, _ in sqls if q.startswith("CREATE TEMP") and " AS SELECT " in q]
    for q, a in sqls:
        if q.startswith("SELECT DISTINCT t.NID"):
            target = "TMP_L" if a is None else "TMP_C"
            out.append(f"INSERT INTO {target} " + (q if a is None else q.replace("%s", f"'{a[0]}'")) + ";")
    out += ["SELECT 'one link' AS STEP, COUNT(*) AS N FROM (SELECT NID FROM TMP_L GROUP BY NID HAVING COUNT(*) = 1) x",
            "UNION ALL SELECT 'several links', COUNT(*) FROM (SELECT NID FROM TMP_L GROUP BY NID HAVING COUNT(*) > 1) x;",
            "SELECT 'one credit, no link' AS STEP, COUNT(*) AS N FROM (SELECT c.NID FROM TMP_C c LEFT JOIN TMP_L l ON l.NID = c.NID WHERE l.NID IS NULL GROUP BY c.NID HAVING COUNT(*) = 1) x;",
            "SELECT 'one link, also credited' AS STEP, COUNT(DISTINCT l.NID) AS N FROM TMP_L l JOIN TMP_C c ON c.NID = l.NID AND c.ID_PERSON = l.ID_PERSON;",
            "SELECT t.NAME, COUNT(*) AS NOT_FOUND FROM tmp_wiki_award_name t LEFT JOIN TMP_L l ON l.NID = t.NID LEFT JOIN TMP_C c ON c.NID = t.NID",
            "WHERE l.NID IS NULL AND c.NID IS NULL GROUP BY t.NAME ORDER BY NOT_FOUND DESC LIMIT 15;", ""]
    save("test-037-wikipedia-award-merge.sql", out)
    out = ["-- WIKIPEDIA-CRAWLER-037, process 89. Read-only (temporary tables). Generated by",
           "-- test-037-wikipedia-award-merge.py --sql, apart from the reads so that both run at once.", ""]
    out.append("-- The ranking, played on the Wikidata rows: it must give back the DISPLAY_ORDER of processes 44 and 47.")
    for table, (ent, _, _, _, did, _) in w.DICT_LINK.items():
        cur.log.clear()
        w.f_rankandcount(cur, table)
        q = next(q for q, _ in cur.log if q.startswith("CREATE TEMP")).replace("SOURCE = 'wikipedia'", "SOURCE = 'wikidata'")
        out += [q + ";", f"SELECT '{table}' AS LINK_TABLE, COUNT(*) AS LINKS, SUM(l.DISPLAY_ORDER <=> r.RK) AS SAME_RANK FROM {table} l "
                f"JOIN tmp_wiki_award_rank r ON r.{did} = l.{did} AND r.{ent} = l.{ent};", "DROP TEMPORARY TABLE tmp_wiki_award_rank;"]
    save("test-037-wikipedia-award-rank.sql", out)


if "--sql" in sys.argv:
    write_sql()
bad = 0
for name, value, want in cases:
    if value != want:
        bad += 1
        print("FAIL", name, "\n  got ", value, "\n  want", want)
print(f"{len(cases) - bad} of {len(cases)} cases pass")
sys.exit(1 if bad else 0)
