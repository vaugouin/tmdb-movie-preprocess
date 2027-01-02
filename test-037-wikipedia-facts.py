"""Offline test of the carry of causes of death and filming places (tmdb_preprocess_wikipedia_facts.py),
on SQLite, without the database:  uv run --no-project python test-037-wikipedia-facts.py

The MariaDB spellings SQLite does not know (INSERT IGNORE, DELETE and UPDATE with a join, CURDATE)
are rewritten here; the conditions, which hold the rules, are played as written."""
import re
import sqlite3

import tmdb_preprocess_wikipedia_facts as wf


def f_sqlite(strsql):
    strsql = strsql.replace("INSERT IGNORE", "INSERT OR IGNORE").replace("CURDATE()", "'d'").replace("NOW()", "'t'")
    strsql = strsql.replace("DROP TEMPORARY TABLE", "DROP TABLE").replace("CREATE TEMPORARY TABLE", "CREATE TABLE")
    strsql = re.sub(r"\) DEFAULT CHARSET=.*", ")", strsql)
    m = re.match(r"DELETE (\w+) FROM (\w+) \1\n(.*)", strsql, re.S)
    if m:
        strsql = f"DELETE FROM {m[2]} WHERE rowid IN (SELECT {m[1]}.rowid FROM {m[2]} {m[1]}\n{m[3]})"
    m = re.match(r"UPDATE (\w+) (\w)\nINNER JOIN (\(.*?\) c) ON .*?\nSET", strsql, re.S)
    if m:
        strsql = f"UPDATE {m[1]} SET PERSON_COUNT = (SELECT c.N FROM {m[3]} WHERE c.ID_DEATH = {m[1]}.ID_DEATH)"
    return strsql


db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE T_WC_T2S_PERSON (ID_PERSON, ID_WIKIDATA, DEATHDAY, DEATH_YEAR, DELETED);
CREATE TABLE T_WC_T2S_DEATH (ID_DEATH, ID_WIKIDATA, DEATH_SOURCE, PERSON_COUNT, DELETED);
CREATE TABLE T_WC_T2S_PERSON_DEATH (ID_ROW INTEGER PRIMARY KEY, ID_PERSON, ID_DEATH, SOURCE DEFAULT 'wikidata', DELETED, DAT_CREAT, TIM_UPDATED);
CREATE TABLE T_WC_T2S_WIKIPEDIA_DEATH (ID_WIKIDATA, DEATH_ID_WIKIDATA, DEATH_SOURCE, DELETED);
INSERT INTO T_WC_T2S_PERSON VALUES (1,'Q1','1990-01-01',1990,0),(2,'Q2','1991-01-01',1991,0),(3,'Q3',NULL,NULL,0),(4,'Q4',NULL,1950,0),(5,'Q5','1999-01-01',1999,0);
-- 10 cancer and 11 pneumonia are causes, 20 suicide and 21 natural causes are manners; 'Q30' is both.
INSERT INTO T_WC_T2S_DEATH VALUES (10,'Q10','P509',1,0),(11,'Q11','P509',1,0),(20,'Q20','P1196',0,0),(21,'Q21','P1196',1,0),(30,'Q30','P509',0,0),(31,'Q30','P1196',0,0);
INSERT INTO T_WC_T2S_PERSON_DEATH (ID_PERSON, ID_DEATH, SOURCE) VALUES (1,10,'wikidata'),(5,11,'wikipedia'),(2,21,'wikipedia');
INSERT INTO T_WC_T2S_WIKIPEDIA_DEATH VALUES ('Q1','Q11','P509',0),('Q1','Q20','P1196',0),('Q2','Q10','P509',0),('Q2','Q11','P509',0),('Q2','Q21','P1196',0),
  ('Q3','Q10','P509',0),('Q4','Q30','P1196',0),('Q4',NULL,NULL,0),('Q5','Q11','P509',1);
""")
for _ in range(2):  # a second run changes nothing
    for strname, strsql in wf.f_wikipediadeathsteps():
        db.execute(f_sqlite(strsql))
    rows = set(db.execute("SELECT ID_PERSON, ID_DEATH, SOURCE FROM T_WC_T2S_PERSON_DEATH"))
    assert rows == {
        (1, 10, "wikidata"),      # Wikidata gives a cause: the page's pneumonia is not added...
        (1, 20, "wikipedia"),     # ...but it gives no manner, so the page's one is
        (2, 10, "wikipedia"), (2, 11, "wikipedia"), (2, 21, "wikipedia"),
        (4, 31, "wikipedia"),     # the manner of that item, not the cause of the same item
    }, rows                       # 3 is not known to be dead; the row of 5 is no longer given
assert dict(db.execute("SELECT ID_DEATH, PERSON_COUNT FROM T_WC_T2S_DEATH WHERE ID_DEATH IN (10, 20, 31)")) == {10: 2, 20: 1, 31: 1}

db.executescript("""
CREATE TABLE T_WC_T2S_SERIE (ID_SERIE, ID_WIKIDATA);
CREATE TABLE T_WC_T2S_LOCATION_BUILD (ID_LOCATION, ID_WIKIDATA, DELETED);
CREATE TABLE T_WC_T2S_SERIE_LOCATION_BUILD (ID_SERIE, ID_LOCATION, LOCATION_ROLE, SOURCE DEFAULT 'wikidata', DELETED, DAT_CREAT, TIM_UPDATED, UNIQUE (ID_SERIE, ID_LOCATION, LOCATION_ROLE));
CREATE TABLE T_WC_T2S_WIKIPEDIA_PLACE (ID_WIKIDATA, ITEM_TYPE, LANG, LOCATION_ID_WIKIDATA, DELETED);
INSERT INTO T_WC_T2S_SERIE VALUES (1,'Q1'),(2,'Q2');
INSERT INTO T_WC_T2S_LOCATION_BUILD VALUES (7,'Q7',0),(8,'Q8',0),(9,'Q9',1);
INSERT INTO T_WC_T2S_SERIE_LOCATION_BUILD (ID_SERIE, ID_LOCATION, LOCATION_ROLE) VALUES (1,7,'filming'),(1,8,'narrative');
INSERT INTO T_WC_T2S_WIKIPEDIA_PLACE VALUES ('Q1','serie','en','Q7',0),('Q1','serie','en','Q8',0),('Q1','serie','fr','Q8',0),('Q2','serie','en','Q9',0),('Q2','serie','en',NULL,0),('Q2','movie','en','Q7',0);
""")
db.execute(f_sqlite(wf.f_wikipediaplacesql("SERIE")))
rows = set(db.execute("SELECT ID_SERIE, ID_LOCATION, LOCATION_ROLE, SOURCE FROM T_WC_T2S_SERIE_LOCATION_BUILD"))
assert rows == {(1, 7, "filming", "wikidata"), (1, 8, "narrative", "wikidata"), (1, 8, "filming", "wikipedia")}, rows
print("wikipedia facts: all checks passed")
