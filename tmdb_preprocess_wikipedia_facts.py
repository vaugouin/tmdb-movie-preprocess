"""Filming places and causes of death read by Claude in the Wikipedia pages, carried into the link
tables of T2S with SOURCE = 'wikipedia' (steps of processes 72 and 46, WIKIPEDIA-CRAWLER-037).

WHERE THE ROWS COME FROM. section_facts_run.py of wikipedia-crawler has Claude read the filming
sections of the movie and series pages and the death sections of the person pages
(T_WC_T2S_WIKIPEDIA_PLACE, T_WC_T2S_WIKIPEDIA_DEATH: one row per fact as the page states it, with the
quote, and the item of the place or cause when it is one we hold). Only matched rows are carried.

FILMING PLACES (process 72). The link tables are rebuilt from nothing every night: one INSERT IGNORE
per table, after the Wikidata links (P915) and before the counters. Where Wikidata already gives the
place, its row stays, with SOURCE 'wikidata'.

CAUSES OF DEATH (process 46). Wikipedia only fills a gap: a cause goes to a person without any cause
from Wikidata (P509), a manner (suicide, natural causes...) to a person without any manner (P1196).
Adding to what Wikidata says would mostly repeat it in other words: its list holds "myocardial
infarction", "acute myocardial infarction", "heart attack" and "cardiac arrest". And only a person
known to be dead takes one (DEATHDAY or DEATH_YEAR), against a page read wrongly.
The table is synchronised: a row Wikipedia no longer gives, or that Wikidata now covers, goes.

Both need the migration wikipedia-crawler/doc/sql/migration-wikipedia-section-facts.sql. Without it
the steps are skipped and say so, and the processes do what they did before.
"""
STR_SOURCE_WIKIPEDIA = "wikipedia"
STR_MIGRATION = "wikipedia-crawler/doc/sql/migration-wikipedia-section-facts.sql"


def f_factsschemamissing(cursor, strlinktable, strfacttable):
    """What the database lacks for the carry, "" when all is there and the fact table is filled."""
    cursor.execute(
        "SELECT COALESCE(SUM(TABLE_NAME = %s AND COLUMN_NAME = 'SOURCE'), 0) AS LINK_SOURCE, COALESCE(SUM(TABLE_NAME = %s), 0) AS FACT_COLUMNS "
        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (%s, %s)",
        (strlinktable, strfacttable, strlinktable, strfacttable))
    arrrow = cursor.fetchone()
    if not int(arrrow["LINK_SOURCE"]):
        return f"{strlinktable}.SOURCE missing ({STR_MIGRATION} not applied)"
    if not int(arrrow["FACT_COLUMNS"]):
        return f"{strfacttable} missing ({STR_MIGRATION} not applied)"
    cursor.execute(f"SELECT COUNT(*) AS N FROM {strfacttable}")
    return "" if cursor.fetchone()["N"] else f"{strfacttable} is empty"


def f_wikipediaplacesql(strmajor):
    """Process 72: the filming places of the movies (MOVIE) or series (SERIE), into the link table
    under construction. Both languages are read, and the two pages may give the same place: DISTINCT."""
    strid = "ID_" + strmajor
    return (
        f"INSERT IGNORE INTO T_WC_T2S_{strmajor}_LOCATION_BUILD\n"
        f"    ({strid}, ID_LOCATION, LOCATION_ROLE, SOURCE, DELETED, DAT_CREAT, TIM_UPDATED)\n"
        f"SELECT DISTINCT w.{strid}, loc.ID_LOCATION, 'filming', '{STR_SOURCE_WIKIPEDIA}', 0, CURDATE(), NOW()\n"
        "FROM T_WC_T2S_WIKIPEDIA_PLACE x\n"
        f"INNER JOIN T_WC_T2S_{strmajor} w ON w.ID_WIKIDATA = x.ID_WIKIDATA\n"
        "INNER JOIN T_WC_T2S_LOCATION_BUILD loc ON loc.ID_WIKIDATA = x.LOCATION_ID_WIKIDATA AND loc.DELETED = 0\n"
        f"WHERE x.ITEM_TYPE = '{strmajor.lower()}' AND x.LOCATION_ID_WIKIDATA IS NOT NULL AND COALESCE(x.DELETED, 0) = 0")


def f_wikipediadeathsteps():
    """Process 46, once the Wikidata links are written: the statements in order, as (name, SQL)."""
    return [
        ("drop the work table", "DROP TEMPORARY TABLE IF EXISTS tmp_wiki_death"),
        ("create the work table",
         "CREATE TEMPORARY TABLE tmp_wiki_death (ID_PERSON INT NOT NULL, ID_DEATH INT NOT NULL, DEATH_SOURCE VARCHAR(20) NOT NULL, "
         "PRIMARY KEY (ID_PERSON, ID_DEATH)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"),
        ("what the pages give",
         "INSERT IGNORE INTO tmp_wiki_death\n"
         "SELECT p.ID_PERSON, d.ID_DEATH, d.DEATH_SOURCE\n"
         "FROM T_WC_T2S_WIKIPEDIA_DEATH x\n"
         "INNER JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = x.ID_WIKIDATA\n"
         "INNER JOIN T_WC_T2S_DEATH d ON d.ID_WIKIDATA = x.DEATH_ID_WIKIDATA AND d.DEATH_SOURCE = x.DEATH_SOURCE\n"
         "WHERE COALESCE(x.DELETED, 0) = 0 AND COALESCE(p.DELETED, 0) = 0 AND COALESCE(d.DELETED, 0) = 0\n"
         "  AND (p.DEATHDAY IS NOT NULL OR COALESCE(p.DEATH_YEAR, 0) > 0)"),
        ("not where Wikidata gives one of the same kind",
         "DELETE t FROM tmp_wiki_death t\n"
         "INNER JOIN T_WC_T2S_PERSON_DEATH pd ON pd.ID_PERSON = t.ID_PERSON AND pd.SOURCE = 'wikidata'\n"
         "INNER JOIN T_WC_T2S_DEATH d ON d.ID_DEATH = pd.ID_DEATH AND d.DEATH_SOURCE = t.DEATH_SOURCE"),
        ("rows no longer given",
         "DELETE pd FROM T_WC_T2S_PERSON_DEATH pd\n"
         "LEFT JOIN tmp_wiki_death t ON t.ID_PERSON = pd.ID_PERSON AND t.ID_DEATH = pd.ID_DEATH\n"
         f"WHERE pd.SOURCE = '{STR_SOURCE_WIKIPEDIA}' AND t.ID_PERSON IS NULL"),
        ("new rows",
         "INSERT INTO T_WC_T2S_PERSON_DEATH (ID_PERSON, ID_DEATH, SOURCE, DELETED, DAT_CREAT, TIM_UPDATED)\n"
         f"SELECT t.ID_PERSON, t.ID_DEATH, '{STR_SOURCE_WIKIPEDIA}', 0, CURDATE(), NOW()\n"
         "FROM tmp_wiki_death t\n"
         "LEFT JOIN T_WC_T2S_PERSON_DEATH pd ON pd.ID_PERSON = t.ID_PERSON AND pd.ID_DEATH = t.ID_DEATH\n"
         "WHERE pd.ID_ROW IS NULL"),
        # The process counts the Wikidata persons of a cause as it goes: the persons added here are
        # counted once at the end, for every cause.
        ("persons per cause",
         "UPDATE T_WC_T2S_DEATH d\n"
         "INNER JOIN (SELECT ID_DEATH, COUNT(DISTINCT ID_PERSON) AS N FROM T_WC_T2S_PERSON_DEATH GROUP BY ID_DEATH) c ON c.ID_DEATH = d.ID_DEATH\n"
         "SET d.PERSON_COUNT = c.N WHERE COALESCE(d.PERSON_COUNT, -1) <> c.N"),
        ("drop the work table", "DROP TEMPORARY TABLE IF EXISTS tmp_wiki_death"),
    ]


def f_wikipediadeathcarry(cursor, connection, steps=None):
    """Play the steps in one transaction. Returns {step name: rows}. On an error the carry is undone
    and reported, and the process goes on: it only complements the Wikidata links."""
    arrcounts = {}
    connection.commit()
    try:
        for strname, strsql in steps or f_wikipediadeathsteps():
            cursor.execute(strsql)
            arrcounts[strname] = cursor.rowcount
            print(f"46: wikipedia causes, {strname}: {cursor.rowcount}")
        connection.commit()
    except Exception as carryerror:
        connection.rollback()
        arrcounts["error"] = f"{type(carryerror).__name__}: {carryerror}"
        print("46: causes of death from Wikipedia FAILED, undone: " + arrcounts["error"])
    return arrcounts
