"""Process 88, T2S_OCCUPATION: the occupations of the persons (TMDB-MOVIE-PREPROCESS-013).

One row of T_WC_T2S_OCCUPATION per Wikidata item that is the occupation (P106) of at least one
person of T_WC_T2S_PERSON, and one row of T_WC_T2S_PERSON_OCCUPATION per (person, occupation).

WHAT IS KEPT. Every P106 statement that is neither deleted nor of rank 'deprecated'. The 'normal'
statements stay even when the person has a 'preferred' one: "best rank only", the usual Wikidata
rule, would drop "politician" from an actor whose preferred occupation is "actor", and the point
of this table is to hold what the TMDb department (KNOWN_FOR_DEPARTMENT) does not say. No
hierarchy: a "film actor" is not also written as "actor" unless Wikidata says both.

DISPLAY_ORDER of a link: the preferred occupations of the person first, then the most common
occupations of the base. It is NOT the order of the Wikidata page: wikidata-crawler leaves
T_WC_WIKIDATA_STATEMENT.DISPLAY_ORDER at NULL, so that order is not in the base.

ID_OCCUPATION IS STABLE. The tables are rebuilt in full in _BUILD copies, swapped by one atomic
RENAME. CREATE TABLE ... LIKE does not carry the AUTO_INCREMENT counter, so a single INSERT would
renumber every occupation each night, silently. Hence three inserts: known occupations keep their
id, those nobody holds any more stay with DELETED = 1 so that their number is never given again,
new ones are numbered above the previous maximum. ID_ROW of the link table is not an identifier.
"""
from datetime import datetime

import citizenphil as cp
from tmdb_preprocess_helpers import TUPLE_LATIN_LABEL_LANGUAGES, f_readwithoutlocking

STR_OCCUPATION_TABLE = "T_WC_T2S_OCCUPATION"
STR_PERSON_OCCUPATION_TABLE = "T_WC_T2S_PERSON_OCCUPATION"
STR_WD_PROPERTY_OCCUPATION = "P106"

STR_OCCUPATION_DDL = """
CREATE TABLE IF NOT EXISTS T_WC_T2S_OCCUPATION (
  ID_OCCUPATION int(11) NOT NULL AUTO_INCREMENT,
  ID_WIKIDATA varchar(50) NOT NULL,
  OCCUPATION_NAME varchar(250) DEFAULT NULL,
  OCCUPATION_NAME_FR varchar(250) DEFAULT NULL,
  OVERVIEW mediumtext DEFAULT NULL,
  OVERVIEW_FR mediumtext DEFAULT NULL,
  DELETED int(5) DEFAULT NULL,
  DISPLAY_ORDER int(5) DEFAULT NULL,
  ID_CREATOR int(5) DEFAULT NULL,
  DAT_CREAT date DEFAULT NULL,
  ID_OWNER int(5) DEFAULT NULL,
  TIM_UPDATED datetime DEFAULT NULL,
  ID_USER_UPDATED int(5) DEFAULT NULL,
  PERSON_COUNT int(11) DEFAULT NULL,
  POPULARITY double DEFAULT NULL,
  WIKIPEDIA_MAIN_IMAGE_URL varchar(1000) DEFAULT NULL,
  WIKIPEDIA_MAIN_IMAGE_URL_FR varchar(1000) DEFAULT NULL,
  PRIMARY KEY (ID_OCCUPATION),
  UNIQUE KEY UK_T2S_OCCUPATION_ID_WIKIDATA (ID_WIKIDATA),
  KEY OCCUPATION_NAME (OCCUPATION_NAME),
  KEY OCCUPATION_NAME_FR (OCCUPATION_NAME_FR),
  KEY DELETED (DELETED),
  KEY PERSON_COUNT (PERSON_COUNT),
  KEY POPULARITY (POPULARITY),
  KEY TIM_UPDATED (TIM_UPDATED)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

STR_PERSON_OCCUPATION_DDL = """
CREATE TABLE IF NOT EXISTS T_WC_T2S_PERSON_OCCUPATION (
  ID_ROW int(11) NOT NULL AUTO_INCREMENT,
  ID_PERSON int(11) NOT NULL,
  ID_OCCUPATION int(11) NOT NULL,
  DELETED int(5) DEFAULT NULL,
  DISPLAY_ORDER int(5) DEFAULT NULL,
  ID_CREATOR int(5) DEFAULT NULL,
  DAT_CREAT date DEFAULT NULL,
  ID_OWNER int(5) DEFAULT NULL,
  TIM_UPDATED datetime DEFAULT NULL,
  ID_USER_UPDATED int(5) DEFAULT NULL,
  PRIMARY KEY (ID_ROW),
  UNIQUE KEY UK_T2S_PERSON_OCCUPATION (ID_PERSON, ID_OCCUPATION),
  KEY IDX_T2S_PERSON_OCCUPATION_OCCUPATION (ID_OCCUPATION, ID_PERSON),
  KEY DELETED (DELETED)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


def _f_occupationstep(cursor, strstep, strsql, params=None):
    """Run one step, naming it first so that a failure says which statement died.
    Returns the row count."""
    print(f"88:   {strstep} ...", flush=True)
    cursor.execute(strsql, params)
    return cursor.rowcount


def _f_occupationlabel(strcolumn, strlang):
    return f"NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.{strcolumn}, '$.\"{strlang}\"')), '')"


def f_buildoccupationtables():
    """Rebuild T_WC_T2S_OCCUPATION and T_WC_T2S_PERSON_OCCUPATION, in full, in SQL only.

    Creates the two tables on the first run. Raises, leaving the served tables as they were, when
    no person has an occupation: that means empty source tables, never a real state.
    Returns a dictionary of counts.
    """
    connection = cp.connectioncp
    cursor = connection.cursor()
    arrresult = {}
    dtmnow = datetime.now(cp.paris_tz)
    strnow = dtmnow.strftime("%Y-%m-%d %H:%M:%S")
    strtoday = dtmnow.strftime("%Y-%m-%d")
    strbuild = STR_OCCUPATION_TABLE + "_BUILD"
    strlinkbuild = STR_PERSON_OCCUPATION_TABLE + "_BUILD"
    try:
        cursor.execute("SET SESSION innodb_lock_wait_timeout = 120")
        f_readwithoutlocking(cursor, "88")
        cursor.execute(STR_OCCUPATION_DDL)
        cursor.execute(STR_PERSON_OCCUPATION_DDL)
        connection.commit()

        # --- 0. The pairs, then the occupations they name ----------------------
        cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_person_occupation")
        cursor.execute(
            "CREATE TEMPORARY TABLE tmp_person_occupation ("
            " ID_PERSON INT NOT NULL, ID_WIKIDATA VARCHAR(50) NOT NULL, IS_PREFERRED TINYINT NOT NULL,"
            " PRIMARY KEY (ID_PERSON, ID_WIKIDATA), KEY ID_WIKIDATA (ID_WIKIDATA)"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
        # STRAIGHT_JOIN from the persons: P106 is one of the most frequent properties, and an
        # optimizer with stale statistics may start from its index and read the whole of it.
        # GROUP BY: Wikidata may state the same occupation twice, for two periods.
        arrresult["pairs"] = _f_occupationstep(cursor, "0a. INSERT the (person, occupation) pairs", (
            "INSERT INTO tmp_person_occupation (ID_PERSON, ID_WIKIDATA, IS_PREFERRED)\n"
            "SELECT p.ID_PERSON, iv.ID_ITEM, COALESCE(MAX(st.`RANK` = 'preferred'), 0)\n"
            "FROM T_WC_T2S_PERSON p\n"
            "STRAIGHT_JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = p.ID_WIKIDATA\n"
            f"  AND st.ID_PROPERTY = '{STR_WD_PROPERTY_OCCUPATION}'\n"
            "STRAIGHT_JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
            "WHERE COALESCE(p.DELETED, 0) = 0 AND p.ID_WIKIDATA IS NOT NULL AND p.ID_WIKIDATA <> ''\n"
            "  AND COALESCE(st.DELETED, 0) = 0 AND COALESCE(st.`RANK`, 'normal') <> 'deprecated'\n"
            "  AND iv.ID_ITEM <> ''\n"
            "GROUP BY p.ID_PERSON, iv.ID_ITEM"))
        connection.commit()
        if not arrresult["pairs"]:
            raise RuntimeError("no person has a P106 occupation: Wikidata or person tables empty, no swap")

        cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_occupation")
        cursor.execute(
            "CREATE TEMPORARY TABLE tmp_occupation ("
            " ID_WIKIDATA VARCHAR(50) NOT NULL PRIMARY KEY, PERSON_COUNT INT NOT NULL, POPULARITY DOUBLE NULL,"
            " NAME_EN VARCHAR(250) NULL, NAME_FR VARCHAR(250) NULL,"
            " OVERVIEW MEDIUMTEXT NULL, OVERVIEW_FR MEDIUMTEXT NULL"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
        # POPULARITY: average of the persons, the convention of T_WC_T2S_GROUP.
        _f_occupationstep(cursor, "0b. INSERT the occupations with their counts", (
            "INSERT INTO tmp_occupation (ID_WIKIDATA, PERSON_COUNT, POPULARITY)\n"
            "SELECT po.ID_WIKIDATA, COUNT(*), AVG(p.POPULARITY)\n"
            "FROM tmp_person_occupation po\n"
            "INNER JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = po.ID_PERSON\n"
            "GROUP BY po.ID_WIKIDATA"))
        strfallback = ", ".join(_f_occupationlabel("LABELS_JSON", l) for l in TUPLE_LATIN_LABEL_LANGUAGES)
        _f_occupationstep(cursor, "0c. UPDATE the names and descriptions", (
            "UPDATE tmp_occupation o\n"
            "INNER JOIN T_WC_WIKIDATA_ITEM wi ON wi.ID_WIKIDATA = o.ID_WIKIDATA\n"
            f"SET o.NAME_EN = LEFT(COALESCE({_f_occupationlabel('LABELS_JSON', 'en')}, NULLIF(wi.LABEL_EN, ''), {strfallback}), 250),\n"
            f"    o.NAME_FR = LEFT(COALESCE({_f_occupationlabel('LABELS_JSON', 'fr')}, {_f_occupationlabel('LABELS_JSON', 'mul')}), 250),\n"
            f"    o.OVERVIEW = COALESCE({_f_occupationlabel('DESCRIPTIONS_JSON', 'en')}, NULLIF(wi.DESCRIPTION_EN, '')),\n"
            f"    o.OVERVIEW_FR = {_f_occupationlabel('DESCRIPTIONS_JSON', 'fr')}"))
        connection.commit()

        # --- 1. The entity, in three inserts so that ID_OCCUPATION never moves ---
        cursor.execute(f"DROP TABLE IF EXISTS {strbuild}")
        cursor.execute(f"CREATE TABLE {strbuild} LIKE {STR_OCCUPATION_TABLE}")
        connection.commit()
        strcolumns = ("ID_WIKIDATA, OCCUPATION_NAME, OCCUPATION_NAME_FR, OVERVIEW, OVERVIEW_FR, "
                      "PERSON_COUNT, POPULARITY, DELETED, TIM_UPDATED")
        # OCCUPATION_NAME_FR falls back to the English name, as for locations and source works: a
        # NULL would hide the occupation from every French question. OVERVIEW_FR has no fallback.
        strvalues = ("o.ID_WIKIDATA, o.NAME_EN, COALESCE(o.NAME_FR, o.NAME_EN), o.OVERVIEW, o.OVERVIEW_FR, "
                     "o.PERSON_COUNT, o.POPULARITY, 0, %s")
        arrresult["kept"] = _f_occupationstep(cursor, "1a. INSERT the known occupations (ID_OCCUPATION kept)", (
            f"INSERT INTO {strbuild} (ID_OCCUPATION, {strcolumns}, DAT_CREAT,\n"
            "    WIKIPEDIA_MAIN_IMAGE_URL, WIKIPEDIA_MAIN_IMAGE_URL_FR)\n"
            f"SELECT old.ID_OCCUPATION, {strvalues}, COALESCE(old.DAT_CREAT, %s),\n"
            "    old.WIKIPEDIA_MAIN_IMAGE_URL, old.WIKIPEDIA_MAIN_IMAGE_URL_FR\n"
            "FROM tmp_occupation o\n"
            f"INNER JOIN {STR_OCCUPATION_TABLE} old ON old.ID_WIKIDATA = o.ID_WIKIDATA"), (strnow, strtoday))
        arrresult["deleted"] = _f_occupationstep(cursor, "1b. INSERT the occupations nobody holds any more (DELETED = 1)", (
            f"INSERT INTO {strbuild} (ID_OCCUPATION, {strcolumns}, DAT_CREAT,\n"
            "    WIKIPEDIA_MAIN_IMAGE_URL, WIKIPEDIA_MAIN_IMAGE_URL_FR)\n"
            "SELECT old.ID_OCCUPATION, old.ID_WIKIDATA, old.OCCUPATION_NAME, old.OCCUPATION_NAME_FR,\n"
            "    old.OVERVIEW, old.OVERVIEW_FR, 0, NULL, 1,\n"
            "    CASE WHEN old.DELETED = 1 THEN old.TIM_UPDATED ELSE %s END, old.DAT_CREAT,\n"
            "    old.WIKIPEDIA_MAIN_IMAGE_URL, old.WIKIPEDIA_MAIN_IMAGE_URL_FR\n"
            f"FROM {STR_OCCUPATION_TABLE} old\n"
            "LEFT JOIN tmp_occupation o ON o.ID_WIKIDATA = old.ID_WIKIDATA\n"
            "WHERE o.ID_WIKIDATA IS NULL"), (strnow,))
        connection.commit()
        cursor.execute(f"SELECT COALESCE(MAX(ID_OCCUPATION), 0) + 1 AS NEXT_ID FROM {STR_OCCUPATION_TABLE}")
        lngnextid = int(cursor.fetchone()["NEXT_ID"])
        cursor.execute(f"ALTER TABLE {strbuild} AUTO_INCREMENT = {lngnextid}")
        # Most common first: on the first run, actor and film director get the lowest numbers.
        arrresult["new"] = _f_occupationstep(cursor, f"1c. INSERT the new occupations (ID_OCCUPATION from {lngnextid})", (
            f"INSERT INTO {strbuild} ({strcolumns}, DAT_CREAT)\n"
            f"SELECT {strvalues}, %s\n"
            "FROM tmp_occupation o\n"
            f"LEFT JOIN {STR_OCCUPATION_TABLE} old ON old.ID_WIKIDATA = o.ID_WIKIDATA\n"
            "WHERE old.ID_OCCUPATION IS NULL\n"
            "ORDER BY o.PERSON_COUNT DESC, o.ID_WIKIDATA"), (strnow, strtoday))
        connection.commit()
        arrresult["occupations"] = arrresult["kept"] + arrresult["new"]

        # --- 2. The links ---------------------------------------------------------
        cursor.execute(f"DROP TABLE IF EXISTS {strlinkbuild}")
        cursor.execute(f"CREATE TABLE {strlinkbuild} LIKE {STR_PERSON_OCCUPATION_TABLE}")
        connection.commit()
        arrresult["links"] = _f_occupationstep(cursor, "2. INSERT the person links", (
            f"INSERT INTO {strlinkbuild} (ID_PERSON, ID_OCCUPATION, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED)\n"
            "SELECT po.ID_PERSON, b.ID_OCCUPATION,\n"
            "    ROW_NUMBER() OVER (PARTITION BY po.ID_PERSON\n"
            "                       ORDER BY po.IS_PREFERRED DESC, b.PERSON_COUNT DESC, b.ID_OCCUPATION),\n"
            "    0, %s, %s\n"
            "FROM tmp_person_occupation po\n"
            f"INNER JOIN {strbuild} b ON b.ID_WIKIDATA = po.ID_WIKIDATA"), (strtoday, strnow))
        connection.commit()
        if arrresult["links"] != arrresult["pairs"]:
            raise RuntimeError(f"{arrresult['links']} links written for {arrresult['pairs']} pairs read: no swap")

        cursor.execute(f"SELECT COUNT(DISTINCT ID_PERSON) AS C FROM {strlinkbuild}")
        arrresult["persons"] = int(cursor.fetchone()["C"])
        cursor.execute("SELECT COALESCE(SUM(NAME_EN IS NULL), 0) AS NO_NAME, COALESCE(SUM(NAME_FR IS NULL), 0) AS NO_FR "
                       "FROM tmp_occupation")
        arrrow = cursor.fetchone()
        arrresult["without_name"] = int(arrrow["NO_NAME"])
        arrresult["without_name_fr"] = int(arrrow["NO_FR"])

        # --- 3. The swap, one atomic RENAME of the two tables ------------------
        arrtables = (STR_OCCUPATION_TABLE, STR_PERSON_OCCUPATION_TABLE)
        for strtable in arrtables:
            cursor.execute(f"DROP TABLE IF EXISTS {strtable}_OLD")
        _f_occupationstep(cursor, "3. RENAME the two tables", "RENAME TABLE " + ", ".join(
            f"{t} TO {t}_OLD, {t}_BUILD TO {t}" for t in arrtables))
        for strtable in arrtables:
            cursor.execute(f"DROP TABLE IF EXISTS {strtable}_OLD")
        cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_person_occupation")
        cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_occupation")
        connection.commit()
        return arrresult
    finally:
        cursor.close()
