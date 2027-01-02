# -*- coding: utf-8 -*-
"""Process 82, T2S_CHARACTER: characters as an entity (TMDB-MOVIE-PREPROCESS-079).

WHAT A CHARACTER IS HERE. One row of T_WC_T2S_CHARACTER per character Wikidata ties to a
T2S film or series, by one of three statements: the P453 "character role" qualifier of a
cast statement (P161 cast member, P725 voice actor), P674 "characters" on the work, P1441
"present in work" on the character. TMDb gives no identity to a character, only a credit
string per actor ("Joker / Jack Napier", "Major Boothroyd"): comparing a name to that
string misses every credit spelled otherwise and returns homonyms (a gang member nicknamed
Joker in Police Story 2). The Wikidata item is the identity, the TMDb credits of the same
work and actor supply the spellings.

THE FACT EVERYTHING DERIVES FROM is the triple (work, character, person), stored in
T_WC_T2S_MOVIE_CHARACTER and T_WC_T2S_SERIE_CHARACTER with where it comes from (LINK_SOURCE):
  role      Wikidata names the work, the actor and the character (P453);
  credit    Wikidata names the work, and a TMDb cast credit of that work carries a name of
            the character: the actor comes from TMDb;
  spelling  a TMDb cast credit, in a work Wikidata does not name, under a spelling that
            belongs to this character alone (see IS_SAFE below);
  actor     a TMDb cast credit, in any work, of an actor Wikidata already names in a role
            of the character, spelled as a label of it once the leading article is dropped:
            Chaplin is the Tramp in two films for Wikidata, and his credits "Tramp", "A Tramp"
            and "The Tramp" elsewhere are the same character (FASTAPI-TEXT2SQL-403);
  work      Wikidata names the work and no actor could be found (ID_PERSON = 0).
  model     a TMDb cast credit Claude judged to be the character (process 83), applied once
            ARR_CHARACTER_VERDICT_APPLIED lists "spread".
T_WC_T2S_PERSON_CHARACTER (one row per actor and character) is derived from them.

FOLDING. Wikidata often has one item per version of a character: five items for the Joker,
thirteen for Batman, Christian Bale's role in The Dark Knight pointing at an item labelled
"Bruce Wayne". Two items become one character when Wikidata ties them (based on, derivative
work, said to be the same as, alternate universe counterpart, fictional analog of) AND they
share a name: same normalised label once a parenthesis is removed ("Robin Hood (Once Upon a
Time)") or, under a property that says "a version of", the label of one among the aliases of
the other or the label of an item already folded into the other. The name test is what keeps
Gregory House out of Sherlock Holmes (he is "based on" him). An item folded through another
one, and neither tied to the main item nor named like it, is given back its own character:
Irene Adler is an alias of the Moriarty of one series, not Professor Moriarty. Tried and
removed on 2026-12-12: containment of one label in the other (it folded Arsene Lupin into
his grandson Lupin III), and aliases under "said to be the same as" (a disguise is one). Measured on 2026-12-12
(doc/sql/test-079-fold-and-classes-20261212.txt): of 983 "based on" pairs between two
characters, 438 share a label and 207 an alias. P1889 "different from" forbids a fold. The
main item of a character is the one with the most works; once chosen it stays the main item
(its Q-id is the identity CHARACTER_UID), so that ID_CHARACTER never moves.

WHAT STAYS OUT (decision of 2026-10-07, measured again on 2026-12-12: 341 items, 913 work
links). The item "self" (an actor credited as himself), items that are a given name, a
family name, a profession, a role, a kinship, a title, a disambiguation page or a list, and
cache-only items that are classes (a P279 statement and no P31: "leading actor", "man").
An item that also carries a class of real character or of human is kept (Pythagoras is a
human whose item is also typed as a given name). Real persons portrayed are characters, with
IS_REAL_PERSON = 1 and the hop to T_WC_T2S_PERSON when the person is there.

SET-BASED, IN SQL ONLY, on the pattern of processes 72 and 73: working tables are temporary,
the six served tables are rebuilt in _BUILD copies swapped by one atomic RENAME, and
ID_CHARACTER is kept stable by three inserts (known characters keep their id, a character
that left the perimeter stays with DELETED = 1, a new one gets a number above every number
ever given).

THE STATEMENTS ARE RETURNED, NOT EXECUTED, by f_charactersteps(), so that the dry run
(test-079-character-build.py) plays the very same text against temporary copies of the six
tables. For that reason NO STATEMENT NAMES A TABLE TWICE: MariaDB cannot open a temporary
table twice in one statement. Where a table must meet itself, a copy is made first
(tmp_chr_item2, tmp_chr_best2).
"""
import citizenphil as cp

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The migration that gives the tables their shape, named in the skip message.
STR_CHARACTER_MIGRATION = "doc/sql/migration-079-t2s-character.sql"

# The served tables, by the short name the steps use.
ARR_CHARACTER_TABLES = {
    "character": "T_WC_T2S_CHARACTER",
    "item": "T_WC_T2S_CHARACTER_ITEM",
    "alias": "T_WC_T2S_CHARACTER_ALIAS",
    "movie": "T_WC_T2S_MOVIE_CHARACTER",
    "serie": "T_WC_T2S_SERIE_CHARACTER",
    "person": "T_WC_T2S_PERSON_CHARACTER",
}

# "self": the value of an actor credited as playing himself (440 works on 2026-12-12).
# It names no one.
STR_CHARACTER_SELF = "Q18086706"

# Direct P31 classes that make an item generic, not a character (decision of 2026-10-07).
# Direct classes and not their subclass cones: the list is short, and a cone would have to
# be measured first (a cone in the hundreds of thousands is a top class).
ARR_CHARACTER_EXCLUDED_CLASSES = (
    ("Q202444", "given name"), ("Q12308941", "male given name"), ("Q11879590", "female given name"),
    ("Q3409032", "unisex given name"), ("Q1130279", "hypocorism"), ("Q101352", "family name"),
    ("Q28640", "profession"), ("Q12737077", "occupation"), ("Q4164871", "position"),
    ("Q108300140", "occupation group according to ISCO-08"), ("Q1707847", "role"),
    ("Q109682310", "narrative role"), ("Q636497", "stock character"), ("Q171318", "kinship"),
    ("Q355567", "noble title"), ("Q56019", "military rank"), ("Q11488158", "corporate title"),
    ("Q4167410", "Wikimedia disambiguation page"), ("Q63032896", "Wikimedia list of fictional characters"),
    ("Q13406463", "Wikimedia list article"),
)

# Classes that keep an item even when it also carries an excluded class: human, fictional
# character, fictional human, film character, television character, literary character,
# comics character, legendary figure.
ARR_CHARACTER_REAL_CLASSES = ("Q5", "Q95074", "Q15632617", "Q15773347", "Q15773317", "Q3658341", "Q1114461", "Q13002315")

# Properties that tie two items that can be one character: based on, derivative work, said
# to be the same as, alternate universe counterpart, fictional or mythical analog of.
ARR_CHARACTER_FOLD_PROPERTIES = ("P144", "P4969", "P460", "P11799", "P1074")
STR_CHARACTER_DIFFERENT_FROM = "P1889"
# Of those, the ones that say "a version of": based on, derivative work, alternate universe
# counterpart. Under them two items may differ in label and still be one character when
# the label of one is an alias of the other ("Bruce Wayne" and Batman). "Said to be the
# same as" and "analog of" are also used for a disguise or a double identity (Dick
# Dastardly posing as Fred Jones, Zeus and Jupiter): under them the labels must be equal.
ARR_CHARACTER_VERSION_PROPERTIES = ("P144", "P4969", "P11799")

# Passes of the propagation that gives every item of a tied group the same main item. A
# group is a star around its main item, sometimes with one more hop: six passes reach every
# item, and the last one is expected to change nothing (count printed by the build).
INT_CHARACTER_FOLD_PASSES = 6

# IS_SAFE, the spellings that may link a credit in a work Wikidata does not name. A
# spelling is a TMDb credit string seen on a role where Wikidata gives one character and
# TMDb one string. It is safe when
#   - it belongs to the character: seen for it alone, or at least 80 % of the roles so
#     spelled are its own (one stray role of another item spelled "Sherlock Holmes" must
#     not forbid the name to Sherlock Holmes); and, when the spelling is the name of a
#     character, this character is its best-known bearer (twice the works of the next);
#   - and either at least 80 % of the works that carry it are works Wikidata ties to the
#     character ("Bruce Wayne / Batman"), or it is a name of the character of two words or
#     more (a Wikidata name, or a spelling seen on five roles) and at least 20 % of the
#     works that carry it are tied to it ("Sherlock Holmes": Wikidata names 78 of 217
#     works, the string is always him; "John Smith" is not).
# A one-word name under 80 % is left alone: "Joker" is borne by 42 unrelated credits.
DBL_CHARACTER_SAFE_SHARE = 0.8
DBL_CHARACTER_SAFE_NAME_SHARE = 0.2
DBL_CHARACTER_SAFE_OWN_SHARE = 0.8
# A spelling of two words or more counts as a name of the character, for the 20 % rule,
# when Wikidata lists it as a label or an alias, or when it was seen on this many roles of
# the character: "Napoleon Bonaparte" is no label of the item Napoleon, and 15 roles bear it.
INT_CHARACTER_SAFE_OWN_ROLES = 5

# IS_RESOLVABLE, the names a question may be answered by. A name resolves to a character
# when
#   - the character is its best-known bearer: no other character with the same name has
#     half its works or more ("Philippe" is borne by ten one-film characters: none). A
#     label is judged against the characters that bear the name as a label, an alias
#     against every bearer: Dick Grayson has "Batman" among his aliases and half the
#     works of Batman, which took the name away from Batman in the dry run of 2026-12-12;
#   - it has enough works against the unrelated credits spelled so, and how many depends on
#     the kind of name. A LABEL (of the main item or of a folded version, in English or
#     French) asks for a quarter: "Joker", 47 works against 42 unrelated credits, resolves;
#     "Death", 3 against 74, does not, and the question keeps the credit-string path. An
#     ALIAS of Wikidata or a TMDB SPELLING asks for twice as many works as unrelated
#     credits, because the question would then be answered under another name: "Maigret"
#     (30 works, 9 unrelated credits) resolves to Jules Maigret; "Drake" (an alias of
#     Dracula, 96 unrelated credits), "Mickey", "Donald" and "Hamlet" do not (measured in
#     the dry run of 2026-12-12, where a ratio of a quarter let them all through);
#   - for a TMDb spelling, half the works spelled so must be linked to the character.
DBL_CHARACTER_RESOLVE_RATIO = 0.25
DBL_CHARACTER_RESOLVE_ALIAS_RATIO = 2
DBL_CHARACTER_RESOLVE_TMDB_SHARE = 0.5

# The verdicts of process 83 (tmdb_preprocess_character_judge.py), Claude's answers to what
# these rules cannot settle. A kind is applied only once listed here, after its agreement
# with the Opus sample was measured (doc/sql/check-079-character-verdicts.sql):
#   "fold"    an item Claude Haiku judged a different character is given back its own
#             (Brainiac 5 folded into Brainiac);
#   "spread"  a credit Claude Haiku judged to be the character becomes a link, LINK_SOURCE
#             'model' ("Napoléon Ier" in Kolberg, 1945, which the counts of IS_SAFE leave out).
# Off until the first answers are in and measured.
ARR_CHARACTER_VERDICT_APPLIED = ()
STR_CHARACTER_VERDICT_TABLE = "T_WC_T2S_CHARACTER_VERDICT"
# Movies and series kept for each item of a character, in TOP_MOVIES and TOP_SERIES.
LNG_CHARACTER_TOP_WORKS = 5
STR_CHARACTER_VERDICT_MODEL = "claude-haiku-5-5"

STR_CHR_TMP = ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"

# Every working table, dropped at the start and at the end of a pass.
ARR_CHARACTER_TMP_TABLES = (
    "tmp_chr_work", "tmp_chr_person", "tmp_chr_role", "tmp_chr_tie", "tmp_chr_item", "tmp_chr_cls",
    "tmp_chr_p279", "tmp_chr_item2", "tmp_chr_pair", "tmp_chr_block", "tmp_chr_edge1", "tmp_chr_edge",
    "tmp_chr_best", "tmp_chr_best2", "tmp_chr_groupkey", "tmp_chr_main", "tmp_chr_char", "tmp_chr_worktie",
    "tmp_chr_link", "tmp_chr_credit", "tmp_chr_pairstat", "tmp_chr_spell", "tmp_chr_alias", "tmp_chr_namekey", "tmp_chr_labelkey",
    "tmp_chr_namenorm", "tmp_chr_keylist", "tmp_chr_keystat", "tmp_chr_keychars", "tmp_chr_tiecount", "tmp_chr_namerank", "tmp_chr_nameowner",
    "tmp_chr_tiecredit", "tmp_chr_spelllinked", "tmp_chr_orphan", "tmp_chr_orphan2", "tmp_chr_matchkey", "tmp_chr_workfact",
    "tmp_chr_charwork", "tmp_chr_count", "tmp_chr_personcount", "tmp_chr_aliaslinked", "tmp_chr_aliasrank",
    "tmp_chr_aliastop", "tmp_chr_labelrank", "tmp_chr_labeltop",
    "tmp_chr_actorpair", "tmp_chr_actorname", "tmp_chr_actorcredit",
)


def _f_charnorm(strexpr):
    """SQL of the normalised form of a name: lowercase, anything but letters, digits and
    spaces turned into a space, spaces collapsed. Same rule as the generated *_NORM columns."""
    return f"TRIM(REGEXP_REPLACE(LCASE(REGEXP_REPLACE({strexpr}, '[^[:alnum:] ]', ' ')), ' +', ' '))"


def _f_charkey(strexpr):
    """SQL of the key of a name: the normalised form without spaces. Same rule as
    CAST_CHARACTER_KEY of T_WC_T2S_PERSON_MOVIE, so that the two compare through its index."""
    return f"REPLACE({_f_charnorm(strexpr)}, ' ', '')"


def _f_charbare(strexpr):
    """SQL of the normalised form of a name without its leading article (the, a, an, le, la,
    les, l'): "The Tramp", "A Tramp" and "Tramp" all give "tramp"."""
    return f"REGEXP_REPLACE({_f_charnorm(strexpr)}, '^(the|a|an|le|la|les|l) ', '')"


def _f_charclean(strexpr):
    """SQL of a credit string without its parentheses: "The Joker (voice)" gives "The Joker".
    Written with bracket classes, without a backslash: the dry run goes through a gate
    that refuses some backslash sequences."""
    return f"TRIM(REGEXP_REPLACE({strexpr}, '[[:space:]]*[(][^)]*[)]', ''))"


def _f_charcomponents(strexpr):
    """SQL of the roles of a credit string as normalised names between bars:
    "Bruce Wayne / Batman (voice)" gives "bruce wayne|batman". Compared as
    CONCAT('|', this, '|') LIKE '%|name|%', so a name matches a whole role only."""
    strlower = f"LCASE(REGEXP_REPLACE({strexpr}, '[[:space:]]*[(][^)]*[)]', ''))"
    strbars = f"REGEXP_REPLACE({strlower}, '[[:space:]]*/[[:space:]]*', '|')"
    stralnum = f"REGEXP_REPLACE({strbars}, '[^[:alnum:]| ]', ' ')"
    strspaces = f"TRIM(REGEXP_REPLACE({stralnum}, ' +', ' '))"
    return f"REGEXP_REPLACE({strspaces}, ' ?[|] ?', '|')"


STR_CHR_LIVE = "(st.`RANK` IS NULL OR st.`RANK` <> 'deprecated') AND COALESCE(st.DELETED, 0) = 0"


def f_charactersteps(arrtables=None, strold=None, arrverdicts=(), blntopworks=False):
    """The statements of process 82, in order, as (count key, step name, SQL).

    arrtables gives the six tables under construction by short name ("character", "item",
    "alias", "movie", "serie", "person"); strold is the served T_WC_T2S_CHARACTER, read to
    keep ID_CHARACTER stable. Defaults: the _BUILD copies and the served table. The dry
    run passes temporary tables for all seven.

    arrverdicts lists the kinds of verdict of process 83 to apply ("fold", "spread"); the
    caller passes the ones of ARR_CHARACTER_VERDICT_APPLIED whose table exists.

    blntopworks fills TOP_MOVIES and TOP_SERIES of the item table; the caller passes it once
    the two columns exist, so that code deployed before the migration still rebuilds the rest.

    A step whose SQL is None is a marker for the caller: "@autoincrement" asks it to set
    the AUTO_INCREMENT of the character table under construction above every id ever given,
    which a statement on a temporary copy has no need of.
    """
    if arrtables is None:
        arrtables = {k: v + "_BUILD" for k, v in ARR_CHARACTER_TABLES.items()}
    if strold is None:
        strold = ARR_CHARACTER_TABLES["character"]
    T = arrtables
    arrsteps = []

    def add(strkey, strstep, strsql):
        arrsteps.append((strkey, strstep, strsql))

    strexcluded = ", ".join("'" + q + "'" for q, _ in ARR_CHARACTER_EXCLUDED_CLASSES)
    strreal = ", ".join("'" + q + "'" for q in ARR_CHARACTER_REAL_CLASSES)
    strfoldprops = ", ".join("'" + p + "'" for p in ARR_CHARACTER_FOLD_PROPERTIES + (STR_CHARACTER_DIFFERENT_FROM,))
    strversionprops = ", ".join("'" + p + "'" for p in ARR_CHARACTER_VERSION_PROPERTIES)

    add(None, "0. DROP of the working tables",
        "DROP TEMPORARY TABLE IF EXISTS " + ", ".join(ARR_CHARACTER_TMP_TABLES))

    # --- 1. T2S works and persons by Q-id -------------------------------------
    # MIN() and not INSERT IGNORE: two T2S works sharing a Q-id must give the same one
    # every night.
    add(None, "1a. CREATE tmp_chr_work", (
        "CREATE TEMPORARY TABLE tmp_chr_work (\n"
        "  ID_WIKIDATA VARCHAR(50) NOT NULL, KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL,\n"
        "  PRIMARY KEY (ID_WIKIDATA, KIND), KEY IDX_WORK (KIND, ID_WORK)\n" + STR_CHR_TMP))
    add("works_movie", "1b. INSERT the T2S movies that have a Q-id", (
        "INSERT INTO tmp_chr_work (ID_WIKIDATA, KIND, ID_WORK)\n"
        "SELECT m.ID_WIKIDATA, 'movie', MIN(m.ID_MOVIE) FROM T_WC_T2S_MOVIE m\n"
        "WHERE m.ID_WIKIDATA IS NOT NULL AND m.ID_WIKIDATA <> '' AND COALESCE(m.DELETED, 0) = 0\n"
        "GROUP BY m.ID_WIKIDATA"))
    add("works_serie", "1c. INSERT the T2S series that have a Q-id", (
        "INSERT INTO tmp_chr_work (ID_WIKIDATA, KIND, ID_WORK)\n"
        "SELECT s.ID_WIKIDATA, 'serie', MIN(s.ID_SERIE) FROM T_WC_T2S_SERIE s\n"
        "WHERE s.ID_WIKIDATA IS NOT NULL AND s.ID_WIKIDATA <> '' AND COALESCE(s.DELETED, 0) = 0\n"
        "GROUP BY s.ID_WIKIDATA"))
    add(None, "1d. CREATE tmp_chr_person", (
        "CREATE TEMPORARY TABLE tmp_chr_person (\n"
        "  ID_WIKIDATA VARCHAR(50) NOT NULL PRIMARY KEY, ID_PERSON INT NOT NULL, KEY IDX_PERSON (ID_PERSON)\n" + STR_CHR_TMP))
    add(None, "1e. INSERT the T2S persons that have a Q-id", (
        "INSERT INTO tmp_chr_person (ID_WIKIDATA, ID_PERSON)\n"
        "SELECT p.ID_WIKIDATA, MIN(p.ID_PERSON) FROM T_WC_T2S_PERSON p\n"
        "WHERE p.ID_WIKIDATA IS NOT NULL AND p.ID_WIKIDATA <> '' AND COALESCE(p.DELETED, 0) = 0\n"
        "GROUP BY p.ID_WIKIDATA"))

    # --- 2. What Wikidata says: roles, then every tie -------------------------
    # P453 is read from the qualifier-property index (about 117,000 rows), never from a
    # scan of the statements. IS_VOICE is 1 only when every statement of the pair is a
    # voice statement.
    add(None, "2a. CREATE tmp_chr_role", (
        "CREATE TEMPORARY TABLE tmp_chr_role (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_ACTOR VARCHAR(50) NOT NULL,\n"
        "  ID_ITEM VARCHAR(50) NOT NULL, IS_VOICE TINYINT NOT NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_ACTOR, ID_ITEM), KEY IDX_ITEM (ID_ITEM), KEY IDX_ACTOR (ID_ACTOR)\n" + STR_CHR_TMP))
    add("roles", "2b. INSERT the roles (P453 on a P161 or P725 statement of a T2S work)", (
        "INSERT INTO tmp_chr_role (KIND, ID_WORK, ID_ACTOR, ID_ITEM, IS_VOICE)\n"
        "SELECT w.KIND, w.ID_WORK, iv.ID_ITEM, qiv.ID_ITEM, MIN(st.ID_PROPERTY = 'P725')\n"
        "FROM T_WC_WIKIDATA_STATEMENT_QUALIFIER sq\n"
        "INNER JOIN T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE qiv ON qiv.ID_STATEMENT_QUALIFIER = sq.ID_STATEMENT_QUALIFIER\n"
        "INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_STATEMENT = sq.ID_STATEMENT\n"
        "INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
        "INNER JOIN tmp_chr_work w ON w.ID_WIKIDATA = st.ID_WIKIDATA\n"
        "WHERE sq.ID_QUALIFIER_PROPERTY = 'P453' AND COALESCE(sq.DELETED, 0) = 0\n"
        "  AND st.ID_PROPERTY IN ('P161', 'P725') AND " + STR_CHR_LIVE + "\n"
        "GROUP BY w.KIND, w.ID_WORK, iv.ID_ITEM, qiv.ID_ITEM"))
    add(None, "2c. CREATE tmp_chr_tie", (
        "CREATE TEMPORARY TABLE tmp_chr_tie (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_ITEM VARCHAR(50) NOT NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_ITEM), KEY IDX_ITEM (ID_ITEM)\n" + STR_CHR_TMP))
    add(None, "2d. INSERT the ties of the roles", (
        "INSERT IGNORE INTO tmp_chr_tie (KIND, ID_WORK, ID_ITEM)\n"
        "SELECT r.KIND, r.ID_WORK, r.ID_ITEM FROM tmp_chr_role r"))
    add(None, "2e. INSERT the ties of P674 (characters, on the work)", (
        "INSERT IGNORE INTO tmp_chr_tie (KIND, ID_WORK, ID_ITEM)\n"
        "SELECT w.KIND, w.ID_WORK, iv.ID_ITEM\n"
        "FROM T_WC_WIKIDATA_STATEMENT st\n"
        "INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
        "INNER JOIN tmp_chr_work w ON w.ID_WIKIDATA = st.ID_WIKIDATA\n"
        "WHERE st.ID_PROPERTY = 'P674' AND " + STR_CHR_LIVE))
    # The join order is forced: starting from the works would walk every statement that
    # points at a film. The subject must be a Wikidata character: P1441 is also borne by
    # objects and places.
    add(None, "2f. INSERT the ties of P1441 (present in work, on the character)", (
        "INSERT IGNORE INTO tmp_chr_tie (KIND, ID_WORK, ID_ITEM)\n"
        "SELECT STRAIGHT_JOIN w.KIND, w.ID_WORK, st.ID_WIKIDATA\n"
        "FROM T_WC_WIKIDATA_STATEMENT st\n"
        "INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
        "INNER JOIN tmp_chr_work w ON w.ID_WIKIDATA = iv.ID_ITEM\n"
        "INNER JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = st.ID_WIKIDATA\n"
        "WHERE st.ID_PROPERTY = 'P1441' AND " + STR_CHR_LIVE))

    # --- 3. The items: home, names, classes, exclusions -----------------------
    add(None, "3a. CREATE tmp_chr_item", (
        "CREATE TEMPORARY TABLE tmp_chr_item (\n"
        "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY,\n"
        "  HOME TINYINT NOT NULL DEFAULT 0, WORKS INT NOT NULL DEFAULT 0,\n"
        "  LABEL_EN VARCHAR(250) NULL, LABEL_FR VARCHAR(250) NULL,\n"
        "  DESC_EN MEDIUMTEXT NULL, DESC_FR MEDIUMTEXT NULL, ALIASES LONGTEXT NULL,\n"
        "  LABEL_NORM VARCHAR(255) NULL, LABEL_KEY VARCHAR(255) NULL, LABEL_BASE_KEY VARCHAR(255) NULL,\n"
        "  IS_HUMAN TINYINT NOT NULL DEFAULT 0, HAS_P31 TINYINT NOT NULL DEFAULT 0, HAS_P279 TINYINT NOT NULL DEFAULT 0,\n"
        "  CLASS_OUT TINYINT NOT NULL DEFAULT 0, CLASS_REAL TINYINT NOT NULL DEFAULT 0, EXCLUDED TINYINT NOT NULL DEFAULT 0,\n"
        "  WAS_MAIN TINYINT NOT NULL DEFAULT 0, RANK_KEY VARCHAR(40) NULL,\n"
        "  KEY IDX_RANK (RANK_KEY), KEY IDX_KEY (LABEL_KEY(100))\n" + STR_CHR_TMP))
    add("items", "3b. INSERT the items tied to a T2S work, with their number of works", (
        "INSERT INTO tmp_chr_item (ID_ITEM, WORKS)\n"
        "SELECT t.ID_ITEM, COUNT(*) FROM tmp_chr_tie t GROUP BY t.ID_ITEM"))
    # HOME: 1 a Wikidata character, 2 a cache-only item, 3 a Wikidata person, 0 unknown.
    # Names: English label, else the multilingual label, else the French one.
    add(None, "3c. UPDATE home, labels, descriptions and aliases", (
        "UPDATE tmp_chr_item i\n"
        "LEFT JOIN T_WC_WIKIDATA_CHARACTER wc ON wc.ID_WIKIDATA = i.ID_ITEM\n"
        "LEFT JOIN T_WC_WIKIDATA_ITEM wi ON wi.ID_WIKIDATA = i.ID_ITEM\n"
        "LEFT JOIN T_WC_WIKIDATA_PERSON wp ON wp.ID_WIKIDATA = i.ID_ITEM\n"
        "SET i.HOME = CASE WHEN wc.ID_WIKIDATA IS NOT NULL THEN 1 WHEN wi.ID_WIKIDATA IS NOT NULL THEN 2\n"
        "                  WHEN wp.ID_WIKIDATA IS NOT NULL THEN 3 ELSE 0 END,\n"
        "    i.LABEL_EN = LEFT(COALESCE(\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.en')), ''), NULLIF(wc.LABEL_EN, ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.en')), ''), NULLIF(wi.LABEL_EN, ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.en')), ''), NULLIF(wp.LABEL_EN, ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.mul')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.mul')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.mul')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.fr')), '')), 250),\n"
        "    i.LABEL_FR = LEFT(COALESCE(\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.LABELS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.LABELS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.LABELS_JSON, '$.fr')), '')), 250),\n"
        "    i.DESC_EN = COALESCE(\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.DESCRIPTIONS_JSON, '$.en')), ''), NULLIF(wc.DESCRIPTION_EN, ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.DESCRIPTIONS_JSON, '$.en')), ''), NULLIF(wi.DESCRIPTION_EN, ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.DESCRIPTIONS_JSON, '$.en')), ''), NULLIF(wp.DESCRIPTION_EN, '')),\n"
        "    i.DESC_FR = COALESCE(\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wc.DESCRIPTIONS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wi.DESCRIPTIONS_JSON, '$.fr')), ''),\n"
        "      NULLIF(JSON_UNQUOTE(JSON_EXTRACT(wp.DESCRIPTIONS_JSON, '$.fr')), '')),\n"
        "    i.ALIASES = COALESCE(wc.ALIASES_JSON, wi.ALIASES_JSON, wp.ALIASES_JSON)"))
    # JSON_UNQUOTE turns a JSON null into the four letters "null": never a name.
    add(None, "3d. UPDATE a label read as the JSON null is no label", (
        "UPDATE tmp_chr_item SET\n"
        "  LABEL_EN = NULLIF(LABEL_EN, 'null'), LABEL_FR = NULLIF(LABEL_FR, 'null'),\n"
        "  DESC_EN = NULLIF(DESC_EN, 'null'), DESC_FR = NULLIF(DESC_FR, 'null')\n"
        "WHERE LABEL_EN = 'null' OR LABEL_FR = 'null' OR DESC_EN = 'null' OR DESC_FR = 'null'"))
    add(None, "3e. UPDATE the normalised label and its key", (
        "UPDATE tmp_chr_item SET\n"
        "  LABEL_NORM = LEFT(" + _f_charnorm("LABEL_EN") + ", 255),\n"
        "  LABEL_KEY = LEFT(" + _f_charkey("LABEL_EN") + ", 255),\n"
        "  LABEL_BASE_KEY = LEFT(" + _f_charkey(_f_charclean("LABEL_EN")) + ", 255)\n"
        "WHERE LABEL_EN IS NOT NULL"))
    add(None, "3f. CREATE tmp_chr_cls", (
        "CREATE TEMPORARY TABLE tmp_chr_cls (\n"
        "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY, N_OUT INT NOT NULL, N_REAL INT NOT NULL, N_HUMAN INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "3g. INSERT the P31 classes of each item, counted by kind", (
        "INSERT INTO tmp_chr_cls (ID_ITEM, N_OUT, N_REAL, N_HUMAN)\n"
        "SELECT st.ID_WIKIDATA, SUM(iv.ID_ITEM IN (" + strexcluded + ")),\n"
        "       SUM(iv.ID_ITEM IN (" + strreal + ")), SUM(iv.ID_ITEM = 'Q5')\n"
        "FROM tmp_chr_item i\n"
        "INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = i.ID_ITEM AND st.ID_PROPERTY = 'P31'\n"
        "INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
        "WHERE " + STR_CHR_LIVE + "\n"
        "GROUP BY st.ID_WIKIDATA"))
    add(None, "3h. UPDATE the class flags", (
        "UPDATE tmp_chr_item i INNER JOIN tmp_chr_cls c ON c.ID_ITEM = i.ID_ITEM\n"
        "SET i.HAS_P31 = 1, i.CLASS_OUT = (c.N_OUT > 0), i.CLASS_REAL = (c.N_REAL > 0), i.IS_HUMAN = (c.N_HUMAN > 0)"))
    add(None, "3i. UPDATE a Wikidata person is a human", (
        "UPDATE tmp_chr_item SET IS_HUMAN = 1 WHERE HOME = 3"))
    add(None, "3j. CREATE tmp_chr_p279", (
        "CREATE TEMPORARY TABLE tmp_chr_p279 (ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY\n" + STR_CHR_TMP))
    add(None, "3k. INSERT the items that are classes (a P279 statement)", (
        "INSERT IGNORE INTO tmp_chr_p279 (ID_ITEM)\n"
        "SELECT st.ID_WIKIDATA FROM tmp_chr_item i\n"
        "INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = i.ID_ITEM AND st.ID_PROPERTY = 'P279'\n"
        "WHERE " + STR_CHR_LIVE))
    add(None, "3l. UPDATE the class-item flag", (
        "UPDATE tmp_chr_item i INNER JOIN tmp_chr_p279 k ON k.ID_ITEM = i.ID_ITEM SET i.HAS_P279 = 1"))
    add("excluded", "3m. UPDATE the items that stay out", (
        "UPDATE tmp_chr_item SET EXCLUDED = 1\n"
        f"WHERE ID_ITEM = '{STR_CHARACTER_SELF}' OR HOME = 0\n"
        "   OR LABEL_EN IS NULL OR LABEL_KEY IS NULL OR LABEL_KEY = ''\n"
        "   OR (CLASS_OUT = 1 AND CLASS_REAL = 0)\n"
        "   OR (HOME = 2 AND HAS_P279 = 1 AND HAS_P31 = 0)"))
    # An item that is already the main item of a served character stays one: the identity
    # of a character must not move because a version gained a work.
    add(None, "3n. UPDATE the items that are the main item of a served character", (
        f"UPDATE tmp_chr_item i INNER JOIN {strold} o ON o.ID_WIKIDATA = i.ID_ITEM\n"
        "SET i.WAS_MAIN = 1 WHERE COALESCE(o.DELETED, 0) = 0"))
    # The rank of an item inside its group, as a string that sorts: main item of a served
    # character first, then the most works, then the smallest Q number.
    add(None, "3o. UPDATE the rank key", (
        "UPDATE tmp_chr_item SET RANK_KEY = CONCAT(WAS_MAIN, LPAD(LEAST(WORKS, 999999), 6, '0'),\n"
        "    LPAD(999999999999 - CAST(SUBSTRING(ID_ITEM, 2) AS UNSIGNED), 12, '0'))\n"
        "WHERE EXCLUDED = 0"))

    # --- 4. Folding: the items that are one character -------------------------
    add(None, "4a. CREATE tmp_chr_item2 (copy of the kept items, for the pairs)", (
        "CREATE TEMPORARY TABLE tmp_chr_item2 (\n"
        "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY, LABEL_EN VARCHAR(250) NULL,\n"
        "  LABEL_BASE_KEY VARCHAR(255) NULL, ALIASES LONGTEXT NULL\n" + STR_CHR_TMP))
    add(None, "4b. INSERT tmp_chr_item2", (
        "INSERT INTO tmp_chr_item2 (ID_ITEM, LABEL_EN, LABEL_BASE_KEY, ALIASES)\n"
        "SELECT ID_ITEM, LABEL_EN, LABEL_BASE_KEY, ALIASES FROM tmp_chr_item WHERE EXCLUDED = 0"))
    add(None, "4c. CREATE tmp_chr_pair", (
        "CREATE TEMPORARY TABLE tmp_chr_pair (\n"
        "  ID_A VARCHAR(50) NOT NULL, ID_B VARCHAR(50) NOT NULL, PROP VARCHAR(20) NOT NULL,\n"
        "  PRIMARY KEY (ID_A, ID_B, PROP), KEY IDX_B (ID_B)\n" + STR_CHR_TMP))
    add("pairs", "4d. INSERT the statements that tie two kept items", (
        "INSERT IGNORE INTO tmp_chr_pair (ID_A, ID_B, PROP)\n"
        "SELECT st.ID_WIKIDATA, iv.ID_ITEM, st.ID_PROPERTY\n"
        "FROM tmp_chr_item a\n"
        "INNER JOIN T_WC_WIKIDATA_STATEMENT st ON st.ID_WIKIDATA = a.ID_ITEM AND st.ID_PROPERTY IN (" + strfoldprops + ")\n"
        "INNER JOIN T_WC_WIKIDATA_ITEM_VALUE iv ON iv.ID_STATEMENT = st.ID_STATEMENT\n"
        "INNER JOIN tmp_chr_item2 b ON b.ID_ITEM = iv.ID_ITEM\n"
        "WHERE a.EXCLUDED = 0 AND st.ID_WIKIDATA <> iv.ID_ITEM AND " + STR_CHR_LIVE))
    add(None, "4e. CREATE tmp_chr_block", (
        "CREATE TEMPORARY TABLE tmp_chr_block (\n"
        "  ID_A VARCHAR(50) NOT NULL, ID_B VARCHAR(50) NOT NULL, PRIMARY KEY (ID_A, ID_B)\n" + STR_CHR_TMP))
    add(None, "4f. INSERT the pairs Wikidata says different (P1889)", (
        "INSERT IGNORE INTO tmp_chr_block (ID_A, ID_B)\n"
        f"SELECT ID_A, ID_B FROM tmp_chr_pair WHERE PROP = '{STR_CHARACTER_DIFFERENT_FROM}'"))
    add(None, "4g. INSERT the same pairs the other way round", (
        "INSERT IGNORE INTO tmp_chr_block (ID_A, ID_B)\n"
        f"SELECT ID_B, ID_A FROM tmp_chr_pair WHERE PROP = '{STR_CHARACTER_DIFFERENT_FROM}'"))
    add(None, "4h. CREATE tmp_chr_edge1", (
        "CREATE TEMPORARY TABLE tmp_chr_edge1 (\n"
        "  ID_A VARCHAR(50) NOT NULL, ID_B VARCHAR(50) NOT NULL, PRIMARY KEY (ID_A, ID_B)\n" + STR_CHR_TMP))
    add("fold_round1", "4i. INSERT the tied pairs that share a name", (
        "INSERT IGNORE INTO tmp_chr_edge1 (ID_A, ID_B)\n"
        "SELECT p.ID_A, p.ID_B\n"
        "FROM tmp_chr_pair p\n"
        "INNER JOIN tmp_chr_item a ON a.ID_ITEM = p.ID_A\n"
        "INNER JOIN tmp_chr_item2 b ON b.ID_ITEM = p.ID_B\n"
        "LEFT JOIN tmp_chr_block k ON k.ID_A = p.ID_A AND k.ID_B = p.ID_B\n"
        f"WHERE p.PROP <> '{STR_CHARACTER_DIFFERENT_FROM}' AND k.ID_A IS NULL\n"
        "  AND ( a.LABEL_BASE_KEY = b.LABEL_BASE_KEY\n"
        "     OR (p.PROP IN (" + strversionprops + ")\n"
        "         AND ( JSON_SEARCH(CASE WHEN JSON_VALID(b.ALIASES) THEN b.ALIASES ELSE '{}' END, 'one', a.LABEL_EN) IS NOT NULL\n"
        "            OR JSON_SEARCH(CASE WHEN JSON_VALID(a.ALIASES) THEN a.ALIASES ELSE '{}' END, 'one', b.LABEL_EN) IS NOT NULL )) )"))
    add(None, "4j. CREATE tmp_chr_edge (both directions)", (
        "CREATE TEMPORARY TABLE tmp_chr_edge (\n"
        "  ID_A VARCHAR(50) NOT NULL, ID_B VARCHAR(50) NOT NULL, PRIMARY KEY (ID_A, ID_B)\n" + STR_CHR_TMP))
    add(None, "4k. CREATE tmp_chr_best", (
        "CREATE TEMPORARY TABLE tmp_chr_best (\n"
        "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY, BEST VARCHAR(40) NOT NULL, KEY IDX_BEST (BEST)\n" + STR_CHR_TMP))
    add(None, "4l. INSERT every kept item as its own group", (
        "INSERT INTO tmp_chr_best (ID_ITEM, BEST) SELECT ID_ITEM, RANK_KEY FROM tmp_chr_item WHERE EXCLUDED = 0"))

    def propagate(strround):
        """Give every item the best rank key found among its neighbours, several times:
        after the passes, the items of one group all hold the rank key of its main item."""
        add(None, f"4{strround}-a. INSERT the edges one way", (
            "INSERT IGNORE INTO tmp_chr_edge (ID_A, ID_B) SELECT ID_A, ID_B FROM tmp_chr_edge1"))
        add(None, f"4{strround}-b. INSERT the edges the other way", (
            "INSERT IGNORE INTO tmp_chr_edge (ID_A, ID_B) SELECT ID_B, ID_A FROM tmp_chr_edge1"))
        for intpass in range(1, INT_CHARACTER_FOLD_PASSES + 1):
            add(None, f"4{strround}-c{intpass}. DROP tmp_chr_best2", "DROP TEMPORARY TABLE IF EXISTS tmp_chr_best2")
            add(None, f"4{strround}-d{intpass}. CREATE tmp_chr_best2", (
                "CREATE TEMPORARY TABLE tmp_chr_best2 (\n"
                "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY, BEST VARCHAR(40) NOT NULL\n" + STR_CHR_TMP))
            add(None, f"4{strround}-e{intpass}. INSERT tmp_chr_best2", (
                "INSERT INTO tmp_chr_best2 (ID_ITEM, BEST) SELECT ID_ITEM, BEST FROM tmp_chr_best"))
            add(f"fold_{strround}_pass{intpass}", f"4{strround}-f{intpass}. UPDATE pass {intpass} of the propagation", (
                "UPDATE tmp_chr_best b INNER JOIN (\n"
                "    SELECT e.ID_A, MAX(b2.BEST) AS M FROM tmp_chr_edge e\n"
                "    INNER JOIN tmp_chr_best2 b2 ON b2.ID_ITEM = e.ID_B GROUP BY e.ID_A) x ON x.ID_A = b.ID_ITEM\n"
                "SET b.BEST = x.M WHERE x.M > b.BEST"))

    propagate("m")
    # Second round. One "Bruce Wayne" (Q39075549) is a derivative of Batman, but neither
    # label is an alias of the other; another item labelled "Bruce Wayne" is already in
    # Batman's group. A pair tied by a version property is accepted when the label of one
    # is the label of a member of the other's group.
    add(None, "4n. CREATE tmp_chr_groupkey", (
        "CREATE TEMPORARY TABLE tmp_chr_groupkey (\n"
        "  BEST VARCHAR(40) NOT NULL, LABEL_KEY VARCHAR(255) NOT NULL, PRIMARY KEY (BEST, LABEL_KEY)\n" + STR_CHR_TMP))
    add(None, "4o. INSERT the label keys of each group", (
        "INSERT IGNORE INTO tmp_chr_groupkey (BEST, LABEL_KEY)\n"
        "SELECT b.BEST, i.LABEL_BASE_KEY FROM tmp_chr_best b INNER JOIN tmp_chr_item i ON i.ID_ITEM = b.ID_ITEM\n"
        "WHERE i.LABEL_BASE_KEY IS NOT NULL AND i.LABEL_BASE_KEY <> ''"))
    for strside, strown, strother in (("p", "ID_A", "ID_B"), ("q", "ID_B", "ID_A")):
        add(f"fold_round2_{strside}", f"4{strside}. INSERT the tied pairs where {strown} bears a label of the other group", (
            "INSERT IGNORE INTO tmp_chr_edge1 (ID_A, ID_B)\n"
            "SELECT p.ID_A, p.ID_B\n"
            "FROM tmp_chr_pair p\n"
            f"INNER JOIN tmp_chr_item a ON a.ID_ITEM = p.{strown}\n"
            f"INNER JOIN tmp_chr_best bb ON bb.ID_ITEM = p.{strother}\n"
            "INNER JOIN tmp_chr_groupkey g ON g.BEST = bb.BEST AND g.LABEL_KEY = a.LABEL_BASE_KEY\n"
            "LEFT JOIN tmp_chr_block k ON k.ID_A = p.ID_A AND k.ID_B = p.ID_B\n"
            "WHERE p.PROP IN (" + strversionprops + ") AND k.ID_A IS NULL"))
    propagate("r")
    add(None, "4s. CREATE tmp_chr_main", (
        "CREATE TEMPORARY TABLE tmp_chr_main (\n"
        "  ID_ITEM VARCHAR(50) NOT NULL PRIMARY KEY, ID_MAIN VARCHAR(50) NOT NULL, ID_CHARACTER INT NULL,\n"
        "  KEY IDX_MAIN (ID_MAIN), KEY IDX_CHARACTER (ID_CHARACTER)\n" + STR_CHR_TMP))
    add("members", "4t. INSERT each kept item with the main item of its group", (
        "INSERT INTO tmp_chr_main (ID_ITEM, ID_MAIN)\n"
        "SELECT b.ID_ITEM, m.ID_ITEM FROM tmp_chr_best b INNER JOIN tmp_chr_item m ON m.RANK_KEY = b.BEST"))

    # An item that reached the group through another item, without a tie of its own to the
    # main item and without its name, is given back its own character. Measured in the dry
    # run of 2026-12-12: Irene Adler (alias of the Moriarty of one series) was in Professor
    # Moriarty, Courtney Whitmore in Merlin through one Stargirl item, Brainiac 5 in Brainiac.
    add("detached", "4u. UPDATE the items folded through another item only", (
        "UPDATE tmp_chr_main m\n"
        "INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM\n"
        "INNER JOIN tmp_chr_item2 mi ON mi.ID_ITEM = m.ID_MAIN\n"
        "LEFT JOIN tmp_chr_edge e ON e.ID_A = m.ID_ITEM AND e.ID_B = m.ID_MAIN\n"
        "SET m.ID_MAIN = m.ID_ITEM\n"
        "WHERE m.ID_ITEM <> m.ID_MAIN AND e.ID_A IS NULL AND i.LABEL_BASE_KEY <> mi.LABEL_BASE_KEY"))
    if "fold" in arrverdicts:
        add("fold_model_detached", "4v. UPDATE the items Claude judged a different character (process 83)", (
            f"UPDATE tmp_chr_main m INNER JOIN {STR_CHARACTER_VERDICT_TABLE} v\n"
            "  ON v.VERDICT_KIND = 'fold' AND v.ID_WIKIDATA = m.ID_ITEM AND v.ID_WIKIDATA_MAIN = m.ID_MAIN\n"
            f" AND v.MODEL = '{STR_CHARACTER_VERDICT_MODEL}' AND v.STATUS = 'done' AND v.VERDICT = 'different'\n"
            "SET m.ID_MAIN = m.ID_ITEM\n"
            "WHERE m.ID_ITEM <> m.ID_MAIN AND COALESCE(v.DELETED, 0) = 0"))

    # --- 5. The characters ------------------------------------------------------
    add(None, "5a. CREATE tmp_chr_char", (
        "CREATE TEMPORARY TABLE tmp_chr_char (\n"
        "  ID_MAIN VARCHAR(50) NOT NULL PRIMARY KEY, CHARACTER_UID VARCHAR(120) NOT NULL, ID_CHARACTER INT NULL,\n"
        "  CHARACTER_NAME VARCHAR(250) NULL, CHARACTER_NAME_FR VARCHAR(250) NULL,\n"
        "  OVERVIEW MEDIUMTEXT NULL, OVERVIEW_FR MEDIUMTEXT NULL,\n"
        "  IS_REAL_PERSON TINYINT NOT NULL DEFAULT 0, ID_PERSON INT NULL, ITEMS INT NOT NULL DEFAULT 1,\n"
        "  UNIQUE KEY UK_UID (CHARACTER_UID), KEY IDX_CHARACTER (ID_CHARACTER)\n" + STR_CHR_TMP))
    add("characters", "5b. INSERT one character per main item", (
        "INSERT INTO tmp_chr_char (ID_MAIN, CHARACTER_UID, CHARACTER_NAME, CHARACTER_NAME_FR, OVERVIEW, OVERVIEW_FR)\n"
        "SELECT i.ID_ITEM, CONCAT('wd:', i.ID_ITEM), i.LABEL_EN, COALESCE(i.LABEL_FR, i.LABEL_EN), i.DESC_EN, i.DESC_FR\n"
        "FROM tmp_chr_item i INNER JOIN (SELECT DISTINCT ID_MAIN FROM tmp_chr_main) m ON m.ID_MAIN = i.ID_ITEM"))
    # A character is a real person when one of its items is a human: the fictional
    # "Adolf Hitler" of a film folds into the person.
    add(None, "5c. UPDATE real person flag and number of items", (
        "UPDATE tmp_chr_char c INNER JOIN (\n"
        "    SELECT m.ID_MAIN, MAX(i.IS_HUMAN) AS H, COUNT(*) AS N FROM tmp_chr_main m\n"
        "    INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM GROUP BY m.ID_MAIN) x ON x.ID_MAIN = c.ID_MAIN\n"
        "SET c.IS_REAL_PERSON = x.H, c.ITEMS = x.N"))
    add(None, "5d. UPDATE the T2S person portrayed", (
        "UPDATE tmp_chr_char c INNER JOIN (\n"
        "    SELECT m.ID_MAIN, MIN(p.ID_PERSON) AS P FROM tmp_chr_main m\n"
        "    INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM AND i.IS_HUMAN = 1\n"
        "    INNER JOIN tmp_chr_person p ON p.ID_WIKIDATA = m.ID_ITEM GROUP BY m.ID_MAIN) x ON x.ID_MAIN = c.ID_MAIN\n"
        "SET c.ID_PERSON = x.P"))

    # --- 6. The entity, in three inserts so that ID_CHARACTER never moves ----------
    strcolumns = ("CHARACTER_UID, ID_WIKIDATA, CHARACTER_NAME, CHARACTER_NAME_FR, WIKIDATA_NAME, OVERVIEW, OVERVIEW_FR,\n"
                  "     CHARACTER_SOURCE, IS_REAL_PERSON, ID_PERSON, ITEM_COUNT, DELETED, TIM_UPDATED")
    strvalues = ("c.CHARACTER_UID, c.ID_MAIN, c.CHARACTER_NAME, c.CHARACTER_NAME_FR, c.CHARACTER_NAME, c.OVERVIEW, c.OVERVIEW_FR,\n"
                 "       'wikidata', c.IS_REAL_PERSON, c.ID_PERSON, c.ITEMS, 0, NOW()")
    # (i) a known character keeps its id, its creation date and its images (written by
    # process 71 and by tmdb-crawler: carried so that a pass alone leaves no night without).
    add("kept", "6a. INSERT the known characters (ID_CHARACTER kept)", (
        f"INSERT INTO {T['character']}\n"
        "    (ID_CHARACTER, " + strcolumns + ", DAT_CREAT,\n"
        "     PROFILE_PATH, WIKIPEDIA_IMAGE_PATH, WIKIPEDIA_MAIN_IMAGE_URL, WIKIPEDIA_MAIN_IMAGE_URL_FR, TIM_WIKIDATA_COMPLETED)\n"
        "SELECT o.ID_CHARACTER, " + strvalues + ", COALESCE(o.DAT_CREAT, CURDATE()),\n"
        "       o.PROFILE_PATH, o.WIKIPEDIA_IMAGE_PATH, o.WIKIPEDIA_MAIN_IMAGE_URL, o.WIKIPEDIA_MAIN_IMAGE_URL_FR, o.TIM_WIKIDATA_COMPLETED\n"
        f"FROM tmp_chr_char c INNER JOIN {strold} o ON o.CHARACTER_UID = c.CHARACTER_UID"))
    # (ii) a character that left the perimeter stays, DELETED = 1: its number is never
    # given again. Columns are named, never positional.
    arrallcolumns = ("ID_CHARACTER", "CHARACTER_UID", "ID_WIKIDATA", "CHARACTER_NAME", "CHARACTER_NAME_FR", "WIKIDATA_NAME",
                     "OVERVIEW", "OVERVIEW_FR", "CHARACTER_SOURCE", "IS_REAL_PERSON", "ID_PERSON", "ID_T2S_COLLECTION",
                     "ITEM_COUNT", "DAT_CREAT", "PROFILE_PATH", "WIKIPEDIA_IMAGE_PATH", "WIKIPEDIA_MAIN_IMAGE_URL",
                     "WIKIPEDIA_MAIN_IMAGE_URL_FR", "TIM_WIKIDATA_COMPLETED")
    add("deleted", "6b. INSERT the characters that left the perimeter (DELETED = 1)", (
        f"INSERT INTO {T['character']}\n"
        "    (" + ", ".join(arrallcolumns) + ", DELETED, TIM_UPDATED, MOVIE_COUNT, SERIE_COUNT, PERSON_COUNT)\n"
        "SELECT " + ", ".join("o." + c for c in arrallcolumns) + ",\n"
        "       1, CASE WHEN o.DELETED = 1 THEN o.TIM_UPDATED ELSE NOW() END, 0, 0, 0\n"
        f"FROM {strold} o LEFT JOIN tmp_chr_char c ON c.CHARACTER_UID = o.CHARACTER_UID\n"
        "WHERE c.ID_MAIN IS NULL"))
    add("@autoincrement", "6c. AUTO_INCREMENT above every id ever given", None)
    add("new", "6d. INSERT the new characters (ID_CHARACTER assigned)", (
        f"INSERT INTO {T['character']}\n"
        "    (" + strcolumns + ", DAT_CREAT)\n"
        "SELECT " + strvalues + ", CURDATE()\n"
        f"FROM tmp_chr_char c LEFT JOIN {strold} o ON o.CHARACTER_UID = c.CHARACTER_UID\n"
        "WHERE o.ID_CHARACTER IS NULL"))
    add(None, "6e. UPDATE the id of each character", (
        f"UPDATE tmp_chr_char c INNER JOIN {T['character']} b ON b.CHARACTER_UID = c.CHARACTER_UID\n"
        "SET c.ID_CHARACTER = b.ID_CHARACTER"))
    add(None, "6f. UPDATE the id of each item", (
        "UPDATE tmp_chr_main m INNER JOIN tmp_chr_char c ON c.ID_MAIN = m.ID_MAIN SET m.ID_CHARACTER = c.ID_CHARACTER"))
    add("items_written", "6g. INSERT the items of each character", (
        f"INSERT INTO {T['item']} (ID_CHARACTER, ID_WIKIDATA, IS_MAIN, ITEM_NAME, WORK_COUNT, DELETED, DAT_CREAT, TIM_UPDATED)\n"
        "SELECT m.ID_CHARACTER, m.ID_ITEM, (m.ID_ITEM = m.ID_MAIN), i.LABEL_EN, i.WORKS, 0, CURDATE(), NOW()\n"
        "FROM tmp_chr_main m INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM"))
    # The best-known works of each item, as a list of ids. The API shows them to tell apart the
    # versions of one character, which often share a name ("Batman" ten times). Stored here
    # because the ties come from the Wikidata statements, which the public demo does not hold.
    if blntopworks:
        for strkind, strcolumn, strwork, stridcol in (
                ("movie", "TOP_MOVIES", "T_WC_T2S_MOVIE", "ID_MOVIE"), ("serie", "TOP_SERIES", "T_WC_T2S_SERIE", "ID_SERIE")):
            add(f"items_top_{strkind}", f"6h. UPDATE {strcolumn} of each item", (
                f"UPDATE {T['item']} b INNER JOIN (\n"
                "    SELECT r.ID_ITEM, GROUP_CONCAT(r.ID_WORK ORDER BY r.NUM SEPARATOR ',') AS IDS FROM (\n"
                f"        SELECT t.ID_ITEM, t.ID_WORK, ROW_NUMBER() OVER (PARTITION BY t.ID_ITEM ORDER BY w.POPULARITY DESC, w.{stridcol}) AS NUM\n"
                f"        FROM tmp_chr_tie t INNER JOIN {strwork} w ON w.{stridcol} = t.ID_WORK AND COALESCE(w.DELETED, 0) = 0\n"
                f"        WHERE t.KIND = '{strkind}') r\n"
                f"    WHERE r.NUM <= {LNG_CHARACTER_TOP_WORKS} GROUP BY r.ID_ITEM) x ON x.ID_ITEM = b.ID_WIKIDATA\n"
                f"SET b.{strcolumn} = x.IDS"))

    # --- 7. The works Wikidata ties to each character, then the role links ------------
    add(None, "7a. CREATE tmp_chr_worktie", (
        "CREATE TEMPORARY TABLE tmp_chr_worktie (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_CHARACTER INT NOT NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_CHARACTER), KEY IDX_CHARACTER (ID_CHARACTER, KIND)\n" + STR_CHR_TMP))
    add("work_ties", "7b. INSERT the works Wikidata ties to each character", (
        "INSERT IGNORE INTO tmp_chr_worktie (KIND, ID_WORK, ID_CHARACTER)\n"
        "SELECT t.KIND, t.ID_WORK, m.ID_CHARACTER FROM tmp_chr_tie t INNER JOIN tmp_chr_main m ON m.ID_ITEM = t.ID_ITEM"))
    add(None, "7c. CREATE tmp_chr_link", (
        "CREATE TEMPORARY TABLE tmp_chr_link (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_CHARACTER INT NOT NULL, ID_PERSON INT NOT NULL,\n"
        "  LINK_SOURCE VARCHAR(20) NOT NULL, IS_VOICE TINYINT NOT NULL DEFAULT 0, CAST_CHARACTER VARCHAR(600) NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_CHARACTER, ID_PERSON), KEY IDX_CHARACTER (ID_CHARACTER),\n"
        "  KEY IDX_PAIR (KIND, ID_WORK, ID_PERSON)\n" + STR_CHR_TMP))
    add("links_role", "7d. INSERT the role links (Wikidata names work, actor and character)", (
        "INSERT INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE)\n"
        "SELECT r.KIND, r.ID_WORK, m.ID_CHARACTER, p.ID_PERSON, 'role', MIN(r.IS_VOICE)\n"
        "FROM tmp_chr_role r\n"
        "INNER JOIN tmp_chr_main m ON m.ID_ITEM = r.ID_ITEM\n"
        "INNER JOIN tmp_chr_person p ON p.ID_WIKIDATA = r.ID_ACTOR\n"
        "GROUP BY r.KIND, r.ID_WORK, m.ID_CHARACTER, p.ID_PERSON"))

    # --- 8. The TMDb credit of each role: the spellings of a character ----------------
    # T_WC_T2S_PERSON_MOVIE and _SERIE are read with DELETED = 0, as the API reads them:
    # the condition is the second column of their (CREDIT_TYPE, DELETED, CAST_CHARACTER_KEY)
    # indexes.
    add(None, "8a. CREATE tmp_chr_credit", (
        "CREATE TEMPORARY TABLE tmp_chr_credit (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_PERSON INT NOT NULL,\n"
        "  CAST_CHARACTER VARCHAR(600) NULL, CAST_KEY VARCHAR(255) NULL,\n"
        "  KEY IDX_PAIR (KIND, ID_WORK, ID_PERSON)\n" + STR_CHR_TMP))
    for strkind, strtable, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
        add(None, f"8b. INSERT the TMDb cast credits of the role pairs ({strkind})", (
            "INSERT INTO tmp_chr_credit (KIND, ID_WORK, ID_PERSON, CAST_CHARACTER, CAST_KEY)\n"
            f"SELECT DISTINCT '{strkind}', pc.{strid}, pc.ID_PERSON, pc.CAST_CHARACTER, LEFT(pc.CAST_CHARACTER_KEY, 255)\n"
            f"FROM (SELECT DISTINCT ID_WORK, ID_PERSON FROM tmp_chr_link WHERE KIND = '{strkind}') l\n"
            f"INNER JOIN {strtable} pc ON pc.{strid} = l.ID_WORK AND pc.ID_PERSON = l.ID_PERSON\n"
            "WHERE pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER IS NOT NULL AND pc.CAST_CHARACTER <> ''"))
    add(None, "8c. CREATE tmp_chr_pairstat", (
        "CREATE TEMPORARY TABLE tmp_chr_pairstat (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_PERSON INT NOT NULL,\n"
        "  N_CHAR INT NOT NULL DEFAULT 0, N_STR INT NOT NULL DEFAULT 0,\n"
        "  CAST_CHARACTER VARCHAR(600) NULL, CAST_KEY VARCHAR(255) NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_PERSON)\n" + STR_CHR_TMP))
    add(None, "8d. INSERT how many characters Wikidata gives each (work, actor) pair", (
        "INSERT INTO tmp_chr_pairstat (KIND, ID_WORK, ID_PERSON, N_CHAR)\n"
        "SELECT KIND, ID_WORK, ID_PERSON, COUNT(*) FROM tmp_chr_link GROUP BY KIND, ID_WORK, ID_PERSON"))
    add(None, "8e. UPDATE how many strings TMDb gives the pair", (
        "UPDATE tmp_chr_pairstat s INNER JOIN (\n"
        "    SELECT KIND, ID_WORK, ID_PERSON, COUNT(DISTINCT CAST_KEY) AS N, MIN(CAST_CHARACTER) AS C, MIN(CAST_KEY) AS K\n"
        "    FROM tmp_chr_credit GROUP BY KIND, ID_WORK, ID_PERSON) x\n"
        "  ON x.KIND = s.KIND AND x.ID_WORK = s.ID_WORK AND x.ID_PERSON = s.ID_PERSON\n"
        "SET s.N_STR = x.N, s.CAST_CHARACTER = x.C, s.CAST_KEY = x.K"))
    add(None, "8f. UPDATE the credit string of each role link", (
        "UPDATE tmp_chr_link l INNER JOIN tmp_chr_pairstat s\n"
        "  ON s.KIND = l.KIND AND s.ID_WORK = l.ID_WORK AND s.ID_PERSON = l.ID_PERSON\n"
        "SET l.CAST_CHARACTER = s.CAST_CHARACTER"))
    # A spelling is learnt only where Wikidata gives the pair one character and TMDb one
    # string: "Batman / Joker (voice)" with two roles teaches nothing.
    add(None, "8g. CREATE tmp_chr_spell", (
        "CREATE TEMPORARY TABLE tmp_chr_spell (\n"
        "  ID_CHARACTER INT NOT NULL, RAW_KEY VARCHAR(255) NOT NULL, SAMPLE VARCHAR(600) NULL,\n"
        "  CLEAN_NAME VARCHAR(250) NULL, CLEAN_KEY VARCHAR(255) NULL, WORDS INT NOT NULL DEFAULT 0,\n"
        "  HAS_SLASH TINYINT NOT NULL DEFAULT 0, OWN_WORKS INT NOT NULL DEFAULT 0,\n"
        "  N_CHARS INT NOT NULL DEFAULT 0, KEY_OWN_WORKS INT NOT NULL DEFAULT 0, OWNER_OK TINYINT NOT NULL DEFAULT 1,\n"
        "  NAME_WORKS INT NOT NULL DEFAULT 0,\n"
        "  LINKED_WORKS INT NOT NULL DEFAULT 0, NAME_MATCH TINYINT NOT NULL DEFAULT 0, IS_SAFE TINYINT NOT NULL DEFAULT 0,\n"
        "  PRIMARY KEY (ID_CHARACTER, RAW_KEY), KEY IDX_KEY (RAW_KEY)\n" + STR_CHR_TMP))
    add("spellings", "8h. INSERT the spellings (one character, one string)", (
        "INSERT INTO tmp_chr_spell (ID_CHARACTER, RAW_KEY, SAMPLE, OWN_WORKS)\n"
        "SELECT l.ID_CHARACTER, s.CAST_KEY, MIN(s.CAST_CHARACTER), COUNT(*)\n"
        "FROM tmp_chr_link l INNER JOIN tmp_chr_pairstat s\n"
        "  ON s.KIND = l.KIND AND s.ID_WORK = l.ID_WORK AND s.ID_PERSON = l.ID_PERSON\n"
        "WHERE s.N_CHAR = 1 AND s.N_STR = 1 AND s.CAST_KEY IS NOT NULL AND s.CAST_KEY <> ''\n"
        "GROUP BY l.ID_CHARACTER, s.CAST_KEY"))
    add(None, "8i. UPDATE the spelling without its parentheses", (
        "UPDATE tmp_chr_spell SET CLEAN_NAME = LEFT(" + _f_charclean("SAMPLE") + ", 250), HAS_SLASH = (SAMPLE LIKE '%/%')"))
    add(None, "8j. UPDATE the key and the number of words of the clean spelling", (
        "UPDATE tmp_chr_spell SET\n"
        "  CLEAN_KEY = LEFT(" + _f_charkey("CLEAN_NAME") + ", 255),\n"
        "  WORDS = CASE WHEN " + _f_charnorm("CLEAN_NAME") + " = '' THEN 0\n"
        "               ELSE 1 + CHAR_LENGTH(" + _f_charnorm("CLEAN_NAME") + ") - CHAR_LENGTH(REPLACE(" + _f_charnorm("CLEAN_NAME") + ", ' ', '')) END"))

    # --- 9. The names Wikidata gives each character ------------------------------------
    add(None, "9a. CREATE tmp_chr_alias", (
        "CREATE TEMPORARY TABLE tmp_chr_alias (\n"
        "  ID_CHARACTER INT NOT NULL, ALIAS_NAME VARCHAR(250) NOT NULL, ALIAS_LANGUAGE VARCHAR(5) NOT NULL,\n"
        "  ALIAS_SOURCE VARCHAR(20) NOT NULL, ALIAS_KEY VARCHAR(255) NULL, FROM_FOLD TINYINT NOT NULL DEFAULT 0,\n"
        "  PRIMARY KEY (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE), KEY IDX_KEY (ALIAS_KEY), KEY IDX_CHARACTER (ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "9b. INSERT the English name", (
        "INSERT IGNORE INTO tmp_chr_alias (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE)\n"
        "SELECT c.ID_CHARACTER, c.CHARACTER_NAME, 'en', 'label' FROM tmp_chr_char c\n"
        "WHERE c.CHARACTER_NAME IS NOT NULL AND c.CHARACTER_NAME <> ''"))
    add(None, "9c. INSERT the French label of the main item", (
        "INSERT IGNORE INTO tmp_chr_alias (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE)\n"
        "SELECT m.ID_CHARACTER, i.LABEL_FR, 'fr', 'label'\n"
        "FROM tmp_chr_main m INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM\n"
        "WHERE m.ID_ITEM = m.ID_MAIN AND i.LABEL_FR IS NOT NULL AND i.LABEL_FR <> ''"))
    for strlang, strcolumn in (("en", "LABEL_EN"), ("fr", "LABEL_FR")):
        add(None, f"9d. INSERT the labels of the folded items ({strlang})", (
            "INSERT IGNORE INTO tmp_chr_alias (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE)\n"
            f"SELECT m.ID_CHARACTER, i.{strcolumn}, '{strlang}', 'version'\n"
            "FROM tmp_chr_main m INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM\n"
            f"WHERE m.ID_ITEM <> m.ID_MAIN AND i.{strcolumn} IS NOT NULL AND i.{strcolumn} <> ''"))
    # The aliases of the main item first, then those of the folded items, marked FROM_FOLD:
    # INSERT IGNORE keeps the first row of a name, so a name the main item gives itself is
    # never taken for one that came through a fold.
    for strwhich, strcond, intfold in (("main item", "=", 0), ("folded items", "<>", 1)):
        for strlang in ("en", "fr"):
            add(None, f"9e. INSERT the Wikidata aliases of the {strwhich} ({strlang})", (
                "INSERT IGNORE INTO tmp_chr_alias (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE, FROM_FOLD)\n"
                f"SELECT m.ID_CHARACTER, LEFT(jt.A, 250), '{strlang}', 'alias', {intfold}\n"
                "FROM tmp_chr_main m INNER JOIN tmp_chr_item i ON i.ID_ITEM = m.ID_ITEM,\n"
                "     JSON_TABLE(CASE WHEN JSON_VALID(i.ALIASES) THEN i.ALIASES ELSE '{}' END,\n"
                f"                '$.{strlang}[*]' COLUMNS (A VARCHAR(500) PATH '$')) jt\n"
                f"WHERE m.ID_ITEM {strcond} m.ID_MAIN AND jt.A IS NOT NULL AND jt.A <> ''"))
    add(None, "9f. UPDATE the key of each name", (
        "UPDATE tmp_chr_alias SET ALIAS_KEY = LEFT(" + _f_charkey("ALIAS_NAME") + ", 255)"))
    add(None, "9g. DELETE the names that normalise to nothing", (
        "DELETE FROM tmp_chr_alias WHERE ALIAS_KEY IS NULL OR ALIAS_KEY = ''"))
    # A folded item may be a version of two characters at once: Jamie Moriarty (Q77930734),
    # the Moriarty of the series Elementary, is also its Irene Adler, and Wikidata lists
    # "Irene Adler" among its aliases. Folded into Professor Moriarty, the item gave him that
    # name, and with 34 works against 12 he took it from Irene Adler herself (2026-12-14:
    # "Films with Irene Adler as a character" listed Moriarty's films). An alias that came
    # through a fold is dropped when it is the English label of another character. Only those:
    # a rule on every alias would switch off 216 good names ("Watson" for Dr. Watson, because
    # a one-film character is labelled "Watson"; "Nightwing", "Diana Prince", "Indy"),
    # measured by doc/sql/check-079-model-step-sizing.sql.
    add("aliases_fold_dropped", "9g-b. DELETE the aliases of folded items that are the label of another character", (
        "DELETE a FROM tmp_chr_alias a\n"
        "INNER JOIN tmp_chr_item i ON i.LABEL_KEY = a.ALIAS_KEY\n"
        "INNER JOIN tmp_chr_main m ON m.ID_ITEM = i.ID_ITEM\n"
        "WHERE a.FROM_FOLD = 1 AND m.ID_ITEM = m.ID_MAIN AND m.ID_CHARACTER <> a.ID_CHARACTER"))
    add(None, "9h. CREATE tmp_chr_namekey", (
        "CREATE TEMPORARY TABLE tmp_chr_namekey (\n"
        "  ID_CHARACTER INT NOT NULL, NAME_KEY VARCHAR(255) NOT NULL, PRIMARY KEY (ID_CHARACTER, NAME_KEY), KEY IDX_KEY (NAME_KEY)\n" + STR_CHR_TMP))
    add(None, "9i. INSERT the name keys of each character", (
        "INSERT IGNORE INTO tmp_chr_namekey (ID_CHARACTER, NAME_KEY) SELECT ID_CHARACTER, ALIAS_KEY FROM tmp_chr_alias"))
    # The labels apart from the Wikidata aliases. A label is what a character is called; an
    # alias is also what it was called once: Dick Grayson has "Batman" among his aliases
    # (he wore the suit), and that must take nothing away from Batman.
    add(None, "9i-a. CREATE tmp_chr_labelkey", (
        "CREATE TEMPORARY TABLE tmp_chr_labelkey (\n"
        "  ID_CHARACTER INT NOT NULL, NAME_KEY VARCHAR(255) NOT NULL, PRIMARY KEY (ID_CHARACTER, NAME_KEY), KEY IDX_KEY (NAME_KEY)\n" + STR_CHR_TMP))
    add(None, "9i-b. INSERT the keys of the labels of each character (main item and folded items)", (
        "INSERT IGNORE INTO tmp_chr_labelkey (ID_CHARACTER, NAME_KEY)\n"
        "SELECT ID_CHARACTER, ALIAS_KEY FROM tmp_chr_alias WHERE ALIAS_SOURCE IN ('label', 'version')"))
    add(None, "9j. CREATE tmp_chr_namenorm", (
        "CREATE TEMPORARY TABLE tmp_chr_namenorm (\n"
        "  ID_CHARACTER INT NOT NULL, NAME_NORM VARCHAR(255) NOT NULL, PRIMARY KEY (ID_CHARACTER, NAME_NORM)\n" + STR_CHR_TMP))
    # The names that find the actor of a tied work (step 11) are the labels, of the main
    # item and of the folded ones, never the Wikidata aliases: an alias can be an identity
    # another character bears in that very work ("Red Hood" is an alias of the Joker, and
    # Jason Todd in Batman Ninja; the dry run of 2026-12-12 made his actor a Joker).
    add(None, "9k. INSERT the normalised labels of each character", (
        "INSERT IGNORE INTO tmp_chr_namenorm (ID_CHARACTER, NAME_NORM)\n"
        "SELECT ID_CHARACTER, LEFT(" + _f_charnorm("ALIAS_NAME") + ", 255) FROM tmp_chr_alias\n"
        "WHERE ALIAS_SOURCE IN ('label', 'version')"))
    add(None, "9l. UPDATE the spellings that are a name of their character", (
        "UPDATE tmp_chr_spell s INNER JOIN tmp_chr_namekey n ON n.ID_CHARACTER = s.ID_CHARACTER AND n.NAME_KEY = s.CLEAN_KEY\n"
        "SET s.NAME_MATCH = 1"))

    # --- 10. How many works carry each key, and how many of them are the character's ------
    add(None, "10a. CREATE tmp_chr_keylist", (
        "CREATE TEMPORARY TABLE tmp_chr_keylist (NAME_KEY VARCHAR(255) NOT NULL PRIMARY KEY\n" + STR_CHR_TMP))
    add(None, "10b. INSERT the raw keys of the spellings", (
        "INSERT IGNORE INTO tmp_chr_keylist (NAME_KEY) SELECT RAW_KEY FROM tmp_chr_spell"))
    add(None, "10c. INSERT the clean keys of the spellings", (
        "INSERT IGNORE INTO tmp_chr_keylist (NAME_KEY) SELECT CLEAN_KEY FROM tmp_chr_spell WHERE CLEAN_KEY IS NOT NULL AND CLEAN_KEY <> ''"))
    add(None, "10d. INSERT the keys of the names", (
        "INSERT IGNORE INTO tmp_chr_keylist (NAME_KEY) SELECT ALIAS_KEY FROM tmp_chr_alias"))
    add(None, "10e. CREATE tmp_chr_keystat", (
        "CREATE TEMPORARY TABLE tmp_chr_keystat (\n"
        "  NAME_KEY VARCHAR(255) NOT NULL PRIMARY KEY, MOVIE_WORKS INT NOT NULL DEFAULT 0, SERIE_WORKS INT NOT NULL DEFAULT 0\n" + STR_CHR_TMP))
    add("key_works_movie", "10f. INSERT the movies that carry a cast credit of each key", (
        "INSERT INTO tmp_chr_keystat (NAME_KEY, MOVIE_WORKS)\n"
        "SELECT k.NAME_KEY, COUNT(DISTINCT pc.ID_MOVIE)\n"
        "FROM tmp_chr_keylist k\n"
        "STRAIGHT_JOIN T_WC_T2S_PERSON_MOVIE pc ON pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = k.NAME_KEY\n"
        "GROUP BY k.NAME_KEY"))
    add("key_works_serie", "10g. INSERT the series that carry a cast credit of each key", (
        "INSERT INTO tmp_chr_keystat (NAME_KEY, SERIE_WORKS)\n"
        "SELECT k.NAME_KEY, COUNT(DISTINCT pc.ID_SERIE)\n"
        "FROM tmp_chr_keylist k\n"
        "STRAIGHT_JOIN T_WC_T2S_PERSON_SERIE pc ON pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = k.NAME_KEY\n"
        "GROUP BY k.NAME_KEY\n"
        "ON DUPLICATE KEY UPDATE SERIE_WORKS = VALUES(SERIE_WORKS)"))
    add(None, "10h. CREATE tmp_chr_keychars", (
        "CREATE TEMPORARY TABLE tmp_chr_keychars (\n"
        "  RAW_KEY VARCHAR(255) NOT NULL PRIMARY KEY, N INT NOT NULL, OWN INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "10i. INSERT how many characters each spelling was seen for, and in how many roles", (
        "INSERT INTO tmp_chr_keychars (RAW_KEY, N, OWN) SELECT RAW_KEY, COUNT(*), SUM(OWN_WORKS) FROM tmp_chr_spell GROUP BY RAW_KEY"))
    # The best-known bearer of each name, by the works Wikidata ties to it, among the
    # characters that bear it as a label: a spelling that is the label of a character must
    # belong to that character to spread.
    add(None, "10j. CREATE tmp_chr_tiecount", (
        "CREATE TEMPORARY TABLE tmp_chr_tiecount (ID_CHARACTER INT NOT NULL PRIMARY KEY, WORKS INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "10j-a. INSERT the tied works of each character", (
        "INSERT INTO tmp_chr_tiecount (ID_CHARACTER, WORKS) SELECT ID_CHARACTER, COUNT(*) FROM tmp_chr_worktie GROUP BY ID_CHARACTER"))
    add(None, "10k. CREATE tmp_chr_namerank", (
        "CREATE TEMPORARY TABLE tmp_chr_namerank (\n"
        "  NAME_KEY VARCHAR(255) NOT NULL, ID_CHARACTER INT NOT NULL, WORKS INT NOT NULL, RN INT NOT NULL,\n"
        "  PRIMARY KEY (NAME_KEY, ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "10k-a. INSERT the bearers of each name, the best known first", (
        "INSERT INTO tmp_chr_namerank (NAME_KEY, ID_CHARACTER, WORKS, RN)\n"
        "SELECT n.NAME_KEY, n.ID_CHARACTER, t.WORKS,\n"
        "       ROW_NUMBER() OVER (PARTITION BY n.NAME_KEY ORDER BY t.WORKS DESC, n.ID_CHARACTER)\n"
        "FROM tmp_chr_labelkey n INNER JOIN tmp_chr_tiecount t ON t.ID_CHARACTER = n.ID_CHARACTER"))
    add(None, "10k-b. CREATE tmp_chr_nameowner", (
        "CREATE TEMPORARY TABLE tmp_chr_nameowner (\n"
        "  NAME_KEY VARCHAR(255) NOT NULL PRIMARY KEY, ID_TOP INT NOT NULL, TOP_WORKS INT NOT NULL, SECOND_WORKS INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "10k-c. INSERT the best-known bearer of each name and the works of the next one", (
        "INSERT INTO tmp_chr_nameowner (NAME_KEY, ID_TOP, TOP_WORKS, SECOND_WORKS)\n"
        "SELECT NAME_KEY, MAX(CASE WHEN RN = 1 THEN ID_CHARACTER END), MAX(CASE WHEN RN = 1 THEN WORKS END),\n"
        "       COALESCE(MAX(CASE WHEN RN = 2 THEN WORKS END), 0)\n"
        "FROM tmp_chr_namerank WHERE RN <= 2 GROUP BY NAME_KEY"))
    add(None, "10l. UPDATE the spellings: characters seen and roles so spelled", (
        "UPDATE tmp_chr_spell s INNER JOIN tmp_chr_keychars k ON k.RAW_KEY = s.RAW_KEY\n"
        "SET s.N_CHARS = k.N, s.KEY_OWN_WORKS = k.OWN"))
    add(None, "10m. UPDATE the spellings that are the label of a better-known character", (
        "UPDATE tmp_chr_spell s INNER JOIN tmp_chr_nameowner o ON o.NAME_KEY = s.CLEAN_KEY\n"
        "SET s.OWNER_OK = 0\n"
        "WHERE o.ID_TOP <> s.ID_CHARACTER OR o.TOP_WORKS < 2 * o.SECOND_WORKS"))
    add(None, "10n. UPDATE the spellings: works that carry them", (
        "UPDATE tmp_chr_spell s INNER JOIN tmp_chr_keystat k ON k.NAME_KEY = s.RAW_KEY\n"
        "SET s.NAME_WORKS = k.MOVIE_WORKS + k.SERIE_WORKS"))
    # The cast credits of the works Wikidata ties to a character, read once. Three steps
    # need them (the works that carry a spelling, the actor of a tie without one, by whole
    # string and by one role of the string): joining the credit tables three times let the
    # optimizer pick a plan that ran past ten minutes in the dry run of 2026-12-12.
    add(None, "10o. CREATE tmp_chr_tiecredit", (
        "CREATE TEMPORARY TABLE tmp_chr_tiecredit (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_PERSON INT NOT NULL,\n"
        "  CAST_CHARACTER VARCHAR(600) NULL, CAST_KEY VARCHAR(255) NULL, ROLES VARCHAR(700) NULL,\n"
        "  KEY IDX_KEY (KIND, ID_WORK, CAST_KEY)\n" + STR_CHR_TMP))
    for strkind, strtable, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
        add(f"tie_credits_{strkind}", f"10p. INSERT the cast credits of the tied works ({strkind})", (
            "INSERT INTO tmp_chr_tiecredit (KIND, ID_WORK, ID_PERSON, CAST_CHARACTER, CAST_KEY)\n"
            f"SELECT STRAIGHT_JOIN '{strkind}', pc.{strid}, pc.ID_PERSON, pc.CAST_CHARACTER, LEFT(pc.CAST_CHARACTER_KEY, 255)\n"
            f"FROM (SELECT DISTINCT ID_WORK FROM tmp_chr_worktie WHERE KIND = '{strkind}') w\n"
            f"INNER JOIN {strtable} pc ON pc.{strid} = w.ID_WORK\n"
            "WHERE pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER IS NOT NULL AND pc.CAST_CHARACTER <> ''"))
    # The roles of a credit as names between bars, computed once and only where the string
    # has several roles or a parenthesis: "Bruce Wayne / Batman (voice)" gives "bruce wayne|batman".
    add("tie_credit_roles", "10q. UPDATE the roles of the credits that have a slash or a parenthesis", (
        "UPDATE tmp_chr_tiecredit SET ROLES = LEFT(" + _f_charcomponents("CAST_CHARACTER") + ", 700)\n"
        "WHERE CAST_CHARACTER LIKE '%/%' OR CAST_CHARACTER LIKE '%(%'"))
    add(None, "10r. CREATE tmp_chr_spelllinked", (
        "CREATE TEMPORARY TABLE tmp_chr_spelllinked (\n"
        "  ID_CHARACTER INT NOT NULL, RAW_KEY VARCHAR(255) NOT NULL, N INT NOT NULL, PRIMARY KEY (ID_CHARACTER, RAW_KEY)\n" + STR_CHR_TMP))
    add("spellings_linked", "10r-a. INSERT the tied works that carry each spelling of the character", (
        "INSERT INTO tmp_chr_spelllinked (ID_CHARACTER, RAW_KEY, N)\n"
        "SELECT STRAIGHT_JOIN s.ID_CHARACTER, s.RAW_KEY, COUNT(DISTINCT w.KIND, w.ID_WORK)\n"
        "FROM tmp_chr_spell s\n"
        "INNER JOIN tmp_chr_worktie w ON w.ID_CHARACTER = s.ID_CHARACTER\n"
        "INNER JOIN tmp_chr_tiecredit tc ON tc.KIND = w.KIND AND tc.ID_WORK = w.ID_WORK AND tc.CAST_KEY = s.RAW_KEY\n"
        "GROUP BY s.ID_CHARACTER, s.RAW_KEY"))
    add(None, "10r-b. UPDATE the spellings: works tied to the character", (
        "UPDATE tmp_chr_spell s INNER JOIN tmp_chr_spelllinked x ON x.ID_CHARACTER = s.ID_CHARACTER AND x.RAW_KEY = s.RAW_KEY\n"
        "SET s.LINKED_WORKS = x.N"))
    # The rule is in the comment of DBL_CHARACTER_SAFE_SHARE.
    add("spellings_safe", "10s. UPDATE the safe spellings", (
        "UPDATE tmp_chr_spell SET IS_SAFE = 1\n"
        "WHERE LINKED_WORKS > 0 AND NAME_WORKS > LINKED_WORKS AND OWNER_OK = 1\n"
        f"  AND (N_CHARS = 1 OR OWN_WORKS >= {DBL_CHARACTER_SAFE_OWN_SHARE} * KEY_OWN_WORKS)\n"
        f"  AND ( LINKED_WORKS >= {DBL_CHARACTER_SAFE_SHARE} * NAME_WORKS\n"
        f"     OR (WORDS >= 2 AND (NAME_MATCH = 1 OR OWN_WORKS >= {INT_CHARACTER_SAFE_OWN_ROLES})\n"
        f"         AND LINKED_WORKS >= {DBL_CHARACTER_SAFE_NAME_SHARE} * NAME_WORKS) )"))

    # --- 11. The actor of a work Wikidata ties without naming him ---------------------------
    add(None, "11a. CREATE tmp_chr_orphan", (
        "CREATE TEMPORARY TABLE tmp_chr_orphan (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_CHARACTER INT NOT NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_CHARACTER), KEY IDX_CHARACTER (ID_CHARACTER)\n" + STR_CHR_TMP))
    add("orphans", "11b. INSERT the (work, character) ties that have no actor yet", (
        "INSERT INTO tmp_chr_orphan (KIND, ID_WORK, ID_CHARACTER)\n"
        "SELECT w.KIND, w.ID_WORK, w.ID_CHARACTER\n"
        "FROM tmp_chr_worktie w\n"
        "LEFT JOIN tmp_chr_link l ON l.KIND = w.KIND AND l.ID_WORK = w.ID_WORK AND l.ID_CHARACTER = w.ID_CHARACTER\n"
        "WHERE l.ID_WORK IS NULL"))
    add(None, "11c. CREATE tmp_chr_matchkey", (
        "CREATE TEMPORARY TABLE tmp_chr_matchkey (\n"
        "  ID_CHARACTER INT NOT NULL, NAME_KEY VARCHAR(255) NOT NULL, PRIMARY KEY (ID_CHARACTER, NAME_KEY)\n" + STR_CHR_TMP))
    add(None, "11d. INSERT the keys of the labels", (
        "INSERT IGNORE INTO tmp_chr_matchkey (ID_CHARACTER, NAME_KEY) SELECT ID_CHARACTER, NAME_KEY FROM tmp_chr_labelkey"))
    add(None, "11e. INSERT the spelling keys", (
        "INSERT IGNORE INTO tmp_chr_matchkey (ID_CHARACTER, NAME_KEY) SELECT ID_CHARACTER, RAW_KEY FROM tmp_chr_spell"))
    # A spelling seen for this character alone, without a slash, is a name of it in the
    # credits ("Bruce Wayne" for Batman): it may also be one role of a longer credit.
    add(None, "11e-a. INSERT the one-role spellings as names to look for", (
        "INSERT IGNORE INTO tmp_chr_namenorm (ID_CHARACTER, NAME_NORM)\n"
        "SELECT ID_CHARACTER, LEFT(" + _f_charnorm("CLEAN_NAME") + ", 255) FROM tmp_chr_spell\n"
        "WHERE HAS_SLASH = 0 AND N_CHARS = 1 AND CLEAN_KEY IS NOT NULL AND CLEAN_KEY <> ''"))
    # (a) the whole credit is a name or a known spelling of the character.
    add("links_credit_key", "11f. INSERT the credit links by whole string", (
        "INSERT IGNORE INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER)\n"
        "SELECT STRAIGHT_JOIN o.KIND, o.ID_WORK, o.ID_CHARACTER, tc.ID_PERSON, 'credit', MAX(tc.CAST_CHARACTER LIKE '%(voice%'), MIN(tc.CAST_CHARACTER)\n"
        "FROM tmp_chr_orphan o\n"
        "INNER JOIN tmp_chr_matchkey k ON k.ID_CHARACTER = o.ID_CHARACTER\n"
        "INNER JOIN tmp_chr_tiecredit tc ON tc.KIND = o.KIND AND tc.ID_WORK = o.ID_WORK AND tc.CAST_KEY = k.NAME_KEY\n"
        "GROUP BY o.KIND, o.ID_WORK, o.ID_CHARACTER, tc.ID_PERSON"))
    # (b) one role of the credit is a name of the character: "Bruce Wayne / Batman",
    # "Sherlock Holmes (voice)". A whole role, never a part of one: "Madame Maigret" is
    # not Maigret.
    add("links_credit_role", "11g. INSERT the credit links by one role of the string", (
        "INSERT IGNORE INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER)\n"
        "SELECT STRAIGHT_JOIN o.KIND, o.ID_WORK, o.ID_CHARACTER, tc.ID_PERSON, 'credit', MAX(tc.CAST_CHARACTER LIKE '%(voice%'), MIN(tc.CAST_CHARACTER)\n"
        "FROM tmp_chr_orphan o\n"
        "INNER JOIN tmp_chr_namenorm n ON n.ID_CHARACTER = o.ID_CHARACTER\n"
        "INNER JOIN tmp_chr_tiecredit tc ON tc.KIND = o.KIND AND tc.ID_WORK = o.ID_WORK\n"
        "WHERE tc.ROLES IS NOT NULL AND CONCAT('|', tc.ROLES, '|') LIKE CONCAT('%|', n.NAME_NORM, '|%')\n"
        "GROUP BY o.KIND, o.ID_WORK, o.ID_CHARACTER, tc.ID_PERSON"))

    # --- 12. The credits spelled in a way proper to the character, in other works ------------
    for strkind, strtable, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
        add(f"links_spelling_{strkind}", f"12a. INSERT the spelling links ({strkind})", (
            "INSERT IGNORE INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER)\n"
            f"SELECT '{strkind}', pc.{strid}, s.ID_CHARACTER, pc.ID_PERSON, 'spelling', MAX(pc.CAST_CHARACTER LIKE '%(voice%'), MIN(pc.CAST_CHARACTER)\n"
            "FROM tmp_chr_spell s\n"
            f"STRAIGHT_JOIN {strtable} pc ON pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = s.RAW_KEY\n"
            "WHERE s.IS_SAFE = 1\n"
            f"GROUP BY pc.{strid}, s.ID_CHARACTER, pc.ID_PERSON"))
    # The other credits of an actor Wikidata names in a role of the character, when the
    # whole credit, parentheses and leading article apart, is a label of the character (or a
    # one-role spelling learnt for it). The counts of IS_SAFE judge a spelling against every
    # credit spelled so, whoever plays it; here the actor is the evidence, so a common name
    # is safe for him: Chaplin's "Tramp" (4 films), "A Tramp" (4), "The Tramp" (3) were left
    # out, and with them the French label "Charlot" could not resolve (2 works against 23
    # unrelated credits, 2026-12-15). Labels only, never the Wikidata aliases (an alias can be
    # another identity, see 9k); a bare name under three letters is skipped; a credit whose
    # bare name is a label of two characters of the same actor is skipped as ambiguous.
    add(None, "12c-a. CREATE tmp_chr_actorpair", (
        "CREATE TEMPORARY TABLE tmp_chr_actorpair (\n"
        "  ID_PERSON INT NOT NULL, ID_CHARACTER INT NOT NULL, PRIMARY KEY (ID_PERSON, ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "12c-b. INSERT the (actor, character) pairs Wikidata names in a role", (
        "INSERT IGNORE INTO tmp_chr_actorpair (ID_PERSON, ID_CHARACTER)\n"
        "SELECT DISTINCT ID_PERSON, ID_CHARACTER FROM tmp_chr_link WHERE LINK_SOURCE = 'role' AND ID_PERSON > 0"))
    add(None, "12c-c. CREATE tmp_chr_actorname", (
        "CREATE TEMPORARY TABLE tmp_chr_actorname (\n"
        "  ID_CHARACTER INT NOT NULL, NAME_BARE VARCHAR(255) NOT NULL, PRIMARY KEY (ID_CHARACTER, NAME_BARE)\n" + STR_CHR_TMP))
    add(None, "12c-d. INSERT the bare labels and one-role spellings of the characters of those pairs", (
        "INSERT IGNORE INTO tmp_chr_actorname (ID_CHARACTER, NAME_BARE)\n"
        "SELECT n.ID_CHARACTER, LEFT(REGEXP_REPLACE(n.NAME_NORM, '^(the|a|an|le|la|les|l) ', ''), 255)\n"
        "FROM tmp_chr_namenorm n\n"
        "WHERE n.ID_CHARACTER IN (SELECT ID_CHARACTER FROM tmp_chr_actorpair)\n"
        "  AND CHAR_LENGTH(REGEXP_REPLACE(n.NAME_NORM, '^(the|a|an|le|la|les|l) ', '')) >= 3"))
    add(None, "12c-e. CREATE tmp_chr_actorcredit", (
        "CREATE TEMPORARY TABLE tmp_chr_actorcredit (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_PERSON INT NOT NULL,\n"
        "  CAST_CHARACTER VARCHAR(600) NULL, NAME_BARE VARCHAR(255) NULL,\n"
        "  KEY IDX_PERSON (ID_PERSON, NAME_BARE)\n" + STR_CHR_TMP))
    for strkind, strtable, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
        add(None, f"12c-f. INSERT the bare credits of those actors ({strkind})", (
            "INSERT INTO tmp_chr_actorcredit (KIND, ID_WORK, ID_PERSON, CAST_CHARACTER, NAME_BARE)\n"
            f"SELECT '{strkind}', pc.{strid}, pc.ID_PERSON, pc.CAST_CHARACTER, LEFT(" + _f_charbare(_f_charclean("pc.CAST_CHARACTER")) + ", 255)\n"
            f"FROM (SELECT DISTINCT ID_PERSON FROM tmp_chr_actorpair) ap\n"
            f"INNER JOIN {strtable} pc ON pc.ID_PERSON = ap.ID_PERSON\n"
            "WHERE pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER IS NOT NULL AND pc.CAST_CHARACTER <> ''"))
    add("links_actor", "12c-g. INSERT the actor links (an actor's other credits spelled as a label of his character)", (
        "INSERT IGNORE INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER)\n"
        "SELECT ac.KIND, ac.ID_WORK, MIN(ap.ID_CHARACTER), ac.ID_PERSON, 'actor', MAX(ac.CAST_CHARACTER LIKE '%(voice%'), MIN(ac.CAST_CHARACTER)\n"
        "FROM tmp_chr_actorcredit ac\n"
        "INNER JOIN tmp_chr_actorpair ap ON ap.ID_PERSON = ac.ID_PERSON\n"
        "INNER JOIN tmp_chr_actorname n ON n.ID_CHARACTER = ap.ID_CHARACTER AND n.NAME_BARE = ac.NAME_BARE\n"
        "GROUP BY ac.KIND, ac.ID_WORK, ac.ID_PERSON\n"
        "HAVING COUNT(DISTINCT ap.ID_CHARACTER) = 1"))
    # The credits Claude judged to be the character (process 83, verdict 'yes'): a spelling
    # the counts above leave alone ("Napoléon Ier" in Kolberg, 1945; any one-word name).
    if "spread" in arrverdicts:
        for strkind, strtable, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
            add(f"links_model_{strkind}", f"12b. INSERT the links Claude judged ({strkind}, process 83)", (
                "INSERT IGNORE INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER)\n"
                f"SELECT '{strkind}', pc.{strid}, c.ID_CHARACTER, pc.ID_PERSON, 'model', MAX(pc.CAST_CHARACTER LIKE '%(voice%'), MIN(pc.CAST_CHARACTER)\n"
                f"FROM {STR_CHARACTER_VERDICT_TABLE} v\n"
                "INNER JOIN tmp_chr_char c ON c.CHARACTER_UID = v.CHARACTER_UID\n"
                f"INNER JOIN {strtable} pc ON pc.{strid} = v.ID_WORK AND pc.CREDIT_TYPE = 'cast' AND pc.DELETED = 0 AND pc.CAST_CHARACTER_KEY = v.CAST_KEY\n"
                f"WHERE v.VERDICT_KIND = 'spread' AND v.KIND = '{strkind}' AND v.MODEL = '{STR_CHARACTER_VERDICT_MODEL}'\n"
                "  AND v.STATUS = 'done' AND v.VERDICT = 'yes' AND COALESCE(v.DELETED, 0) = 0\n"
                f"GROUP BY pc.{strid}, c.ID_CHARACTER, pc.ID_PERSON"))

    # --- 13. A work Wikidata ties and where no actor was found --------------------------------
    add(None, "13a. CREATE tmp_chr_orphan2", (
        "CREATE TEMPORARY TABLE tmp_chr_orphan2 (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, ID_CHARACTER INT NOT NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK, ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "13b. INSERT the ties still without an actor", (
        "INSERT INTO tmp_chr_orphan2 (KIND, ID_WORK, ID_CHARACTER)\n"
        "SELECT o.KIND, o.ID_WORK, o.ID_CHARACTER\n"
        "FROM tmp_chr_orphan o\n"
        "LEFT JOIN tmp_chr_link l ON l.KIND = o.KIND AND l.ID_WORK = o.ID_WORK AND l.ID_CHARACTER = o.ID_CHARACTER\n"
        "WHERE l.ID_WORK IS NULL"))
    add("links_work", "13c. INSERT the work links without an actor (ID_PERSON = 0)", (
        "INSERT INTO tmp_chr_link (KIND, ID_WORK, ID_CHARACTER, ID_PERSON, LINK_SOURCE, IS_VOICE)\n"
        "SELECT KIND, ID_WORK, ID_CHARACTER, 0, 'work', 0 FROM tmp_chr_orphan2"))

    # --- 14. The three link tables ---------------------------------------------------------------
    for strkind, strid in (("movie", "ID_MOVIE"), ("serie", "ID_SERIE")):
        # CHARACTER_NAME is copied into the link: a query that names a character filters
        # the link table on it, without a join.
        add(f"{strkind}_links", f"14a. INSERT the {strkind} links", (
            f"INSERT INTO {T[strkind]} ({strid}, ID_CHARACTER, CHARACTER_NAME, ID_PERSON, LINK_SOURCE, IS_VOICE, CAST_CHARACTER, DELETED, DAT_CREAT, TIM_UPDATED)\n"
            "SELECT l.ID_WORK, l.ID_CHARACTER, c.CHARACTER_NAME, l.ID_PERSON, l.LINK_SOURCE, l.IS_VOICE, l.CAST_CHARACTER, 0, CURDATE(), NOW()\n"
            "FROM tmp_chr_link l INNER JOIN tmp_chr_char c ON c.ID_CHARACTER = l.ID_CHARACTER\n"
            f"WHERE l.KIND = '{strkind}'"))
    add(None, "14b. CREATE tmp_chr_workfact", (
        "CREATE TEMPORARY TABLE tmp_chr_workfact (\n"
        "  KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL, WORK_YEAR INT NULL,\n"
        "  POPULARITY DOUBLE NULL, IMDB_RATING DOUBLE NULL, IMDB_RATING_WEIGHTED DOUBLE NULL,\n"
        "  PRIMARY KEY (KIND, ID_WORK)\n" + STR_CHR_TMP))
    add(None, "14c. INSERT year, popularity and ratings of the linked movies", (
        "INSERT INTO tmp_chr_workfact (KIND, ID_WORK, WORK_YEAR, POPULARITY, IMDB_RATING, IMDB_RATING_WEIGHTED)\n"
        "SELECT 'movie', m.ID_MOVIE, m.RELEASE_YEAR, m.POPULARITY, m.IMDB_RATING, m.IMDB_RATING_WEIGHTED\n"
        "FROM (SELECT DISTINCT ID_WORK FROM tmp_chr_link WHERE KIND = 'movie') l\n"
        "INNER JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = l.ID_WORK"))
    add(None, "14d. INSERT year, popularity and ratings of the linked series", (
        "INSERT INTO tmp_chr_workfact (KIND, ID_WORK, WORK_YEAR, POPULARITY, IMDB_RATING, IMDB_RATING_WEIGHTED)\n"
        "SELECT 'serie', s.ID_SERIE, s.FIRST_AIR_YEAR, s.POPULARITY, s.IMDB_RATING, s.IMDB_RATING_WEIGHTED\n"
        "FROM (SELECT DISTINCT ID_WORK FROM tmp_chr_link WHERE KIND = 'serie') l\n"
        "INNER JOIN T_WC_T2S_SERIE s ON s.ID_SERIE = l.ID_WORK"))
    add("person_links", "14e. INSERT the person links, derived from the work links", (
        f"INSERT INTO {T['person']}\n"
        "    (ID_PERSON, ID_CHARACTER, CHARACTER_NAME, MOVIE_COUNT, SERIE_COUNT, FIRST_YEAR, LAST_YEAR, IS_VOICE_ONLY, DELETED, DAT_CREAT, TIM_UPDATED)\n"
        "SELECT l.ID_PERSON, l.ID_CHARACTER, MIN(c.CHARACTER_NAME), SUM(l.KIND = 'movie'), SUM(l.KIND = 'serie'),\n"
        "       MIN(f.WORK_YEAR), MAX(f.WORK_YEAR), MIN(l.IS_VOICE), 0, CURDATE(), NOW()\n"
        "FROM tmp_chr_link l\n"
        "INNER JOIN tmp_chr_char c ON c.ID_CHARACTER = l.ID_CHARACTER\n"
        "LEFT JOIN tmp_chr_workfact f ON f.KIND = l.KIND AND f.ID_WORK = l.ID_WORK\n"
        "WHERE l.ID_PERSON > 0\n"
        "GROUP BY l.ID_PERSON, l.ID_CHARACTER"))

    # --- 15. Counts and averages of each character ------------------------------------------------
    add(None, "15a. CREATE tmp_chr_charwork", (
        "CREATE TEMPORARY TABLE tmp_chr_charwork (\n"
        "  ID_CHARACTER INT NOT NULL, KIND VARCHAR(5) NOT NULL, ID_WORK INT NOT NULL,\n"
        "  PRIMARY KEY (ID_CHARACTER, KIND, ID_WORK)\n" + STR_CHR_TMP))
    add(None, "15b. INSERT the works of each character, once each", (
        "INSERT IGNORE INTO tmp_chr_charwork (ID_CHARACTER, KIND, ID_WORK) SELECT ID_CHARACTER, KIND, ID_WORK FROM tmp_chr_link"))
    add(None, "15c. CREATE tmp_chr_count", (
        "CREATE TEMPORARY TABLE tmp_chr_count (\n"
        "  ID_CHARACTER INT NOT NULL PRIMARY KEY, MOVIES INT NOT NULL DEFAULT 0, SERIES INT NOT NULL DEFAULT 0,\n"
        "  PERSONS INT NOT NULL DEFAULT 0, POPULARITY DOUBLE NULL, IMDB_RATING DOUBLE NULL, IMDB_RATING_WEIGHTED DOUBLE NULL\n" + STR_CHR_TMP))
    # NULL rather than zero when nothing is rated: a zero would sort as a bad rating when
    # it means no measure (convention of the source works and the locations).
    add(None, "15d. INSERT works and averages per character", (
        "INSERT INTO tmp_chr_count (ID_CHARACTER, MOVIES, SERIES, POPULARITY, IMDB_RATING, IMDB_RATING_WEIGHTED)\n"
        "SELECT w.ID_CHARACTER, SUM(w.KIND = 'movie'), SUM(w.KIND = 'serie'),\n"
        "       AVG(NULLIF(f.POPULARITY, 0)), AVG(NULLIF(f.IMDB_RATING, 0)), AVG(NULLIF(f.IMDB_RATING_WEIGHTED, 0))\n"
        "FROM tmp_chr_charwork w\n"
        "LEFT JOIN tmp_chr_workfact f ON f.KIND = w.KIND AND f.ID_WORK = w.ID_WORK\n"
        "GROUP BY w.ID_CHARACTER"))
    add(None, "15e. CREATE tmp_chr_personcount", (
        "CREATE TEMPORARY TABLE tmp_chr_personcount (ID_CHARACTER INT NOT NULL PRIMARY KEY, N INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "15f. INSERT actors per character", (
        "INSERT INTO tmp_chr_personcount (ID_CHARACTER, N)\n"
        "SELECT ID_CHARACTER, COUNT(DISTINCT ID_PERSON) FROM tmp_chr_link WHERE ID_PERSON > 0 GROUP BY ID_CHARACTER"))
    add(None, "15g. UPDATE the actors of each character", (
        "UPDATE tmp_chr_count c INNER JOIN tmp_chr_personcount p ON p.ID_CHARACTER = c.ID_CHARACTER SET c.PERSONS = p.N"))
    add(None, "15h. UPDATE counts and averages of the characters", (
        f"UPDATE {T['character']} b INNER JOIN tmp_chr_count c ON c.ID_CHARACTER = b.ID_CHARACTER\n"
        "SET b.MOVIE_COUNT = c.MOVIES, b.SERIE_COUNT = c.SERIES, b.PERSON_COUNT = c.PERSONS,\n"
        "    b.POPULARITY = c.POPULARITY, b.IMDB_RATING = c.IMDB_RATING, b.IMDB_RATING_WEIGHTED = c.IMDB_RATING_WEIGHTED\n"
        "WHERE b.DELETED = 0"))

    # --- 16. The names: TMDb spellings added, then what resolves ------------------------------------
    # A TMDb spelling becomes a name when it is one role (no slash), was seen for this
    # character alone, is no Wikidata name of it already, and either was seen in two works
    # or covers half the works that carry it.
    add("aliases_tmdb", "16a. INSERT the TMDb spellings as names", (
        "INSERT IGNORE INTO tmp_chr_alias (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE, ALIAS_KEY)\n"
        "SELECT s.ID_CHARACTER, s.CLEAN_NAME, 'xx', 'tmdb', s.CLEAN_KEY\n"
        "FROM tmp_chr_spell s\n"
        "WHERE s.HAS_SLASH = 0 AND s.N_CHARS = 1 AND s.NAME_MATCH = 0\n"
        "  AND s.CLEAN_NAME IS NOT NULL AND s.CLEAN_NAME <> '' AND s.CLEAN_KEY IS NOT NULL AND s.CLEAN_KEY <> ''\n"
        "  AND (s.OWN_WORKS >= 2 OR 2 * s.LINKED_WORKS >= s.NAME_WORKS)"))
    # LINKED_WORK_COUNT: the works where the credit of the linked actor is spelled exactly
    # as the name. Read on the links themselves, which carry that credit string.
    add(None, "16b. CREATE tmp_chr_aliaslinked", (
        "CREATE TEMPORARY TABLE tmp_chr_aliaslinked (\n"
        "  ID_CHARACTER INT NOT NULL, ALIAS_KEY VARCHAR(255) NOT NULL, N INT NOT NULL, PRIMARY KEY (ID_CHARACTER, ALIAS_KEY)\n" + STR_CHR_TMP))
    add("aliases_linked", "16c. INSERT the works of each character by the spelling of the linked credit", (
        "INSERT INTO tmp_chr_aliaslinked (ID_CHARACTER, ALIAS_KEY, N)\n"
        "SELECT x.ID_CHARACTER, x.K, COUNT(DISTINCT x.KIND, x.ID_WORK)\n"
        "FROM (SELECT l.ID_CHARACTER, l.KIND, l.ID_WORK, LEFT(" + _f_charkey("l.CAST_CHARACTER") + ", 255) AS K\n"
        "      FROM tmp_chr_link l WHERE l.CAST_CHARACTER IS NOT NULL AND l.CAST_CHARACTER <> '') x\n"
        "GROUP BY x.ID_CHARACTER, x.K"))
    add(None, "16e. CREATE tmp_chr_aliasrank", (
        "CREATE TEMPORARY TABLE tmp_chr_aliasrank (\n"
        "  ALIAS_KEY VARCHAR(255) NOT NULL, ID_CHARACTER INT NOT NULL, WORKS INT NOT NULL, RN INT NOT NULL,\n"
        "  PRIMARY KEY (ALIAS_KEY, ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "16f. INSERT the bearers of each name, the best known first", (
        "INSERT INTO tmp_chr_aliasrank (ALIAS_KEY, ID_CHARACTER, WORKS, RN)\n"
        "SELECT x.ALIAS_KEY, x.ID_CHARACTER, x.WORKS,\n"
        "       ROW_NUMBER() OVER (PARTITION BY x.ALIAS_KEY ORDER BY x.WORKS DESC, x.ID_CHARACTER)\n"
        "FROM (SELECT DISTINCT a.ALIAS_KEY, a.ID_CHARACTER, c.MOVIES + c.SERIES AS WORKS\n"
        "      FROM tmp_chr_alias a INNER JOIN tmp_chr_count c ON c.ID_CHARACTER = a.ID_CHARACTER) x"))
    add(None, "16g. CREATE tmp_chr_aliastop", (
        "CREATE TEMPORARY TABLE tmp_chr_aliastop (\n"
        "  ALIAS_KEY VARCHAR(255) NOT NULL PRIMARY KEY, ID_TOP INT NOT NULL, TOP_WORKS INT NOT NULL, SECOND_WORKS INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "16h. INSERT the best-known bearer of each name and the works of the next one", (
        "INSERT INTO tmp_chr_aliastop (ALIAS_KEY, ID_TOP, TOP_WORKS, SECOND_WORKS)\n"
        "SELECT ALIAS_KEY, MAX(CASE WHEN RN = 1 THEN ID_CHARACTER END), MAX(CASE WHEN RN = 1 THEN WORKS END),\n"
        "       COALESCE(MAX(CASE WHEN RN = 2 THEN WORKS END), 0)\n"
        "FROM tmp_chr_aliasrank WHERE RN <= 2 GROUP BY ALIAS_KEY"))
    # The same among the characters that bear the name as a label: a label is judged
    # against the other labels only, an alias against every bearer.
    add(None, "16h-a. CREATE tmp_chr_labelrank", (
        "CREATE TEMPORARY TABLE tmp_chr_labelrank (\n"
        "  ALIAS_KEY VARCHAR(255) NOT NULL, ID_CHARACTER INT NOT NULL, WORKS INT NOT NULL, RN INT NOT NULL,\n"
        "  PRIMARY KEY (ALIAS_KEY, ID_CHARACTER)\n" + STR_CHR_TMP))
    add(None, "16h-b. INSERT the characters that bear each name as a label, the best known first", (
        "INSERT INTO tmp_chr_labelrank (ALIAS_KEY, ID_CHARACTER, WORKS, RN)\n"
        "SELECT x.NAME_KEY, x.ID_CHARACTER, x.WORKS,\n"
        "       ROW_NUMBER() OVER (PARTITION BY x.NAME_KEY ORDER BY x.WORKS DESC, x.ID_CHARACTER)\n"
        "FROM (SELECT l.NAME_KEY, l.ID_CHARACTER, c.MOVIES + c.SERIES AS WORKS\n"
        "      FROM tmp_chr_labelkey l INNER JOIN tmp_chr_count c ON c.ID_CHARACTER = l.ID_CHARACTER) x"))
    add(None, "16h-c. CREATE tmp_chr_labeltop", (
        "CREATE TEMPORARY TABLE tmp_chr_labeltop (\n"
        "  ALIAS_KEY VARCHAR(255) NOT NULL PRIMARY KEY, ID_TOP INT NOT NULL, TOP_WORKS INT NOT NULL, SECOND_WORKS INT NOT NULL\n" + STR_CHR_TMP))
    add(None, "16h-d. INSERT the best-known label bearer of each name and the works of the next one", (
        "INSERT INTO tmp_chr_labeltop (ALIAS_KEY, ID_TOP, TOP_WORKS, SECOND_WORKS)\n"
        "SELECT ALIAS_KEY, MAX(CASE WHEN RN = 1 THEN ID_CHARACTER END), MAX(CASE WHEN RN = 1 THEN WORKS END),\n"
        "       COALESCE(MAX(CASE WHEN RN = 2 THEN WORKS END), 0)\n"
        "FROM tmp_chr_labelrank WHERE RN <= 2 GROUP BY ALIAS_KEY"))
    # The rule is in the comment of DBL_CHARACTER_RESOLVE_RATIO.
    strcredits = "(COALESCE(k.MOVIE_WORKS, 0) + COALESCE(k.SERIE_WORKS, 0))"
    add("aliases", "16i. INSERT the names, with what resolves", (
        f"INSERT INTO {T['alias']}\n"
        "    (ID_CHARACTER, ALIAS_NAME, ALIAS_LANGUAGE, ALIAS_SOURCE, CREDIT_WORK_COUNT, LINKED_WORK_COUNT, CHARACTER_WORK_COUNT,\n"
        "     IS_RESOLVABLE, DELETED, DAT_CREAT, TIM_UPDATED)\n"
        f"SELECT a.ID_CHARACTER, a.ALIAS_NAME, a.ALIAS_LANGUAGE, a.ALIAS_SOURCE, {strcredits}, COALESCE(x.N, 0),\n"
        "       COALESCE(n.MOVIES + n.SERIES, 0),\n"
        "       CASE WHEN a.ALIAS_SOURCE IN ('label', 'version')\n"
        "             AND lt.ID_TOP = a.ID_CHARACTER AND lt.TOP_WORKS >= 2 * lt.SECOND_WORKS\n"
        f"             AND lt.TOP_WORKS >= {DBL_CHARACTER_RESOLVE_RATIO} * ({strcredits} - COALESCE(x.N, 0)) THEN 1\n"
        "            WHEN a.ALIAS_SOURCE NOT IN ('label', 'version')\n"
        "             AND t.ID_TOP = a.ID_CHARACTER AND t.TOP_WORKS >= 2 * t.SECOND_WORKS\n"
        f"             AND t.TOP_WORKS >= {DBL_CHARACTER_RESOLVE_ALIAS_RATIO} * ({strcredits} - COALESCE(x.N, 0))\n"
        f"             AND (a.ALIAS_SOURCE <> 'tmdb' OR COALESCE(x.N, 0) >= {DBL_CHARACTER_RESOLVE_TMDB_SHARE} * {strcredits}) THEN 1\n"
        "            ELSE 0 END,\n"
        "       0, CURDATE(), NOW()\n"
        "FROM tmp_chr_alias a\n"
        "LEFT JOIN tmp_chr_keystat k ON k.NAME_KEY = a.ALIAS_KEY\n"
        "LEFT JOIN tmp_chr_aliaslinked x ON x.ID_CHARACTER = a.ID_CHARACTER AND x.ALIAS_KEY = a.ALIAS_KEY\n"
        "LEFT JOIN tmp_chr_aliastop t ON t.ALIAS_KEY = a.ALIAS_KEY\n"
        "LEFT JOIN tmp_chr_labeltop lt ON lt.ALIAS_KEY = a.ALIAS_KEY\n"
        "LEFT JOIN tmp_chr_count n ON n.ID_CHARACTER = a.ID_CHARACTER"))
    # The characters a question may be answered by: the API loads their names, and
    # embedding-update embeds them and no other (a character whose only names are borne
    # by hundreds of unrelated credits must not be found by a vector search either).
    add("characters_resolvable", "16j. UPDATE the characters that have a name that resolves", (
        f"UPDATE {T['character']} b INNER JOIN (\n"
        f"    SELECT ID_CHARACTER FROM {T['alias']} WHERE IS_RESOLVABLE = 1 GROUP BY ID_CHARACTER) x ON x.ID_CHARACTER = b.ID_CHARACTER\n"
        "SET b.IS_RESOLVABLE = 1 WHERE b.DELETED = 0"))
    return arrsteps


def f_characterschemamissing():
    """Return what process 82 lacks in the database, "" when all is there.

    The shape of the tables comes from doc/sql/migration-079-t2s-character.sql, run by hand.
    Code deployed before it must skip the rebuild and say why, not fail every night.
    """
    cursor = cp.f_getconnection().cursor()
    try:
        cursor.execute(
            "SELECT SUM(TABLE_NAME = 'T_WC_T2S_CHARACTER' AND COLUMN_NAME = 'CHARACTER_UID') AS UID_COLUMN, "
            "SUM(TABLE_NAME = 'T_WC_T2S_MOVIE_CHARACTER' AND COLUMN_NAME = 'LINK_SOURCE') AS LINK_COLUMN, "
            "SUM(TABLE_NAME = 'T_WC_T2S_CHARACTER_ALIAS') AS ALIAS_COLUMNS, "
            "SUM(TABLE_NAME = 'T_WC_T2S_CHARACTER_ITEM') AS ITEM_COLUMNS "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN "
            "('T_WC_T2S_CHARACTER', 'T_WC_T2S_MOVIE_CHARACTER', 'T_WC_T2S_CHARACTER_ALIAS', 'T_WC_T2S_CHARACTER_ITEM')")
        arrrow = cursor.fetchone() or {}
    finally:
        cursor.close()
    arrmissing = []
    if not int(arrrow.get("UID_COLUMN") or 0):
        arrmissing.append("T_WC_T2S_CHARACTER.CHARACTER_UID")
    if not int(arrrow.get("LINK_COLUMN") or 0):
        arrmissing.append("T_WC_T2S_MOVIE_CHARACTER.LINK_SOURCE")
    if not int(arrrow.get("ALIAS_COLUMNS") or 0):
        arrmissing.append("T_WC_T2S_CHARACTER_ALIAS")
    if not int(arrrow.get("ITEM_COLUMNS") or 0):
        arrmissing.append("T_WC_T2S_CHARACTER_ITEM")
    if arrmissing:
        return ", ".join(arrmissing) + f" ({STR_CHARACTER_MIGRATION} not applied)"
    return ""


def f_buildcharactertables():
    """Process 82: rebuild T_WC_T2S_CHARACTER and its five satellite tables, in full.

    The statements and their reasons are in f_charactersteps(). The six tables are built
    as _BUILD copies and swapped by one atomic RENAME, so the served tables are never empty
    and a failure leaves them as they were. Returns a dictionary of counts.
    """
    connection = cp.connectioncp
    cursor = connection.cursor()
    arrresult = {}
    arrtables = list(ARR_CHARACTER_TABLES.values())
    strcharacter = ARR_CHARACTER_TABLES["character"]
    try:
        cursor.execute("SET SESSION innodb_lock_wait_timeout = 120")
        # READ COMMITTED when no binary log needs the source rows locked: an
        # INSERT ... SELECT on the Wikidata statements takes shared locks under REPEATABLE
        # READ and collides with a wikidata-crawler load (reasoning of process 72).
        try:
            cursor.execute("SELECT @@GLOBAL.log_bin AS LOGBIN, @@GLOBAL.binlog_format AS FORMAT")
            arrbinlog = cursor.fetchone()
            if int(arrbinlog["LOGBIN"] or 0) != 1 or (arrbinlog["FORMAT"] or "").upper() == "ROW":
                cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                print("82: READ COMMITTED, the INSERT ... SELECT will not lock the Wikidata source rows.")
        except Exception as isolationerror:
            print(f"82: isolation left at default ({type(isolationerror).__name__}: {isolationerror}).")

        for strtable in arrtables:
            print(f"82:   DROP and CREATE {strtable}_BUILD ...", flush=True)
            cursor.execute(f"DROP TABLE IF EXISTS {strtable}_BUILD")
            cursor.execute(f"CREATE TABLE {strtable}_BUILD LIKE {strtable}")
        connection.commit()

        # The verdicts of process 83, for the kinds switched on and once their table exists.
        arrverdicts = ()
        if ARR_CHARACTER_VERDICT_APPLIED:
            cursor.execute("SELECT COUNT(*) AS N FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
                           f"AND TABLE_NAME = '{STR_CHARACTER_VERDICT_TABLE}'")
            if int(cursor.fetchone()["N"] or 0):
                arrverdicts = tuple(ARR_CHARACTER_VERDICT_APPLIED)
            print(f"82: verdicts of process 83 applied: {', '.join(arrverdicts) or 'none, the table is missing'}")
        arrresult["verdicts"] = ",".join(arrverdicts)

        cursor.execute("SELECT COUNT(*) AS N FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
                       f"AND TABLE_NAME = '{ARR_CHARACTER_TABLES['item']}' AND COLUMN_NAME IN ('TOP_MOVIES', 'TOP_SERIES')")
        blntopworks = int(cursor.fetchone()["N"] or 0) == 2
        if not blntopworks:
            print("82: best-known works of the versions left out, doc/sql/migration-468-character-item-works.sql is not applied")

        for strkey, strstep, strsql in f_charactersteps(arrverdicts=arrverdicts, blntopworks=blntopworks):
            print(f"82:   {strstep} ...", flush=True)
            if strkey == "@autoincrement":
                # CREATE ... LIKE does not carry the counter, and no row is ever removed,
                # so MAX over the served table is the true high.
                cursor.execute(f"SELECT COALESCE(MAX(ID_CHARACTER), 0) AS M FROM {strcharacter}")
                lngnextid = int(cursor.fetchone()["M"]) + 1
                cursor.execute(f"ALTER TABLE {strcharacter}_BUILD AUTO_INCREMENT = {lngnextid}")
                arrresult["next_id"] = lngnextid
                continue
            cursor.execute(strsql)
            if strkey:
                arrresult[strkey] = cursor.rowcount
            connection.commit()

        # Counts for the log and the server variables, read on the tables about to be served.
        cursor.execute(f"SELECT LINK_SOURCE AS S, COUNT(*) AS C FROM {ARR_CHARACTER_TABLES['movie']}_BUILD GROUP BY LINK_SOURCE")
        arrresult["movie_sources"] = {row["S"]: int(row["C"]) for row in cursor.fetchall()}
        cursor.execute(f"SELECT LINK_SOURCE AS S, COUNT(*) AS C FROM {ARR_CHARACTER_TABLES['serie']}_BUILD GROUP BY LINK_SOURCE")
        arrresult["serie_sources"] = {row["S"]: int(row["C"]) for row in cursor.fetchall()}
        cursor.execute(f"SELECT COUNT(*) AS C, COALESCE(SUM(IS_REAL_PERSON), 0) AS P, COALESCE(SUM(ITEM_COUNT > 1), 0) AS F "
                       f"FROM {strcharacter}_BUILD WHERE DELETED = 0")
        arrrow = cursor.fetchone()
        arrresult["served"] = int(arrrow["C"])
        arrresult["real_persons"] = int(arrrow["P"])
        arrresult["folded"] = int(arrrow["F"])
        cursor.execute(f"SELECT COALESCE(SUM(IS_RESOLVABLE), 0) AS R FROM {ARR_CHARACTER_TABLES['alias']}_BUILD")
        arrresult["aliases_resolvable"] = int(cursor.fetchone()["R"])
        cursor.execute("DROP TEMPORARY TABLE IF EXISTS " + ", ".join(ARR_CHARACTER_TMP_TABLES))

        # A rebuild that found no character is a failed read of Wikidata, not a result to
        # serve: the swap would empty six tables.
        if arrresult["served"] == 0:
            raise RuntimeError("the rebuild found no character: the served tables are kept")

        # The swap, one atomic RENAME of the six tables. The step most exposed to a
        # metadata lock: a session with an open transaction on a served table (a phpMyAdmin
        # tab) is enough to fail it in 1205.
        for strtable in arrtables:
            cursor.execute(f"DROP TABLE IF EXISTS {strtable}_OLD")
        connection.commit()
        print("82:   RENAME the six tables ...", flush=True)
        cursor.execute("RENAME TABLE\n" + ",\n".join(f"  {t} TO {t}_OLD,\n  {t}_BUILD TO {t}" for t in arrtables))
        connection.commit()
        for strtable in arrtables:
            cursor.execute(f"DROP TABLE IF EXISTS {strtable}_OLD")
        connection.commit()
        return arrresult
    finally:
        cursor.close()
