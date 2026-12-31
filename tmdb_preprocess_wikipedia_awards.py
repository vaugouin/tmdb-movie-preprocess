"""Process 89, T2S_WIKIPEDIA_AWARD: the award results of the Wikipedia pages that Wikidata does not
give, carried into the award and nomination link tables with SOURCE = 'wikipedia'
(WIKIPEDIA-CRAWLER-037).

WHERE THE RESULTS COME FROM. wikipedia-crawler has Claude read the awards sections of the movie and
series pages (T_WC_T2S_WIKIPEDIA_AWARD, one row per result as the page states it, with the award
item when the page's own link, or the names, give one without guessing). Only the results whose
award we already hold are carried: a row without one stays in that table. Processes 44 and 47 write
the 'wikidata' rows of the same link tables and never delete a 'wikipedia' row; this process is the
only writer of those, and runs after both.

WHO GETS THE AWARD (decided by Philippe, 2026-12-31). A result that names nobody goes to the work.
A result that names recipients goes to the persons, with the work it was won for (ID_MOVIE_FOR,
ID_SERIE_FOR), and not to the work. Exception: a prize for the work itself (f_isworkaward: best film,
best series, best documentary, Palme d'Or...) goes to the work as well, because pages name its
producers or its director: on 97 of 178 page lines of the Oscar for Best Picture the film would
otherwise not have it.

WHICH PERSON. The name is looked up in the links of the same page (the article it points to is a
person we hold), then among the credits of the work. A name that gives no person, or several, is
left out: a homonym with someone else's Oscar is worse than a missing row. So companies and song
titles named as recipients give nothing.

WHAT COUNTS AS ALREADY HELD, so that a win is never listed twice:
  movie   Wikidata gives the award to the movie, whatever the year. Wikidata and the pages differ
          by a year on one dated win in nine (ceremony year against film year), and a movie does not
          win the same award twice.
  series  Wikidata gives it for the same year, or without a year. A series does win the same award
          several years running, so the year is part of the win.
  person  Wikidata gives it for the same work; or it does not say for which work, and the years
          agree within one or one of them is unknown. For a movie, also when it is the same win
          stated for another film (f_samewin): one win given for several films is on the page of
          each, dated by the film or by the ceremony (the single Oscar of Janet Gaynor, 1929,
          came back as 1927 and undated). The same rule applies among the pages themselves.
  nominations  one row per (work or person, nomination), no year, as in process 47.
THE YEAR OF A WIN is the year of its ceremony when the page names one (f_ceremonyyears, f_winyear).
Pages date a win by the film or not at all: the Oscar of Frank Borzage came in as 1927 with the
ceremony of 1929, and "the first Oscars" then answered with him alone. On 2026-12-31, 128 of 7,014
wins had another year than their ceremony and 441 had none.

Between the two languages the English page comes first; the French page adds what it lacks.

A SIDE PRIZE IS NOT THE MAIN ONE. The pages link "Golden Lion for a first work", "Golden Bear for
the best short film" or "Petit Lion d'or" to the article of the main prize, so the link matches them
to it: read one by one on 2026-12-31, 26 of the 42 winners added to the Palme d'Or, the Golden Lion
and the Golden Bear had won something else. f_issideprize drops them, for the top festival prizes
only: elsewhere the same words are part of the right category (Emmy "Miniseries or a Special").

The rows are synchronised, not rebuilt: ID_ROW stays for a result that has not moved. Everything is
one transaction, and nothing is written when the source looks half-loaded (f_mergeskipreason).
"""
import re
import unicodedata
from datetime import datetime

import citizenphil as cp

STR_STAGING_TABLE = "T_WC_T2S_WIKIPEDIA_AWARD"
STR_SOURCE_WIKIPEDIA = "wikipedia"
INT_SQL_CHUNK = 1000
INT_YEAR_MIN = 1900
# A run that would drop more than half of the rows already carried is refused above this size.
INT_SHRINK_FLOOR = 1000

# link table: (entity column, entity table, its sort column, dictionary table, its id, count column)
DICT_LINK = {
    "T_WC_T2S_MOVIE_AWARD": ("ID_MOVIE", "T_WC_T2S_MOVIE", "IMDB_RATING_WEIGHTED", "T_WC_T2S_AWARD", "ID_AWARD", "MOVIE_COUNT"),
    "T_WC_T2S_SERIE_AWARD": ("ID_SERIE", "T_WC_T2S_SERIE", "IMDB_RATING_WEIGHTED", "T_WC_T2S_AWARD", "ID_AWARD", "SERIE_COUNT"),
    "T_WC_T2S_PERSON_AWARD": ("ID_PERSON", "T_WC_T2S_PERSON", "POPULARITY", "T_WC_T2S_AWARD", "ID_AWARD", "PERSON_COUNT"),
    "T_WC_T2S_MOVIE_NOMINATION": ("ID_MOVIE", "T_WC_T2S_MOVIE", "IMDB_RATING_WEIGHTED", "T_WC_T2S_NOMINATION", "ID_NOMINATION", "MOVIE_COUNT"),
    "T_WC_T2S_SERIE_NOMINATION": ("ID_SERIE", "T_WC_T2S_SERIE", "IMDB_RATING_WEIGHTED", "T_WC_T2S_NOMINATION", "ID_NOMINATION", "SERIE_COUNT"),
    "T_WC_T2S_PERSON_NOMINATION": ("ID_PERSON", "T_WC_T2S_PERSON", "POPULARITY", "T_WC_T2S_NOMINATION", "ID_NOMINATION", "PERSON_COUNT"),
}


def f_linkcolumns(strtable):
    """The columns that identify a row of a link table for this process, in the order of its tuples."""
    strentity, _, _, _, strdictid, _ = DICT_LINK[strtable]
    arrcolumns = [strentity, strdictid]
    if strtable.endswith("_AWARD"):
        arrcolumns += ["AWARD_YEAR", "ID_CEREMONY_WIKIDATA"]
    if strtable == "T_WC_T2S_PERSON_AWARD":
        arrcolumns += ["ID_MOVIE_FOR", "ID_SERIE_FOR"]
    return arrcolumns


# A prize for the work: its category, read from the word "Best" on (or "Film of the Year"), names a kind of work and nothing
# that a person does or that is one element of the work. The body of the award is left out of the
# reading ("Filmfare Award for Best Actor", "BMI Film & TV Awards"). Reviewed on the 3,927 awards and
# nominations that results with named recipients are matched to (check-037-work-award-names.sql).
RE_CATEGORY = re.compile(r"\b(?:best|outstanding|worst|favou?rite)\b.*|\b(?:film|movie|picture|programme|program|series) of the year$")
RE_WORK_KIND = re.compile(
    r"\b(?:films?|movies?|(?:motion )?pictures?|features?|telefilms?|telefeatures?|documentary|documentaries|series|mini-?series|sitcom|"
    r"programmes?|programs?|(?:tv|television|reality|talk|variety) shows?|dramatic presentation|animated short|situation comedy)\b")
RE_NOT_THE_WORK = re.compile(
    r"\b(?:act(?:or|ors|ress|resses|ing)|direct(?:or|ors|ing|ion|orial)|perform\w*|supporting|leading|lead|lyric\w*|scores?|scoring|songs?|"
    r"music(?!al)|theme|soundtrack|compos\w*|screenplay\w*|screenwrit\w*|writ(?:er|ers|ing|ten)|scripts?|story|dialogues?|adaptation|"
    r"cinematograph\w*|photograph\w*|camera\w*|edit(?:ed|ing|or|ors)|creators?|videos?|models?|miniatures?|design\w*|art|sets?|decorat\w*|costumes?|wardrobe|make-?up|hair\w*|"
    r"effects|sound|audio\w*|mixing|choreograph\w*|stunts?|casting|cast|ensemble|producers?|supervision|processing|lab|singer|playback|"
    r"vocal\w*|voice\w*|male|female|man|woman|men|women|newcomer|breakthrough|breakout|star|role|villain|hero\w*|superhero\w*|comedian|"
    r"child|artists?|host|presenter|narrator|kiss|liplock|chemistry|duo|couple|team|fight|scene|sequence|moment|transformation|technical|"
    r"technician|animator|character\w*|storyboard\w*|achievement|contribution|lifetime|filmmakers?|personality|guest|titles?|trailer|"
    r"poster|advertis\w*|lighting|creative|dance|line|dvd|blu-ray|book|critic|criticism|company|studio|network|website|marketing)\b")
# The top prizes of the festivals, which are given to a film whatever name the page puts beside them.
SET_WORK_PRIZES = {
    "palme d'or", "short film palme d'or", "cannes film festival grand prix", "camera d'or", "queer palm", "l'oeil d'or", "golden lion",
    "queer lion", "grand jury prize of the venice film festival", "golden bear", "silver bear grand jury prize", "teddy award",
    "golden leopard", "golden shell", "crystal globe", "louis delluc prize", "grand jury prize of the sundance festival",
    "toronto international film festival people's choice award", "independent spirit john cassavetes award",
}


# The top festival prizes whose name side prizes borrow, and how a page words such a side prize: just
# before the name ("special Golden Lion", "Petit Lion d'or"), or after it in the same phrase ("Golden
# Bear for best short film", "Lion d'or de la premiere oeuvre"). A comma or a full stop ends the phrase.
SET_BORROWED_PRIZES = {"palme d'or", "golden lion", "golden bear", "golden leopard", "golden shell", "crystal globe"}
STR_PRIZE_NAMES = (r"(?:palmes? d'or|golden palm|golden lions?|lions? d'or|leone d'oro|golden bears?|ours d'or|golden leopards?|leopards? d'or|"
                   r"golden shells?|coquilles? d'or|concha de oro|crystal globes?|globes? de cristal)")
RE_SIDE_BEFORE = re.compile(r"\b(?:special|honorary|petite?|small|little|student|junior|short film|documentary) " + STR_PRIZE_NAMES)
RE_SIDE_AFTER = re.compile(
    STR_PRIZE_NAMES + r"[^,;:|.]{0,60}?\b(?:special\w*|honou?r\w*|career|lifetime|carriere|short|courts?|documentar\w*|documentaires?|animat\w*|"
    r"premiere oeuvre|first (?:work|film|feature)|nouveau cinema|public|audience|jeune|youth|student|interpretation|acting|act(?:or|ress)|valence|valencia)\b")
RE_SIDE_CATEGORY = re.compile(r"\bgeneration (?:k ?plus|14 ?plus)\b|\b(?:short film|court[- ]metrage|first work|premiere oeuvre)\b")


# ---- the rules, without a database (test-037-wikipedia-award-merge.py) -----------------------

def f_recipientnames(strrecipients):
    """The names of a RECIPIENTS cell, which awards_run.py joins with ' ; '."""
    return [n.strip() for n in (strrecipients or "").split(" ; ") if n.strip()]


def f_plain(strtext):
    """Lower case, no accent, straight apostrophes, oe for the ligature, links reduced to their text."""
    strtext = re.sub(r"\[([^\]]*)\]\((?:[^()]|\([^()]*\))*\)", r"\1", strtext or "")
    strtext = strtext.replace("\u2019", "'").replace("\u0152", "Oe").replace("\u0153", "oe").lower()
    strtext = "".join(c for c in unicodedata.normalize("NFKD", strtext) if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", strtext).strip()


def f_issideprize(strname, strcategory, strevidence):
    """True when the page states a side prize that borrows the name of a top festival prize."""
    if f_plain(strname) not in SET_BORROWED_PRIZES:
        return False
    for strtext in (f_plain(strcategory), f_plain(strevidence)):
        if RE_SIDE_BEFORE.search(strtext) or RE_SIDE_AFTER.search(strtext):
            return True
    return bool(RE_SIDE_CATEGORY.search(f_plain(strcategory)))


def f_isworkaward(strname):
    """True when the award (its English name) is given to the work itself."""
    strkey = f_plain(strname)
    if strkey in SET_WORK_PRIZES:
        return True
    objcategory = RE_CATEGORY.search(strkey)
    return bool(objcategory and RE_WORK_KIND.search(objcategory.group()) and not RE_NOT_THE_WORK.search(objcategory.group()))


def f_pickperson(setlinked, setcredited):
    """The one person of a name, or None: the links of the page first, then the credits."""
    if len(setlinked) == 1:
        return next(iter(setlinked))
    setcandidates = setlinked & setcredited if setlinked else setcredited
    return next(iter(setcandidates)) if len(setcandidates) == 1 else None


def f_sameperiod(lngyear1, lngyear2, lnggap=1):
    return lngyear1 is None or lngyear2 is None or abs(lngyear1 - lngyear2) <= lnggap


def f_ceremonyyears(arrheld, arrpages):
    """{ceremony item: year}, from [(ceremony, year)] of the Wikidata wins, then of the pages.

    A ceremony has a year when three rows or more give one and two thirds of them agree. Wikidata
    decides alone when it can: the pages often write the year of the film. An item that is not one
    ceremony (the award itself, linked by mistake) has its years spread and gets none."""
    dictyears = {}
    for arrpairs in (arrheld, arrpages):
        dictcount = {}
        for strceremony, lngyear in arrpairs:
            if strceremony and lngyear is not None:
                dictcount.setdefault(strceremony, {}).setdefault(lngyear, 0)
                dictcount[strceremony][lngyear] += 1
        for strceremony, dictvotes in dictcount.items():
            lngtotal = sum(dictvotes.values())
            lngyear = max(dictvotes, key=lambda y: (dictvotes[y], y))
            if strceremony not in dictyears and lngtotal >= 3 and dictvotes[lngyear] * 3 >= lngtotal * 2:
                dictyears[strceremony] = lngyear
    return dictyears


def f_winyear(lngyear, strceremony, dictceremony):
    """The year of a win: that of its ceremony when the page gives no year, or one or two years
    before it (the year of the film). Never an earlier year: Wikidata dates some ceremonies by the
    films (Golden Globes of February 1971: 1970), and there the page is right. Further apart, the
    link is as likely wrong as the year, and the page's year stays."""
    lngceremony = dictceremony.get(strceremony)
    if lngceremony is None or (lngyear is not None and not lngyear <= lngceremony <= lngyear + 2):
        return lngyear
    return lngceremony


def f_samewin(lngyear1, lngrelease1, lngyear2, lngrelease2):
    """True when two wins of one award by one person, for two different films, are one win.

    The release years of the films decide where the award years do not. Counting every undated win
    as a repeat removed some 950 wins on 2026-12-31, most of them real: Anthony Hopkins for The
    Remains of the Day (undated, 1993) beside The Silence of the Lambs (1991). An unknown release
    year counts as the same win: a false count is worse than a missing win."""
    if lngyear1 is not None and lngyear2 is not None:
        if lngyear1 == lngyear2:
            return True
        return abs(lngyear1 - lngyear2) <= 2 and (lngrelease1 is None or lngrelease2 is None or lngrelease1 == lngrelease2)
    if lngyear1 is None and lngyear2 is None:
        return lngrelease1 is None or lngrelease2 is None or lngrelease1 == lngrelease2
    lngyear, lngrelease = (lngyear2, lngrelease1) if lngyear1 is None else (lngyear1, lngrelease2)
    return lngrelease is None or lngrelease <= lngyear <= lngrelease + 1


def f_personheld(arrheld, lngyear, lngmovie, lngserie, dictrelease):
    """True when one of the Wikidata wins (year, movie, series) is this one."""
    for lngheldyear, lngheldmovie, lngheldserie in arrheld:
        if lngheldmovie is None and lngheldserie is None:
            if f_sameperiod(lngheldyear, lngyear):
                return True
        elif lngmovie is not None and lngheldmovie == lngmovie:
            return True
        elif lngmovie is not None and lngheldmovie is not None and f_samewin(lngheldyear, dictrelease.get(lngheldmovie), lngyear, dictrelease.get(lngmovie)):
            return True
        elif lngserie is not None and lngheldserie == lngserie and (lngheldyear == lngyear or lngheldyear is None or lngyear is None):
            return True
    return False


def f_addyears(arrentries, blnmany):
    """The (year, ceremony) rows of one winner and one award, from [(lang, year, ceremony)].

    blnmany False (a movie, a person for a movie): one row, dated by the first page that gives a
    year. blnmany True (a series): one row per year, English years alone when English has any."""
    arrentries = sorted(arrentries, key=lambda e: (e[0] != "en", e[1] is None, e[1] or 0, e[2] or ""))
    arrdated = [e for e in arrentries if e[1] is not None]
    if not arrdated:
        return [(None, arrentries[0][2])]
    if not blnmany:
        return [arrdated[0][1:]]
    arrkept = [e for e in arrdated if e[0] == arrdated[0][0]]
    dictyears = {}
    for _, lngyear, strceremony in arrkept:
        dictyears[lngyear] = dictyears.get(lngyear) or strceremony
    return sorted(dictyears.items())


def f_onewinperfilms(setrows, dictrelease):
    """The person wins for movies without the repeats: the page of every film of a win states it
    (f_samewin). The dated ones are kept first, then the lowest movie id, so that two runs give the
    same rows."""
    setkept, dicttaken = set(), {}
    for tuprow in sorted(setrows, key=lambda t: (t[0], t[1], t[2] is None, t[2] or 0, t[4] or 0, t[3] or "")):
        lngperson, lngdict, lngyear, _, lngmovie, _ = tuprow
        if lngmovie is not None:
            arrtaken = dicttaken.setdefault((lngperson, lngdict), [])
            lngrelease = dictrelease.get(lngmovie)
            if any(f_samewin(y, r, lngyear, lngrelease) for y, r in arrtaken):
                continue
            arrtaken.append((lngyear, lngrelease))
        setkept.add(tuprow)
    return setkept


def f_wantedrows(arrresults, dictpersons, dictheld, lngyearmax, dictrelease, dictceremony):
    """The 'wikipedia' rows every link table must hold: {table: set of tuples (f_linkcolumns)}.

    arrresults   dicts ID_ROW, LANG, KIND ('movie' or 'serie'), ID_WORK, RESULT ('won' or
                 'nominated'), ID_DICT (award or nomination id), DICT_NAME (its name), AWARD_YEAR,
                 CEREMONY, RECIPIENTS, CATEGORY and EVIDENCE (as the page writes them)
    dictpersons  {(ID_ROW, name): ID_PERSON}, the names that gave one person
    dictheld     the 'wikidata' rows: {table: {(entity, award): [(year, movie for, serie for)]}}
    dictrelease  {ID_MOVIE: release year}, to tell a repeated win from a second one
    dictceremony {ceremony item: year} (f_ceremonyyears)
    Returns also the counts of what was left out and of the years taken from the ceremony."""
    dictwanted = {t: set() for t in DICT_LINK}
    dictcounts = {"held": 0, "no_person": 0, "names": 0, "names_resolved": 0, "work_awards": 0, "side_prizes": 0, "same_win": 0, "ceremony_years": 0}
    dictworkaward = {}
    dictwins, setpairs = {}, set()
    for r in arrresults:
        if f_issideprize(r["DICT_NAME"], r["CATEGORY"], r["EVIDENCE"]):
            dictcounts["side_prizes"] += 1
            continue
        lngyear = r["AWARD_YEAR"]
        if lngyear is not None and not INT_YEAR_MIN <= lngyear <= lngyearmax:
            lngyear = None
        if r["RESULT"] == "won":
            lngpageyear, lngyear = lngyear, f_winyear(lngyear, r["CEREMONY"], dictceremony)
            dictcounts["ceremony_years"] += lngyear != lngpageyear
        arrnames = f_recipientnames(r["RECIPIENTS"])
        blnmovie = r["KIND"] == "movie"
        if arrnames:
            setpersons = {dictpersons[(r["ID_ROW"], n)] for n in arrnames if (r["ID_ROW"], n) in dictpersons}
            dictcounts["names"] += len(arrnames)
            dictcounts["names_resolved"] += sum((r["ID_ROW"], n) in dictpersons for n in arrnames)
            dictcounts["no_person"] += not setpersons
            arrentities = [("PERSON", p) for p in setpersons]
            if r["DICT_NAME"] not in dictworkaward:
                dictworkaward[r["DICT_NAME"]] = f_isworkaward(r["DICT_NAME"])
            blnforwork = dictworkaward[r["DICT_NAME"]]
            dictcounts["work_awards"] += blnforwork
        else:
            arrentities, blnforwork = [], True
        if blnforwork:
            arrentities.append(("MOVIE" if blnmovie else "SERIE", r["ID_WORK"]))
        for strentity, lngentity in arrentities:
            if r["RESULT"] == "nominated":
                setpairs.add((f"T_WC_T2S_{strentity}_NOMINATION", lngentity, r["ID_DICT"]))
                continue
            lngmovie = r["ID_WORK"] if strentity == "PERSON" and blnmovie else None
            lngserie = r["ID_WORK"] if strentity == "PERSON" and not blnmovie else None
            strkey = (f"T_WC_T2S_{strentity}_AWARD", lngentity, r["ID_DICT"], lngmovie, lngserie, blnmovie)
            dictwins.setdefault(strkey, []).append((r["LANG"], lngyear, r["CEREMONY"]))
    for strtable, lngentity, lngdict in setpairs:
        if (lngentity, lngdict) in dictheld.get(strtable, {}):
            dictcounts["held"] += 1
        else:
            dictwanted[strtable].add((lngentity, lngdict))
    for (strtable, lngentity, lngdict, lngmovie, lngserie, blnmovie), arrentries in dictwins.items():
        arrheld = dictheld.get(strtable, {}).get((lngentity, lngdict), [])
        for lngyear, strceremony in f_addyears(arrentries, not blnmovie):
            if strtable == "T_WC_T2S_MOVIE_AWARD":
                blnheld = bool(arrheld)
            elif strtable == "T_WC_T2S_SERIE_AWARD":
                blnheld = bool(arrheld) and (lngyear is None or any(h[0] is None or h[0] == lngyear for h in arrheld))
            else:
                blnheld = f_personheld(arrheld, lngyear, lngmovie, lngserie, dictrelease)
            if blnheld:
                dictcounts["held"] += 1
                continue
            tuprow = (lngentity, lngdict, lngyear, strceremony)
            if strtable == "T_WC_T2S_PERSON_AWARD":
                tuprow += (lngmovie, lngserie)
            dictwanted[strtable].add(tuprow)
    setkept = f_onewinperfilms(dictwanted["T_WC_T2S_PERSON_AWARD"], dictrelease)
    dictcounts["same_win"] = len(dictwanted["T_WC_T2S_PERSON_AWARD"]) - len(setkept)
    dictwanted["T_WC_T2S_PERSON_AWARD"] = setkept
    return dictwanted, dictcounts


def f_syncplan(setwanted, arrexisting):
    """What to insert and which ID_ROW to delete, from [(ID_ROW, tuple)]. A repeated row goes too."""
    setseen, arrdelete = set(), []
    for lngrow, tuprow in arrexisting:
        if tuprow in setwanted and tuprow not in setseen:
            setseen.add(tuprow)
        else:
            arrdelete.append(lngrow)
    return setwanted - setseen, arrdelete


def f_mergeskipreason(lngpagesread, lngwanted, lngexisting):
    """Why the merge must not write, or ''. The load of the staging table empties it first and
    writes the hashes of the pages last: no hash means a load that is running or was cut."""
    if not lngpagesread:
        return "no page read is recorded for the task 'awards': the staging table is empty or being loaded"
    if lngexisting >= INT_SHRINK_FLOOR and lngwanted * 2 < lngexisting:
        return f"{lngwanted} rows wanted against {lngexisting} already carried: more than half would go, check the staging table"
    return ""


# ---- the database ----------------------------------------------------------------------------

def f_wikipediaawardmissing():
    """The tables and columns this process needs and the live schema lacks, '' when it can run."""
    cursor = cp.connectioncp.cursor()
    try:
        cursor.execute(
            "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
            "AND ((COLUMN_NAME = 'SOURCE' AND TABLE_NAME IN (" + ", ".join(["%s"] * len(DICT_LINK)) + ")) "
            "OR (TABLE_NAME = %s AND COLUMN_NAME = 'ROW_KEY'))", list(DICT_LINK) + [STR_STAGING_TABLE])
        setpresent = {r["TABLE_NAME"] for r in cursor.fetchall()}
    finally:
        cursor.close()
    arrmissing = [f"{t}.SOURCE" for t in DICT_LINK if t not in setpresent]
    if STR_STAGING_TABLE not in setpresent:
        arrmissing.append(STR_STAGING_TABLE)
    return "missing: " + ", ".join(arrmissing) if arrmissing else ""


STR_RESULTS_SQL = """
SELECT w.ID_ROW, w.ID_WIKIDATA, w.LANG, w.ITEM_TYPE AS KIND, w.AWARD_YEAR, w.CEREMONY_ID_WIKIDATA AS CEREMONY, w.RECIPIENTS,
       w.RESULT_CODE AS RESULT, e.{id} AS ID_WORK, d.{dictid} AS ID_DICT, d.{dictname} AS DICT_NAME,
       w.CATEGORY_NAME AS CATEGORY, w.EVIDENCE
FROM T_WC_T2S_WIKIPEDIA_AWARD w
JOIN {dict} d ON d.ID_WIKIDATA = w.AWARD_ID_WIKIDATA AND COALESCE(d.DELETED, 0) = 0
JOIN {table} e ON e.ID_WIKIDATA = w.ID_WIKIDATA AND COALESCE(e.DELETED, 0) = 0
WHERE w.ITEM_TYPE = %s AND w.RESULT_CODE = %s AND COALESCE(w.DELETED, 0) = 0"""


def f_resolvepersons(cursor, arrresults):
    """{(ID_ROW, name): ID_PERSON} for the recipients that give exactly one person."""
    dictnames = {}
    for r in arrresults:
        for n in f_recipientnames(r["RECIPIENTS"]):
            dictnames.setdefault((r["ID_WIKIDATA"], r["LANG"], r["KIND"], r["ID_WORK"], n[:300]), []).append((r["ID_ROW"], n))
    arrkeys = list(dictnames)
    cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_wiki_award_name")
    cursor.execute(
        "CREATE TEMPORARY TABLE tmp_wiki_award_name (NID INT NOT NULL PRIMARY KEY, ID_WIKIDATA VARCHAR(50) NOT NULL, LANG VARCHAR(10) NOT NULL,"
        " KIND VARCHAR(10) NOT NULL, ID_WORK INT NOT NULL, NAME VARCHAR(300) NOT NULL,"
        " KEY K_PAGE (ID_WIKIDATA, LANG, NAME), KEY K_WORK (KIND, ID_WORK, NAME)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
    for i in range(0, len(arrkeys), INT_SQL_CHUNK):
        cursor.executemany("INSERT INTO tmp_wiki_award_name (NID, ID_WIKIDATA, LANG, KIND, ID_WORK, NAME) VALUES (%s, %s, %s, %s, %s, %s)",
                           [(i + j,) + k for j, k in enumerate(arrkeys[i:i + INT_SQL_CHUNK])])
    # Each page and each work is read once, and its links or credits looked up among the names wanted
    # there: a page has some 200 links and ten names, starting from the names read it ten times.
    for strtable, strcolumns in (("tmp_wiki_award_page", "ID_WIKIDATA, LANG"), ("tmp_wiki_award_work", "KIND, ID_WORK")):
        cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS {strtable}")
        cursor.execute(f"CREATE TEMPORARY TABLE {strtable} (PRIMARY KEY ({strcolumns})) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci "
                       f"AS SELECT DISTINCT {strcolumns} FROM tmp_wiki_award_name")
    dictlinked, dictcredited = {}, {}
    cursor.execute(
        "SELECT DISTINCT t.NID, p.ID_PERSON FROM tmp_wiki_award_page g "
        "STRAIGHT_JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = g.ID_WIKIDATA AND l.LANG = g.LANG "
        "STRAIGHT_JOIN tmp_wiki_award_name t ON t.ID_WIKIDATA = g.ID_WIKIDATA AND t.LANG = g.LANG AND t.NAME = l.ANCHOR "
        "STRAIGHT_JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = l.TARGET_ID_WIKIDATA "
        "WHERE COALESCE(l.DELETED, 0) = 0 AND l.TARGET_ID_WIKIDATA LIKE 'Q%' AND COALESCE(p.DELETED, 0) = 0")
    for r in cursor.fetchall():
        dictlinked.setdefault(r["NID"], set()).add(r["ID_PERSON"])
    for strkind, strcredit, strid in (("movie", "T_WC_T2S_PERSON_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_PERSON_SERIE", "ID_SERIE")):
        cursor.execute(
            "SELECT DISTINCT t.NID, p.ID_PERSON FROM tmp_wiki_award_work g "
            f"STRAIGHT_JOIN {strcredit} c ON c.{strid} = g.ID_WORK "
            "STRAIGHT_JOIN T_WC_T2S_PERSON p ON p.ID_PERSON = c.ID_PERSON "
            "STRAIGHT_JOIN tmp_wiki_award_name t ON t.KIND = g.KIND AND t.ID_WORK = g.ID_WORK AND t.NAME = p.PERSON_NAME "
            "WHERE g.KIND = %s AND COALESCE(c.DELETED, 0) = 0 AND COALESCE(p.DELETED, 0) = 0", (strkind,))
        for r in cursor.fetchall():
            dictcredited.setdefault(r["NID"], set()).add(r["ID_PERSON"])
    for strtable in ("tmp_wiki_award_page", "tmp_wiki_award_work"):
        cursor.execute(f"DROP TEMPORARY TABLE {strtable}")
    cursor.execute("DROP TEMPORARY TABLE tmp_wiki_award_name")
    dictpersons = {}
    for lngnid, tupkey in enumerate(arrkeys):
        lngperson = f_pickperson(dictlinked.get(lngnid, set()), dictcredited.get(lngnid, set()))
        if lngperson is not None:
            for tuprow in dictnames[tupkey]:
                dictpersons[tuprow] = lngperson
    return dictpersons


def f_releaseyears(cursor, arrmovies):
    """{ID_MOVIE: release year} of the movies that have one."""
    dictrelease = {}
    for i in range(0, len(arrmovies), INT_SQL_CHUNK):
        arrchunk = arrmovies[i:i + INT_SQL_CHUNK]
        cursor.execute("SELECT ID_MOVIE, RELEASE_YEAR FROM T_WC_T2S_MOVIE WHERE RELEASE_YEAR > 0 AND ID_MOVIE IN ("
                       + ", ".join(["%s"] * len(arrchunk)) + ")", arrchunk)
        dictrelease.update((r["ID_MOVIE"], r["RELEASE_YEAR"]) for r in cursor.fetchall())
    return dictrelease


def f_mergewikipediaawards(blndryrun=False):
    """Bring the 'wikipedia' rows of the six link tables in line with the staging table. Returns the
    counts, with 'skipped' set when nothing was written. Raises on a database error, rolled back."""
    strnow = datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S")
    lngyearmax = int(strnow[:4]) + 1
    cursor = cp.connectioncp.cursor()
    try:
        cursor.execute("SELECT COUNT(*) AS N FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = 'awards'")
        lngpagesread = cursor.fetchone()["N"]
        arrresults = []
        for strkind, strtable, strid in (("movie", "T_WC_T2S_MOVIE", "ID_MOVIE"), ("serie", "T_WC_T2S_SERIE", "ID_SERIE")):
            for strresult, strdict, strdictid in (("won", "T_WC_T2S_AWARD", "ID_AWARD"), ("nominated", "T_WC_T2S_NOMINATION", "ID_NOMINATION")):
                cursor.execute(STR_RESULTS_SQL.format(id=strid, table=strtable, dict=strdict, dictid=strdictid, dictname=strdictid[3:] + "_NAME"), (strkind, strresult))
                arrresults += cursor.fetchall()
        dictheld, dictexisting, arrceremonies = {}, {}, []
        for strtable, (strentity, _, _, _, strdictid, _) in DICT_LINK.items():
            arrcolumns = f_linkcolumns(strtable)
            cursor.execute(f"SELECT ID_ROW, SOURCE, {', '.join(arrcolumns)} FROM {strtable} WHERE COALESCE(DELETED, 0) = 0 ORDER BY ID_ROW")
            dictheld[strtable], dictexisting[strtable] = {}, []
            for r in cursor.fetchall():
                if r["SOURCE"] == STR_SOURCE_WIKIPEDIA:
                    dictexisting[strtable].append((r["ID_ROW"], tuple(r[c] for c in arrcolumns)))
                else:
                    arrceremonies.append((r.get("ID_CEREMONY_WIKIDATA"), r.get("AWARD_YEAR")))
                    dictheld[strtable].setdefault((r[strentity], r[strdictid]), []).append(
                        (r.get("AWARD_YEAR"), r.get("ID_MOVIE_FOR"), r.get("ID_SERIE_FOR")))
        dictpersons = f_resolvepersons(cursor, arrresults)
        setmovies = {r["ID_WORK"] for r in arrresults if r["KIND"] == "movie" and r["RESULT"] == "won"}
        setmovies |= {h[1] for arrheld in dictheld["T_WC_T2S_PERSON_AWARD"].values() for h in arrheld if h[1] is not None}
        dictceremony = f_ceremonyyears(arrceremonies, [(r["CEREMONY"], r["AWARD_YEAR"]) for r in arrresults])
        dictwanted, dictcounts = f_wantedrows(arrresults, dictpersons, dictheld, lngyearmax, f_releaseyears(cursor, sorted(setmovies)), dictceremony)
        dictcounts["results"] = len(arrresults)
        dictcounts["wanted"] = sum(map(len, dictwanted.values()))
        dictcounts["existing"] = sum(map(len, dictexisting.values()))
        dictcounts["tables"] = {t: len(s) for t, s in dictwanted.items()}
        dictcounts["inserted"] = dictcounts["deleted"] = 0
        dictcounts["skipped"] = f_mergeskipreason(lngpagesread, dictcounts["wanted"], dictcounts["existing"])
        if dictcounts["skipped"] or blndryrun:
            return dictcounts
        for strtable in DICT_LINK:
            setinsert, arrdelete = f_syncplan(dictwanted[strtable], dictexisting[strtable])
            arrcolumns = f_linkcolumns(strtable)
            for i in range(0, len(arrdelete), INT_SQL_CHUNK):
                arrchunk = arrdelete[i:i + INT_SQL_CHUNK]
                cursor.execute(f"DELETE FROM {strtable} WHERE SOURCE = '{STR_SOURCE_WIKIPEDIA}' AND ID_ROW IN ("
                               + ", ".join(["%s"] * len(arrchunk)) + ")", arrchunk)
            arrinsert = sorted(setinsert, key=lambda t: tuple((v is None, str(v)) for v in t))
            strinsert = (f"INSERT INTO {strtable} ({', '.join(arrcolumns)}, SOURCE, DELETED, DAT_CREAT, TIM_UPDATED) VALUES ("
                         + ", ".join(["%s"] * len(arrcolumns)) + f", '{STR_SOURCE_WIKIPEDIA}', 0, %s, %s)")
            for i in range(0, len(arrinsert), INT_SQL_CHUNK):
                cursor.executemany(strinsert, [t + (strnow[:10], strnow) for t in arrinsert[i:i + INT_SQL_CHUNK]])
            dictcounts["inserted"] += len(arrinsert)
            dictcounts["deleted"] += len(arrdelete)
            f_rankandcount(cursor, strtable)
        cp.connectioncp.commit()
        return dictcounts
    except Exception:
        cp.connectioncp.rollback()
        raise
    finally:
        cursor.close()


def f_rankandcount(cursor, strtable):
    """DISPLAY_ORDER and the count of the awards that hold a 'wikipedia' row. Processes 44 and 47
    rank and count the Wikidata winners alone, each night; the readers of an award list all its
    winners by DISPLAY_ORDER, so the two sources need one ranking. Same order as theirs."""
    strentity, strentitytable, strsort, strdict, strdictid, strcount = DICT_LINK[strtable]
    strtouched = f"(SELECT DISTINCT {strdictid} FROM {strtable} WHERE SOURCE = '{STR_SOURCE_WIKIPEDIA}')"
    cursor.execute("DROP TEMPORARY TABLE IF EXISTS tmp_wiki_award_rank")
    cursor.execute(
        f"CREATE TEMPORARY TABLE tmp_wiki_award_rank (PRIMARY KEY ({strdictid}, {strentity})) AS "
        f"SELECT x.{strdictid}, x.{strentity}, CAST(ROW_NUMBER() OVER (PARTITION BY x.{strdictid} ORDER BY e.{strsort} DESC, x.{strentity} ASC) AS SIGNED) AS RK "
        f"FROM (SELECT DISTINCT l.{strdictid}, l.{strentity} FROM {strtable} l JOIN {strtouched} t ON t.{strdictid} = l.{strdictid} "
        "WHERE COALESCE(l.DELETED, 0) = 0) x "
        f"JOIN {strentitytable} e ON e.{strentity} = x.{strentity}")
    cursor.execute(f"UPDATE {strtable} l JOIN tmp_wiki_award_rank r ON r.{strdictid} = l.{strdictid} AND r.{strentity} = l.{strentity} "
                   "SET l.DISPLAY_ORDER = r.RK WHERE NOT (l.DISPLAY_ORDER <=> r.RK)")
    cursor.execute(f"UPDATE {strdict} d JOIN (SELECT {strdictid}, COUNT(*) AS N FROM tmp_wiki_award_rank GROUP BY {strdictid}) c "
                   f"ON c.{strdictid} = d.{strdictid} SET d.{strcount} = c.N WHERE NOT (d.{strcount} <=> c.N)")
    cursor.execute("DROP TEMPORARY TABLE tmp_wiki_award_rank")
