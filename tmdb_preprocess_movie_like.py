"""Process 87, T2S_MOVIE_LIKE (TMDB-MOVIE-PREPROCESS-085): "movies like X", precomputed.

For each well-known film, the 50 films most like it, from the T2S topics the two share,
each topic weighted by its rarity. The API then answers "movies like X" with one indexed
read and applies the quality filter of the question ("good") itself.

Why precomputed: TMDb's similar and recommended lists (Processes 36 and 37) are weak for a
film like Inception, and the same topic overlap computed per question took 0.32 s for
Inception alone on 2026-12-17 (31 topics, 9,745 postings), a cost that grows with the size
of the topics' posting lists.

The choices below, and why (Philippe, 2026-12-17 and 2026-12-19):

- Source films need 10,000 IMDb votes, candidates 5,000, so a lesser-known film can surface
  next to a famous one. A film under the source threshold gets no row; the API falls back
  to TMDb's lists for it.
- A topic weighs LN(pool size / films of the pool holding it), counted among the candidate
  pool, NOT the whole catalogue. Mood keywords ("bold", "awestruck", "powerful") are rare
  in the 620,000-film catalogue but sit almost only on well-known films: weighted over the
  catalogue, as in the 2026-12-17 measure, they pulled How to Train Your Dragon 3, The
  Godfather, The Wizard of Oz and Wicked next to Inception. Weighted over the pool they
  fall. Do not switch the denominator back to the catalogue.
- Topics held by more than 5 % of the pool are skipped: they say nothing about likeness,
  and they are the long posting lists that make the computation expensive.
- SCORE = sum of the weights of the shared topics / (weight sum of the candidate) ^ 0.25:
  a film with 80 topics would otherwise match everything. The source's own weight sum is
  left out: it is the same for every candidate of one source, so it never changes the
  order. The first run (2026-12-19) divided by SQRT(weight sum of A x weight sum of B):
  that favoured films with very few topics, Brainstorm (2 shared topics, raw 12) ranked
  first for Inception ahead of The Matrix (raw 45.6). Do not go back to the square root.
  TOPIC_SCORE keeps the raw sum, to compare the two orders on the evaluation questions.
- At least 3 shared topics come first: with 2, two rare words in common were enough to
  rank a film that has nothing else to do with the source. When a source has fewer than
  50 such films, films sharing 2 topics fill the list BELOW all of them, whatever their
  score. Without that back-fill, on 2026-12-22, 4,500 of the 13,262 source films got no
  list at all and Parasite got 5 films. SHARED_TOPIC_COUNT tells the two tiers apart.
- Place topics (keywords classified "location": "paris, france", "los angeles,
  california") weigh half: a setting is not what a film is about, and at full weight they
  filled the tail of Inception's list (Taken, The Spy Who Dumped Me) and Amelie's.
- Family ties (keywords classified "relationship": family, father daughter relationship,
  sibling relationship) and a short list of plot devices (TUPPLOTDEVICES: kidnapping, car
  accident, rescue, mission, death, airplane) also weigh half. They are rare (kidnapping,
  the most common, is on 1.9 % of the pool on 2026-12-23), so their rarity weight is high,
  yet they say little about what a film is: they brought Boxing Helena, Nancy Drew and
  Jurassic Park III next to Inception, Mortal World next to Parasite, Armageddon and The
  Little Mermaid next to Amelie. A tighter share cap does not catch them: at 2 % kidnapping
  and family still pass, at 1 % magic, anime and romance go too, and they make Spirited
  Away's list good. Hence a rule by kind, not by frequency.
- Production facts (keywords classified "production_meta": based on true story, remake,
  based on comic, aftercreditsstinger) are dropped: they describe how a film was made, not
  what it is about.
- TMDb's recommendations stay out of the score: they are the API's fallback, not an input.
- IS_SAME_COLLECTION flags a sequel or prequel (collections with COLLECTION_SOURCE =
  'collection' only, the TMDb sagas; curated lists such as Criterion are not sagas), so the
  API leaves them out unless the question asks for the saga.

The computation runs in memory with numpy (one bincount over the candidate pool per source
film) instead of SQL: set-based SQL would cost about 0.3 s per film, hours for the pool.
"""

import math
import time
from datetime import datetime

import numpy as np
import pymysql.cursors

LNGSOURCEMINVOTES = 10000
LNGCANDIDATEMINVOTES = 5000
DBLTOPICMAXSHARE = 0.05
INTMINSHAREDTOPICS = 3
INTBACKFILLSHAREDTOPICS = 2
DBLPLACEWEIGHT = 0.5
# Topic weight factor by keyword category (T_WC_TMDB_KEYWORD.CLASSIFIER_CATEGORY); 0 drops it.
DICTCATEGORYFACTOR = {"location": DBLPLACEWEIGHT, "relationship": 0.5, "production_meta": 0.0}
DBLPLOTDEVICEWEIGHT = 0.5
TUPPLOTDEVICES = ("kidnapping", "car accident", "rescue", "mission", "death", "airplane")
DBLCANDIDATENORMEXP = 0.25
INTTOPN = 50
INTTOPTOPICS = 3
INTINSERTBATCH = 5000

STRTABLE = "T_WC_T2S_MOVIE_LIKE"

# The table is defined here, not by a migration: the first swap creates it, and every run
# rebuilds it whole, so its structure always matches the code that fills it.
STRDDL = """
CREATE TABLE {table} (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) NOT NULL COMMENT 'The film asked about (10,000 IMDb votes or more)',
  `ID_MOVIE_LIKE` int(11) NOT NULL COMMENT 'A film like it (5,000 IMDb votes or more)',
  `SCORE` double NOT NULL COMMENT 'Shared topic weights / (weight sum of the candidate) ^ 0.25; order of the answer',
  `TOPIC_SCORE` double NOT NULL COMMENT 'Raw sum of the weights of the shared topics',
  `SHARED_TOPIC_COUNT` smallint(6) NOT NULL COMMENT '3 or more first; 2 only to fill the list below them',
  `TOP_TOPIC_IDS` varchar(100) DEFAULT NULL COMMENT 'ID_TOPIC of the 3 shared topics that weigh most, comma separated',
  `IS_SAME_COLLECTION` tinyint(4) NOT NULL DEFAULT 0 COMMENT '1: same TMDb saga (sequel, prequel)',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL COMMENT 'Rank 1 to 50: films sharing 3 topics or more by SCORE, then those sharing 2 by SCORE',
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UK_MOVIE_LIKE` (`ID_MOVIE`,`ID_MOVIE_LIKE`),
  KEY `ID_MOVIE_LIKE` (`ID_MOVIE_LIKE`),
  KEY `DISPLAY_ORDER` (`DISPLAY_ORDER`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


def f_movielikecompute(dictmovietopics, setsource, dictmoviecollections=None,
                       setplacetopics=None, dicttopicfactor=None, dbltopicmaxshare=DBLTOPICMAXSHARE,
                       intminshared=INTMINSHAREDTOPICS, intbackfill=INTBACKFILLSHAREDTOPICS,
                       dblplaceweight=DBLPLACEWEIGHT, dblnormexp=DBLCANDIDATENORMEXP, inttopn=INTTOPN, inttoptopics=INTTOPTOPICS):
    """Rank, for each source film, the candidate films that share the most weight of topics.

    dictmovietopics: ID_MOVIE -> set of ID_TOPIC, for every film of the candidate pool.
    setsource: the ID_MOVIE that get a ranking (a subset of the pool).
    dictmoviecollections: ID_MOVIE -> set of saga ids, for IS_SAME_COLLECTION.
    setplacetopics: ID_TOPIC of the place topics, weighted dblplaceweight times their rarity.
    dicttopicfactor: ID_TOPIC -> factor applied to the rarity weight (0 drops the topic);
    it takes precedence over setplacetopics for a topic found in both.
    Returns (rows, stats); a row is (ID_MOVIE, ID_MOVIE_LIKE, SCORE, TOPIC_SCORE,
    SHARED_TOPIC_COUNT, TOP_TOPIC_IDS, IS_SAME_COLLECTION, DISPLAY_ORDER).
    """
    dictmoviecollections = dictmoviecollections or {}
    setplacetopics = setplacetopics or set()
    dictfactor = {t: dblplaceweight for t in setplacetopics}
    dictfactor.update(dicttopicfactor or {})
    lstmovies = sorted(dictmovietopics)
    lngpool = len(lstmovies)
    dictindex = {lngid: i for i, lngid in enumerate(lstmovies)}

    dicttopicmovies = {}
    for lngid in lstmovies:
        for lngtopic in dictmovietopics[lngid]:
            dicttopicmovies.setdefault(lngtopic, []).append(dictindex[lngid])

    # Weight of each topic, counted over the pool. A topic held by one film links no pair.
    dbltopiccap = dbltopicmaxshare * lngpool
    dictweight = {}
    dictposting = {}
    lngskippedbroad = 0
    lngdropped = 0
    lnghalved = 0
    for lngtopic, lstidx in dicttopicmovies.items():
        lngcount = len(lstidx)
        if lngcount > dbltopiccap:
            lngskippedbroad += 1
            continue
        if lngcount < 2:
            continue
        dblfactor = dictfactor.get(lngtopic, 1.0)
        if dblfactor <= 0:
            lngdropped += 1
            continue
        if dblfactor < 1:
            lnghalved += 1
        dictweight[lngtopic] = math.log(lngpool / lngcount) * dblfactor
        dictposting[lngtopic] = np.asarray(lstidx, dtype=np.int32)

    arrweightsum = np.zeros(lngpool, dtype=np.float64)
    dictkepttopics = {}
    for lngid in lstmovies:
        setkept = {t for t in dictmovietopics[lngid] if t in dictweight}
        dictkepttopics[lngid] = setkept
        arrweightsum[dictindex[lngid]] = sum(dictweight[t] for t in setkept)

    lstrows = []
    lngsourcesranked = 0
    lngrowsbackfill = 0
    for lngid in sorted(setsource):
        if lngid not in dictindex:
            continue
        setkept = dictkepttopics[lngid]
        if len(setkept) < intbackfill:
            continue
        lsttopics = sorted(setkept)
        lstpostings = [dictposting[t] for t in lsttopics]
        arrlens = np.fromiter((len(a) for a in lstpostings), dtype=np.int64, count=len(lstpostings))
        arridx = np.concatenate(lstpostings)
        arrw = np.repeat(np.fromiter((dictweight[t] for t in lsttopics), dtype=np.float64,
                                     count=len(lsttopics)), arrlens)
        arrraw = np.bincount(arridx, weights=arrw, minlength=lngpool)
        arrcount = np.bincount(arridx, minlength=lngpool)
        intself = dictindex[lngid]
        arrcount[intself] = 0
        # Tier 1: intminshared topics or more. Tier 2 (back-fill): intbackfill topics, only
        # for the places tier 1 leaves free, and always ranked below tier 1.
        lstcand = []
        lstscore = []
        intfree = inttopn
        for arrtier in (np.nonzero(arrcount >= intminshared)[0],
                        np.nonzero((arrcount >= intbackfill) & (arrcount < intminshared))[0]):
            if intfree <= 0 or arrtier.size == 0:
                continue
            arrtierscore = arrraw[arrtier] / np.power(arrweightsum[arrtier], dblnormexp)
            if arrtier.size > intfree:
                arrtop = np.argpartition(-arrtierscore, intfree - 1)[:intfree]
                arrtier = arrtier[arrtop]
                arrtierscore = arrtierscore[arrtop]
            lstcand.append(arrtier)
            lstscore.append(arrtierscore)
            intfree -= arrtier.size
        if not lstcand:
            continue
        arrcand = np.concatenate(lstcand)
        arrscore = np.concatenate(lstscore)
        arrtier1 = arrcount[arrcand] >= intminshared
        # Tier 1 first, then highest score; ties by ID_MOVIE so that two runs give the same order.
        arrcandid = np.asarray([lstmovies[i] for i in arrcand], dtype=np.int64)
        arrorder = np.lexsort((arrcandid, -arrscore, ~arrtier1))
        lngrowsbackfill += int(np.count_nonzero(~arrtier1))
        setcollections = dictmoviecollections.get(lngid, set())
        lngsourcesranked += 1
        for intrank, intpos in enumerate(arrorder, start=1):
            intcand = int(arrcand[intpos])
            lngcandid = lstmovies[intcand]
            setshared = setkept & dictkepttopics[lngcandid]
            lsttop = sorted(setshared, key=lambda t: (-dictweight[t], t))[:inttoptopics]
            lstrows.append((
                lngid,
                lngcandid,
                round(float(arrscore[intpos]), 6),
                round(float(arrraw[intcand]), 6),
                len(setshared),
                ",".join(str(t) for t in lsttop),
                1 if setcollections & dictmoviecollections.get(lngcandid, set()) else 0,
                intrank,
            ))

    dictstats = {
        "pool": lngpool,
        "sources": len(setsource),
        "sources_ranked": lngsourcesranked,
        "topics": len(dicttopicmovies),
        "topics_weighted": len(dictweight),
        "topics_skipped_broad": lngskippedbroad,
        "dropped": lngdropped,
        "reduced": lnghalved,
        "rows": len(lstrows),
        "backfill": lngrowsbackfill,
    }
    return lstrows, dictstats


def f_movielikeload(conn):
    """Read the pool, its topics and its sagas. Streams the rows: the topic links of the
    pool are about two million, too many for a dictionary cursor's fetchall()."""
    dictmovietopics = {}
    setsource = set()
    with conn.cursor(pymysql.cursors.SSCursor) as curstream:
        curstream.execute(
            "SELECT ID_MOVIE, IMDB_VOTES FROM T_WC_T2S_MOVIE "
            "WHERE IMDB_VOTES >= %s AND COALESCE(DELETED, 0) = 0 AND COALESCE(ADULT, 0) = 0",
            (LNGCANDIDATEMINVOTES,))
        for lngid, lngvotes in curstream:
            dictmovietopics[lngid] = set()
            if lngvotes >= LNGSOURCEMINVOTES:
                setsource.add(lngid)
    with conn.cursor(pymysql.cursors.SSCursor) as curstream:
        # Both topic sources (tmdb keywords, screenplay themes) count; a topic given by
        # both counts once, hence the set.
        curstream.execute(
            "SELECT mt.ID_MOVIE, mt.ID_TOPIC FROM T_WC_T2S_MOVIE_TOPIC mt "
            "JOIN T_WC_T2S_MOVIE m ON m.ID_MOVIE = mt.ID_MOVIE AND m.IMDB_VOTES >= %s "
            "AND COALESCE(m.DELETED, 0) = 0 AND COALESCE(m.ADULT, 0) = 0 "
            "JOIN T_WC_T2S_TOPIC t ON t.ID_TOPIC = mt.ID_TOPIC AND COALESCE(t.DELETED, 0) = 0 "
            "WHERE COALESCE(mt.DELETED, 0) = 0",
            (LNGCANDIDATEMINVOTES,))
        for lngid, lngtopic in curstream:
            if lngid in dictmovietopics:
                dictmovietopics[lngid].add(lngtopic)
    dictmoviecollections = {}
    with conn.cursor(pymysql.cursors.SSCursor) as curstream:
        curstream.execute(
            "SELECT mc.ID_MOVIE, mc.ID_T2S_COLLECTION FROM T_WC_T2S_MOVIE_COLLECTION mc "
            "JOIN T_WC_T2S_COLLECTION c ON c.ID_T2S_COLLECTION = mc.ID_T2S_COLLECTION "
            "AND c.COLLECTION_SOURCE = 'collection' AND COALESCE(c.DELETED, 0) = 0 "
            "WHERE COALESCE(mc.DELETED, 0) = 0")
        for lngid, lngcollection in curstream:
            if lngid in dictmovietopics:
                dictmoviecollections.setdefault(lngid, set()).add(lngcollection)
    # Weight factor per topic: by keyword category, and the plot devices by name (any topic
    # source). A category factor wins over the plot-device one, so a dropped topic stays out.
    dicttopicfactor = {}
    strcategories = ", ".join(["%s"] * len(DICTCATEGORYFACTOR))
    strdevices = ", ".join(["%s"] * len(TUPPLOTDEVICES))
    with conn.cursor(pymysql.cursors.SSCursor) as curstream:
        curstream.execute(
            "SELECT t.ID_TOPIC, k.CLASSIFIER_CATEGORY FROM T_WC_T2S_TOPIC t "
            "LEFT JOIN T_WC_TMDB_KEYWORD k ON t.TOPIC_SOURCE = 'keyword' AND k.ID_KEYWORD = t.ID_RECORD "
            f"AND k.CLASSIFIER_CATEGORY IN ({strcategories}) "
            f"WHERE COALESCE(t.DELETED, 0) = 0 AND (k.ID_KEYWORD IS NOT NULL OR t.TOPIC_NAME IN ({strdevices}))",
            tuple(DICTCATEGORYFACTOR) + TUPPLOTDEVICES)
        for lngtopic, strcategory in curstream:
            dicttopicfactor[lngtopic] = DICTCATEGORYFACTOR.get(strcategory, DBLPLOTDEVICEWEIGHT)
    return dictmovietopics, setsource, dictmoviecollections, dicttopicfactor


def f_movielikebuild(conn, paris_tz):
    """Process 87: compute, write T_WC_T2S_MOVIE_LIKE_BUILD, swap it into place.
    Returns the stats dictionary (with the durations of each step)."""
    dbltstart = time.time()
    dictmovietopics, setsource, dictmoviecollections, dicttopicfactor = f_movielikeload(conn)
    dblload = time.time() - dbltstart
    print(f"T2S_MOVIE_LIKE: pool {len(dictmovietopics)} films ({LNGCANDIDATEMINVOTES}+ votes), "
          f"{len(setsource)} source films ({LNGSOURCEMINVOTES}+ votes), loaded in {dblload:.1f} s")

    dbltstart = time.time()
    lstrows, dictstats = f_movielikecompute(dictmovietopics, setsource, dictmoviecollections,
                                            dicttopicfactor=dicttopicfactor)
    dictstats["seconds_load"] = round(dblload, 1)
    dictstats["seconds_compute"] = round(time.time() - dbltstart, 1)
    print(f"T2S_MOVIE_LIKE: {dictstats}")

    dbltstart = time.time()
    strbuild = STRTABLE + "_BUILD"
    strold = STRTABLE + "_OLD"
    strnow = datetime.now(paris_tz)
    strtoday = strnow.strftime("%Y-%m-%d")
    strtime = strnow.strftime("%Y-%m-%d %H:%M:%S")
    strinsert = (
        f"INSERT INTO {strbuild} (ID_MOVIE, ID_MOVIE_LIKE, SCORE, TOPIC_SCORE, SHARED_TOPIC_COUNT, "
        "TOP_TOPIC_IDS, IS_SAME_COLLECTION, DISPLAY_ORDER, DAT_CREAT, TIM_UPDATED) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)")
    with conn.cursor() as curwrite:
        curwrite.execute(f"DROP TABLE IF EXISTS {strbuild}")
        curwrite.execute(STRDDL.format(table=strbuild))
        conn.commit()
        for lngstart in range(0, len(lstrows), INTINSERTBATCH):
            lstbatch = [row + (strtoday, strtime) for row in lstrows[lngstart:lngstart + INTINSERTBATCH]]
            curwrite.executemany(strinsert, lstbatch)
            conn.commit()
        curwrite.execute(f"SELECT COUNT(*) AS n FROM {strbuild}")
        row = curwrite.fetchone()
        lngwritten = row["n"] if isinstance(row, dict) else row[0]
        if lngwritten != len(lstrows):
            raise RuntimeError(f"{strbuild} holds {lngwritten} rows, {len(lstrows)} computed: no swap")
        curwrite.execute(f"SHOW TABLES LIKE '{STRTABLE}'")
        if curwrite.fetchone() is None:
            curwrite.execute(f"RENAME TABLE {strbuild} TO {STRTABLE}")
        else:
            curwrite.execute(f"DROP TABLE IF EXISTS {strold}")
            curwrite.execute(f"RENAME TABLE {STRTABLE} TO {strold}, {strbuild} TO {STRTABLE}")
            curwrite.execute(f"DROP TABLE IF EXISTS {strold}")
        conn.commit()
    dictstats["seconds_write"] = round(time.time() - dbltstart, 1)
    print(f"T2S_MOVIE_LIKE: {lngwritten} rows written and swapped in {dictstats['seconds_write']} s")
    return dictstats
