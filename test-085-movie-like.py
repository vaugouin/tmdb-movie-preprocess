"""Offline checks of the "movies like X" ranking (Process 87, TMDB-MOVIE-PREPROCESS-085).

No database: a small synthetic pool where the expected order is known by construction.
Run: python test-085-movie-like.py
"""

import math
import time

import numpy as np

from tmdb_preprocess_movie_like import f_movielikecompute

intfailures = 0


def check(blnok, strlabel):
    global intfailures
    print(("OK   " if blnok else "FAIL ") + strlabel)
    if not blnok:
        intfailures += 1


# Pool of 100 films. Topic 900 ("bold") sits on 5 films, the 5 % cap (weighted, but common
# in the pool); 901 ("death") on 60 films, above the 5 % cap, so it must be ignored.
# A candidate needs 3 shared topics.
# Film 1 (the source) holds dreams (10), heist (11), subconscious (12), bold (900), death (901).
dictmovietopics = {i: set() for i in range(1, 101)}
dictmovietopics[1] = {10, 11, 12, 900, 901}
dictmovietopics[2] = {10, 11, 12}          # shares three rare topics: must rank first
dictmovietopics[3] = {10, 11, 900}         # shares three, one of them less rare
dictmovietopics[4] = {900, 901}            # shares bold + death only: death is skipped, so 1 shared: out
dictmovietopics[5] = {12}                  # one shared topic: out
dictmovietopics[6] = {10, 11, 12, 900} | set(range(200, 280))   # many topics: normalisation pulls it down
dictmovietopics[7] = {10, 11, 12}          # sequel of 1 (same saga)
for i in range(8, 9):
    dictmovietopics[i] |= {900}
for i in range(20, 80):
    dictmovietopics[i] |= {901}
for t in range(200, 280):                  # give the 80 filler topics a second holder so they are weighted
    dictmovietopics[90] |= {t}

lstrows, dictstats = f_movielikecompute(dictmovietopics, {1, 2, 999}, {1: {7000}, 7: {7000}})
lstsource1 = [r for r in lstrows if r[0] == 1]
lstorder = [r[1] for r in lstsource1]

check(lstorder[:1] == [2], f"film 2 (three rare topics shared) ranks first: {lstorder}")
check(1 not in lstorder, "a film is never like itself")
check(4 not in lstorder, "the broad topic 901 is skipped, so film 4 shares one topic and is out")
check(5 not in lstorder, "one shared topic is not enough")
check(lstorder.index(3) < lstorder.index(6), "the normalisation ranks film 3 above film 6 and its 80 topics")
check(dictstats["topics_skipped_broad"] == 1, f"one topic above the 5 % cap: {dictstats['topics_skipped_broad']}")
row7 = next(r for r in lstsource1 if r[1] == 7)
check(row7[6] == 1, "film 7 shares the saga: IS_SAME_COLLECTION = 1")
check(all(r[6] == 0 for r in lstsource1 if r[1] != 7), "no other film is flagged as same saga")
row2 = lstsource1[0]
check(row2[4] == 3 and row2[5].count(",") == 2, f"film 2: 3 shared topics, 3 top topic ids: {row2}")
check(set(int(t) for t in row2[5].split(",")) == {10, 11, 12}, "the top topics of film 2 are dreams, heist, subconscious")
check([r[7] for r in lstsource1] == list(range(1, len(lstsource1) + 1)), "DISPLAY_ORDER runs 1..n")
check(all(r[0] != 999 for r in lstrows), "a source outside the pool is ignored")
check(all(r[2] > 0 for r in lstrows), "SCORE is positive")

# Two shared topics are not enough, three are.
dictmin = {i: set() for i in range(1, 101)}
dictmin[1] = {1, 2, 3}
dictmin[2] = {1, 2}
dictmin[3] = {1, 2, 3}
dictmin[4] = {1, 2, 3}
dictmin[5] = {1, 3}
lstmin, _ = f_movielikecompute(dictmin, {1})
check([r[1] for r in lstmin][:2] == [3, 4], f"three shared topics come first: {lstmin}")
check(sorted(r[1] for r in lstmin[2:]) == [2, 5],
      f"two shared topics fill the list below them: {lstmin}")
check(all(r[4] == 2 for r in lstmin[2:]) and [r[7] for r in lstmin] == [1, 2, 3, 4],
      "back-fill rows carry SHARED_TOPIC_COUNT 2 and rank after tier 1")
lstmin, _ = f_movielikecompute(dictmin, {1}, inttopn=2)
check([r[1] for r in lstmin] == [3, 4], f"no back-fill when tier 1 fills the list: {lstmin}")
# A back-fill film never passes a tier-1 film, even with a higher score.
dictbf = {i: set() for i in range(1, 201)}
dictbf[1] = {1, 2, 3, 4, 5}
dictbf[2] = {1, 2, 3} | set(range(100, 150))      # 3 shared, many topics: low score
dictbf[3] = {4, 5}                                # 2 shared, rare: high score
dictbf[4] = {4, 5}
for t in range(100, 150):
    dictbf[5] |= {t}
lstbf, _ = f_movielikecompute(dictbf, {1})
check([r[1] for r in lstbf][0] == 2 and lstbf[1][2] > lstbf[0][2],
      f"tier 1 stays first even when a back-fill film scores higher: {lstbf}")

# Place topics weigh half.
dictpl = {i: set() for i in range(1, 101)}
dictpl[1] = {1, 2, 3, 50, 51}
dictpl[2] = {1, 2, 3}          # three subjects
dictpl[3] = {1, 50, 51}        # one subject, two places
lstpl, _ = f_movielikecompute(dictpl, {1})
lstpl2, _ = f_movielikecompute(dictpl, {1}, setplacetopics={50, 51})
dblfull = next(r[3] for r in lstpl if r[1] == 3)
dblhalf = next(r[3] for r in lstpl2 if r[1] == 3)
dblexpected = math.log(100 / 3) + math.log(50)          # topic 1, then the two places at half
check(abs(dblfull - (math.log(100 / 3) + 2 * math.log(50))) < 1e-4 and abs(dblhalf - dblexpected) < 1e-4,
      f"place topics weigh half: raw {dblfull:.3f} -> {dblhalf:.3f}")
check(lstpl[0][2] == lstpl[1][2] and lstpl2[0][1] == 2 and lstpl2[0][2] > lstpl2[1][2],
      f"two places tie with two subjects at full weight, fall behind at half: {lstpl} / {lstpl2}")

# Topic factors: 0 drops a topic, 0.5 halves it, and the factor map wins over setplacetopics.
lstfa, dictfa = f_movielikecompute(dictpl, {1}, dicttopicfactor={50: 0.0, 51: 0.0})
check(all(r[1] != 3 for r in lstfa) and dictfa["dropped"] == 2 and dictfa["reduced"] == 0,
      f"dropped topics link nothing: film 3 keeps one subject only: {lstfa} {dictfa}")
lstfb, dictfb = f_movielikecompute(dictpl, {1}, dicttopicfactor={50: 0.5, 51: 0.5})
check(lstfb == lstpl2 and dictfb["reduced"] == 2, "factor 0.5 gives the same rows as setplacetopics")
lstfc, _ = f_movielikecompute(dictpl, {1}, setplacetopics={50, 51}, dicttopicfactor={50: 1.0, 51: 1.0})
check(lstfc == lstpl, "the factor map takes precedence over setplacetopics")

# The fourth root: a candidate with few topics no longer beats one that shares more weight.
dictnorm = {i: set() for i in range(1, 201)}
dictnorm[1] = set(range(1, 11))
dictnorm[2] = {1, 2, 3}                    # 3 shared topics, nothing else
dictnorm[3] = set(range(1, 9)) | set(range(100, 120))   # 8 shared topics among 28
for t in range(100, 120):
    dictnorm[4] |= {t}
lstnorm, _ = f_movielikecompute(dictnorm, {1})
check([r[1] for r in lstnorm][:2] == [3, 2], f"8 shared topics among 28 rank above 3 among 3: {lstnorm}")

lstrowsagain, _ = f_movielikecompute(dictmovietopics, {1, 2, 999}, {1: {7000}, 7: {7000}})
check(lstrowsagain == lstrows, "two runs give the same rows")

# Top N cut, with a fixed tie order.
dicttie = {i: {1, 2, 3} for i in range(1, 80)}
dicttie.update({i: set() for i in range(80, 2000)})
lstrows, _ = f_movielikecompute(dicttie, {1}, inttopn=50)
check(len(lstrows) == 50 and [r[1] for r in lstrows] == list(range(2, 52)),
      "50 rows kept; equal scores ordered by ID_MOVIE")

# Size check: a pool shaped like production (60,000 films, 40,000 sources, ~30 topics each).
rng = np.random.default_rng(85)
intpool, inttopics = 60000, 40000
arrpop = rng.zipf(1.3, size=inttopics * 3) % inttopics
dictbig = {i: set(int(t) for t in rng.choice(arrpop, size=30)) for i in range(intpool)}
dbltstart = time.time()
lstrows, dictstats = f_movielikecompute(dictbig, set(range(40000)))
dblseconds = time.time() - dbltstart
print(f"INFO synthetic production size: {dictstats}, {dblseconds:.0f} s")
check(dictstats["rows"] <= 40000 * 50, "never more than 50 rows per source")

print("ALL OK" if intfailures == 0 else f"{intfailures} FAILURE(S)")
raise SystemExit(1 if intfailures else 0)
