# tmdb-movie-preprocess

ETL pipeline that transforms raw TMDb/IMDb/Wikidata source tables into pre-processed `T2S_*` (Text-to-Search) tables optimised for downstream search and recommendation features.

---

## Overview

The script iterates over a dictionary of process indices (`arrprocessscope`). Each entry maps an integer key (`intindex`) to a description string. Processes are executed in dictionary order.

```python
arrprocessscope = {1: '...', 4: '...', 42: '...', ...}
for intindex, strdesc in arrprocessscope.items():
    ...
```

**Scope selection (`TMDB_PREPROCESS_SCOPE`).** The active scope is chosen by an environment variable so the network-bound Wikidata linkers can run on their **own schedule** decoupled from the main DB ETL:
- `main` (default, or unset) — the full DB ETL **excluding** the decoupled linkers (Process 60, Process 63).
- `wikidata-topics` — **only** Process 60 (link keywords/topics to Wikidata).
- `wikidata-companies` — **only** Process 63 (link companies to Wikidata) — **pilot**.
- `wikidata-all` (alias `wikidata`) — **all** Wikidata linkers run **sequentially in one container** (Process 60 → 63 → future network/genre/character). This is the scope to **schedule**: one process means one Wikimedia request stream, so the linkers never contend for the rate limit. The `wikidata-topics` / `wikidata-companies` scopes remain for targeted single-linker / debug runs.
- `locations` (alias `location`): **only** Process 72 (rebuild `T_WC_T2S_LOCATION` and its association tables `T_WC_T2S_MOVIE_LOCATION`, `T_WC_T2S_SERIE_LOCATION` and, once `doc/sql/migration-062-episode-location.sql` is applied, `T_WC_T2S_EPISODE_LOCATION` with `EPISODE_COUNT` (TMDB-MOVIE-PREPROCESS-062, 1.1.8; without the migration the pass skips episodes and says so), from the Wikidata V2 statements `P840` / `P915`, plus the `T_WC_T2S_LOCATION_CLASS` cone table that `LOCATION_TYPE` is derived from). Once `doc/sql/migration-075-location-coordinates.sql` is applied, step 4d also writes `LATITUDE` / `LONGITUDE` from Wikidata `P625` (`T_WC_WIKIDATA_COORDINATE_VALUE`, Earth globe only, one statement per place: preferred rank first, then the lowest `ID_STATEMENT`, deprecated excluded); without the migration the step is skipped and the log says so (TMDB-MOVIE-PREPROCESS-075, 1.1.59). One-off fill of the served rows: `doc/sql/backfill-075-location-coordinates.sql`. Once `doc/sql/migration-llm-tasks-015-link-source.sql` is applied, step 3c-bis adds to `T_WC_T2S_MOVIE_LOCATION` the main settings Claude read in the IMSDb screenplays (`T_WC_IMSDB_SCRIPT_PLACE`, scope `main`, place already in `T_WC_T2S_LOCATION`), as narrative places with `SOURCE = 'screenplay'`, where Wikidata does not already give that place (326 links, 74 movies getting their first narrative place, on the dry run of 2026-12-12); without the migration the step is skipped and the log says so, and a failure of this one INSERT is logged without costing the rebuild (LLM-TASKS-015, 1.1.118). Wrapper: `tmdb-movie-preprocess-locations.sh`. **`ID_LOCATION` is stable across rebuilds** (fixed 2026-09-13): a known place keeps its id and `DAT_CREAT`, a place that left the perimeter stays as a `DELETED = 1` row so its id is never reused, a new place gets an id above `MAX(ID_LOCATION)` of the served table; consumers must filter `DELETED = 0`. Recette: `doc/sql/test-014-location-id-stability.sql`, run before and after a pass. **Does not fill the image columns** — those belong to Process 71, so chain `wikipedia-main-image` after the first pass or `WIKIPEDIA_MAIN_IMAGE_URL` stays NULL, which reads as "no image" when it is in fact "no pass".
- `source-works` (aliases `source-work`, `based-on`) — **only** Process 73 (TMDB-MOVIE-PREPROCESS-055): rebuild `T_WC_T2S_SOURCE_WORK` and its two link tables `T_WC_T2S_MOVIE_SOURCE_WORK` / `T_WC_T2S_SERIE_SOURCE_WORK` from the Wikidata V2 statements `P144` (based on), plus the `T_WC_T2S_SOURCE_WORK_CLASS` cone table that `SOURCE_WORK_TYPE` / `SOURCE_WORK_FORM` are derived from. Wrapper: `tmdb-movie-preprocess-source-works.sh`. Prerequisite once: `doc/sql/migration-t2s-source-work.sql`. **The shape (method A, 2026-10-09)**: the work studied is carried by the link table (movie or series), the source is always a `SOURCE_WORK` row, whatever its kind, and points to its T2S sheet by `ID_MOVIE` / `ID_SERIE` when it is itself a T2S work. `SOURCE_WORK_TYPE` is one of `literary`, `comic`, `stage`, `game`, `screen`, `folklore`, `other`; `SOURCE_WORK_FORM` is NULL or `manga`, `light_novel`, `play`, `musical` (`novel` / `short_story` once wikidata-crawler caches P7937). `SOURCE_WORK_NAME_FR` falls back to the English name. `ID_SOURCE_WORK` is stable across rebuilds, with the same three-insert rule as `ID_LOCATION`; consumers filter `DELETED = 0`. Acceptance: `doc/sql/test-055-post-run.sql`. Like `locations`, it does not fill the image columns (Process 71 does).
- `wikidata-colour` (alias `wikidata-color`), **only** Process 64 (colour flags from Wikidata `P462` for films without a French Format line, TMDB-MOVIE-PREPROCESS-049). For the first backfill and reruns on demand; in `main` it runs between 1 and 2.
- `group-works` (alias `group-work`), **only** Process 74 (TMDB-MOVIE-PREPROCESS-059): rebuild `T_WC_T2S_GROUP_MOVIE` and `T_WC_T2S_GROUP_SERIE`, a group's works. Wrapper: `tmdb-movie-preprocess-group-works.sh`. Prerequisite once: `doc/sql/migration-t2s-group-work.sql`. Acceptance: `doc/sql/test-059-group-work.sql`. In `main` it runs after 73, hence after 43 and 9, 10, 29, 31 whose outputs it reads.
- `finance` (aliases `work-finance`, `box-office`), **only** Process 75 (TMDB-MOVIE-PREPROCESS-066): rebuild `T_WC_T2S_WORK_FINANCE`, the budgets and box office of the movies and series from Wikidata, by place and date. Wrapper: `tmdb-movie-preprocess-finance.sh`. The table is created by the process. Acceptance: `doc/sql/test-066-work-finance.sql`. In `main` it runs after 74, hence after 72 whose locations it links.
- `page-details`, **only** Process 76: the columns and tables the entity pages of the web front read through the API (see Process 76). Wrapper: `tmdb-movie-preprocess-page-details.sh`. Run it once right after `doc/sql/migration-t2s-page-details.sql`. In `main` it runs after 75.
- `songs` (alias `song`), **only** Process 77 (TMDB-MOVIE-PREPROCESS-077): the song items of Wikidata with their performers, the songs read on Wikipedia pages matched to them, and the movie and series links (see Process 77). Wrapper: `tmdb-movie-preprocess-songs.sh`. Prerequisite once: `doc/sql/migration-077-song-performer.sql`. Acceptance: `doc/sql/test-077-songs.sql`. In `main` it runs after 75 and before 76.
- `occupations` (alias `occupation`), **only** Process 88 (TMDB-MOVIE-PREPROCESS-013): rebuild `T_WC_T2S_OCCUPATION` and `T_WC_T2S_PERSON_OCCUPATION` from the Wikidata `P106` statements of the persons (see Process 88). The two tables are created by the process. Wrapper: `tmdb-movie-preprocess-occupations.sh`. Dry run: `doc/sql/test-013-occupation-build.sql`, written by `test-013-occupation-build.py`. In `main` it runs after 77 and before 76.
- `characters` (alias `character`), **only** Processes 83 then 82 (TMDB-MOVIE-PREPROCESS-079; 83 is the model step, see Process 83): rebuild `T_WC_T2S_CHARACTER` and its five satellite tables (`T_WC_T2S_CHARACTER_ITEM`, `T_WC_T2S_CHARACTER_ALIAS`, `T_WC_T2S_MOVIE_CHARACTER`, `T_WC_T2S_SERIE_CHARACTER`, `T_WC_T2S_PERSON_CHARACTER`) from the Wikidata character statements and the TMDb cast credits (see Process 82). Wrapper: `tmdb-movie-preprocess-characters.sh`. Prerequisite once: `doc/sql/migration-079-t2s-character.sql`. `ID_CHARACTER` is stable across rebuilds; consumers filter `DELETED = 0`.
- `genre-alias` (alias `genres-aliases`), **only** Processes 51 and 50 (`T_WC_T2S_PERSON_ALSO_KNOWN_AS`, then `T_WC_T2S_GENRE` and `T_WC_T2S_GENRE_LANG`). For the first build of the three tables and reruns on demand; in `main`, 51 runs right after 6 and 50 right before 11. Wrapper: `tmdb-movie-preprocess-genre-alias.sh`.
- `awards` (alias `award`), **only** Process 44 (TMDB-MOVIE-PREPROCESS-071): rebuild `T_WC_T2S_AWARD` and the three win tables `T_WC_T2S_MOVIE_AWARD`, `T_WC_T2S_SERIE_AWARD`, `T_WC_T2S_PERSON_AWARD`. For the first build of the win rows and reruns on demand; in `main`, 44 runs right after 43. Wrapper: `tmdb-movie-preprocess-awards.sh`. Prerequisite once: `doc/sql/migration-071-award-wins.sql` (without it the process skips itself and says so). Acceptance: `doc/sql/test-071-award-wins.sql`.
- `keywords` (aliases `keyword-fr`, `keywords-fr`, and the old `topic-fr`, `topics-fr`, `topic-name-fr`), **only** Processes 81, 80 and 78 (TMDB-MOVIE-PREPROCESS-080): classify the unflagged keywords as topics or not, translate the keywords into `T_WC_TMDB_KEYWORD.NAME_FR`, copy the French names into `T_WC_T2S_TOPIC.TOPIC_NAME_FR`. For the first pass over the ~109,000 keywords and reruns; in `main`, 81 and 80 run right before 3 and 78 right after it. Wrapper: `tmdb-movie-preprocess-keywords.sh [cap]` (the optional cap sets `KEYWORD_FR_MAX_PER_RUN` for that run). Prerequisite once: `doc/sql/migration-080-keyword-name-fr.sql` (without it 80 and 78 skip themselves and say so).
- `screenplay-topics` (aliases `screenplay-topic`, `screenplay`), **only** Process 79 (LLM-TASKS-015): the themes Claude read in the IMSDb screenplays, carried into `T_WC_T2S_MOVIE_TOPIC` as rows of `SOURCE = 'screenplay'` (see Process 79). For the first carry once `doc/sql/migration-llm-tasks-015-link-source.sql` is applied, and after a new reading of the scripts; in `main` it runs after 3 and 78. Wrapper: `tmdb-movie-preprocess-screenplay-topics.sh`. The main settings of the same screenplays are carried by Process 72 (scope `locations`).
- `title-alias` (alias `title-aliases`), **only** Process 52 (`T_WC_T2S_MOVIE_TITLE_ALIAS`, `T_WC_T2S_SERIE_TITLE_ALIAS`). For the first build and reruns on demand; in `main`, 52 runs right after 4 and 5. Wrapper: `tmdb-movie-preprocess-title-alias.sh`.
- `neighbours` (aliases `neighbors`, `similar-recommendations`) — **only** Processes 36-39 (rebuild the T2S `similar` / `recommendation` neighbour tables from the raw `T_WC_TMDB_*` twins). Handy as a **unit test** right after creating the four T2S tables, without the whole pipeline. Wrapper: `tmdb-movie-preprocess-neighbours.sh`.
- `movie-like` (aliases `movies-like`, `like`), **only** Process 87 (TMDB-MOVIE-PREPROCESS-085): rebuild `T_WC_T2S_MOVIE_LIKE`, "movies like X" from shared topics (see Process 87). The table is created by the process. Wrapper: `tmdb-movie-preprocess-movie-like.sh`. Offline checks: `test-085-movie-like.py`. In `main` it runs right after 37.
- `assertion-refresh` (alias `assertions`), **only** Process 70 (rebuild `ASSERTIONS_QUERY_RESULT` of the living evaluations, e.g. right after seeding new showcase samples). Wrapper: `tmdb-movie-preprocess-assertion-refresh.sh`.
- `wikipedia-main-image` (alias `wikipedia-image`), **only** Process 71 (re-copy the Wikipedia lead image from `T_WC_WIKIPEDIA_PAGE_LANG` into the T2S serving columns, e.g. right after a wikipedia-crawler pass or a first `locations` / `source-works` pass). Wrapper: `tmdb-movie-preprocess-wikipedia-main-image.sh`.

The `main` scope runs processes: **0, 1, 64, 2, 62, 81, 80, 84, 3, 78, 79, 41, 61, 42, 43, 44, 47, 45, 46, 4, 5, 52, 6, 51, 7, 8, 9, 10, 50, 11, 12, 36, 37, 87, 38, 39, 13, 14, 15, 16, 17, 85, 86, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 31, 32, 33, 34, 35, 40, 72, 73, 83, 82, 74, 75, 77, 88, 76, 70, 71** (source of truth: `arrprocessscopemain` in `tmdb-movie-preprocess.py`; execution follows dict insertion order, not numeric order). Process 74 (a group's works) runs after 43 and after the person credits 9, 10, 29, 31, which it reads. Processes 72 (locations) and 73 (source works) sit **before** 71: the image copier fills every T2S entity table and must therefore find the locations already built. Processes 81 (keyword topic selection) and 80 (French keyword names) precede 3 so that a keyword accepted or translated tonight becomes a topic with its French name tonight; 84 (near-twin topics judged by Claude, TMDB-MOVIE-PREPROCESS-082, verdicts in `T_WC_T2S_TOPIC_TWIN`; with `TOPIC_TWIN_MERGE=1` it also points each twin keyword to its group's main keyword, `T_WC_TMDB_KEYWORD.TOPIC_MAIN_ID_KEYWORD`, and process 3 then builds one topic from the works of the whole group and deletes the twins' topics) sits between 80, whose French names it compares, and 3; 78 (copy of the French names into the topics) follows 3, and 79 (screenplay themes) follows both: Process 3 deletes a topic's screenplay links when it rewrites it, and 79 puts them back the same night. Process 3 (T2S_TOPIC) only reads the `ID_WIKIDATA` that Process 60 stamps on `T_WC_TMDB_KEYWORD` and is itself a rolling idempotent batch, so the two need not run in the same invocation.

Three `main` processes have no section in the Process Reference below: Process 0 (`T_WC_CUSTOM_LIST_UNESCAPE`) decodes HTML-escaped characters (`&#039;`, `&amp;`, ...) in the text columns of `T_WC_CUSTOM_LIST` before the custom collections, lists and groups copy them; Process 61 (Link Wikidata items to collections), right after 41, fills a missing `ID_WIKIDATA` on `T_WC_T2S_COLLECTION` with the Wikidata item that is the `P179` (part of the series) of exactly the collection's movies, read from the V2 statements; Process 71 (`T2S_WIKIPEDIA_MAIN_IMAGE`), last, copies the Wikipedia lead image into the T2S serving columns.

Progress is tracked server-side via `cp.f_setservervariable()`. Multiple cursor objects (`cursor`, `cursor2` … `cursor5`) allow parallel DB operations within a single process.

Recent performance-sensitive T2S rebuilds now use a **staging-table rebuild + atomic rename swap** pattern instead of chunked upsert/delete synchronization. In those branches, the script builds a full `*_BUILD` table, validates it where needed, atomically swaps it into place with `RENAME TABLE`, and then drops the previous `*_OLD` table automatically after a successful swap.

Processes 80 and 81 are the only steps that call an LLM. They read `ANTHROPIC_API_KEY` (no key: each step logs one line and is skipped), `KEYWORD_CLAUDE_MODEL` (default `claude-sonnet-5-5`), `KEYWORD_CLAUDE_THINKING` (default `between_tools`, empty sends no thinking field), `KEYWORD_FR_MAX_PER_RUN` (default 5000, `0` turns 80 off), `KEYWORD_FR_WORKERS` (chunks sent at once, default 4), `KEYWORD_TOPIC_MAX_PER_RUN` (default 2000, `0` turns 81 off) and `KEYWORD_TOPIC_MIN_USAGE` (default 5).

Wikimedia API calls used by processes `60`, `62` and `63` support the following environment variables: `WIKIMEDIA_USER_AGENT`, `WIKIMEDIA_REQUEST_DELAY_SECONDS`, `WIKIMEDIA_BACKOFF_SECONDS`, `WIKIMEDIA_MAX_RETRIES`, and `WIKIMEDIA_TIMEOUT_SECONDS`.

---

## Docker

The project ships a `Dockerfile` and a launcher script (`tmdb-movie-preprocess.sh`) for running the pipeline in a container.

### Secrets handling

Secrets (DB credentials, user agents, etc.) are **never baked into the image**. They are injected at runtime from a host-managed env file via Docker's `--env-file` flag.

- `.env` is listed in `.dockerignore` so it is excluded from the build context and cannot end up in image layers, build cache, or registries.
- The `Dockerfile` does **not** `COPY .env` and does **not** declare secrets in `ENV` lines. Only non-sensitive defaults belong in the image.
- The runtime env file is host-managed, e.g. `/home/debian/docker/tmdb-movie-preprocess/.env` at the root of the VPS clone (git-ignored, and kept out of the build context by `.dockerignore`), owned and permissioned by the host operator.

### Build

```bash
docker build -t tmdb-movie-preprocess-python-app .
```

### Run

Pass secrets from a host-managed env file with `--env-file`:

```bash
docker run -d --rm \
    --network="host" \
    --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
    --name tmdb-movie-preprocess \
    tmdb-movie-preprocess-python-app
```

Adjust the path after `--env-file` to wherever the host operator stores the runtime env file for this project. Use `.env.example` as a template for the variables that must be defined.

The included `tmdb-movie-preprocess.sh` wraps build + run and already uses `--env-file` with the host path above; update that path if your deployment layout differs.

### Resume after a crash (`TMDB_PREPROCESS_FROM`)

When a run dies partway, restart from the process that failed instead of redoing the whole scope. `TMDB_PREPROCESS_FROM=<process number>` keeps the chosen scope (`main` by default) and skips every process that comes **before** that one in execution order. The order is the one listed in the Overview (dict insertion order, not numeric order), so `TMDB_PREPROCESS_FROM=43` in `main` runs 43, 44, 47, 45, 46, 4, 5 and so on to the end.

Find the process that failed: it is the **last number** in the server variable `strtmdbmoviepreprocessprocessesexecuted` (the list of processes started by the run), and `strtmdbmoviepreprocesscurrentprocess` gives its name (for example `T2S_GROUP` for 43). Then on the VPS:

```bash
cd ~/docker/tmdb-movie-preprocess
git pull --ff-only
docker ps -f name=^tmdb-movie-preprocess$     # must be empty
./tmdb-movie-preprocess.sh 43                 # first argument = TMDB_PREPROCESS_FROM
docker logs -f tmdb-movie-preprocess
```

Without the launcher, add `-e TMDB_PREPROCESS_FROM=43` to the `docker run` above. It combines with `TMDB_PREPROCESS_SCOPE`: the number must belong to the selected scope.

- The log prints `Resuming from process 43: N earlier process(es) skipped.` and the server variable `strtmdbmoviepreprocessfrom` records the starting point (empty for a full run).
- A number outside the scope runs **nothing** and prints the scope order, rather than falling back to a full run.
- The failed process restarts from its beginning. The connection is not in autocommit, so a process that dies is rolled back to its last commit, and rerunning it in full is the expected behaviour.
- The cron calls the launcher without an argument, so nightly runs stay full.

### Decoupled Wikidata-topics job (Process 60)

Process 60 (Link Wikidata items to topics) is network-bound and rate-limited (~3h45m) and is **excluded from the `main` scope**. Run it as a separate scheduled container that reuses the same image and env file, with the scope overridden via `-e`:

```bash
docker run -d --rm \
    --network="host" \
    --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
    -e TMDB_PREPROCESS_SCOPE=wikidata-topics \
    --name tmdb-movie-preprocess-wikidata-topics \
    tmdb-movie-preprocess-python-app
```

The included `tmdb-movie-preprocess-wikidata-topics.sh` wraps build + run for this job. Schedule it on its own cron cadence (e.g. once a day), independently of the main `tmdb-movie-preprocess.sh` run. Because Process 60 already rotates through the keyword table over a ~30-day cycle and is idempotent, the only effect of decoupling is that topic Wikidata IDs lag the main run by at most one linker cycle.

### Decoupled Wikidata-companies job (Process 63) — pilot

Process 63 (Link Wikidata items to companies) extends the same Wikidata-linking
pattern to `T_WC_TMDB_COMPANY`. It is network-bound and rate-limited like Process
60, so it runs as its **own decoupled, separately scheduled container** under the
`wikidata-companies` scope — it is **not** in `main`.

**Prerequisite — run the migration once.** Process 63 writes to four new columns
that do not exist on a fresh `T_WC_TMDB_COMPANY`. Apply
[`doc/sql/migration-company-wikidata.sql`](doc/sql/migration-company-wikidata.sql) on the live DB
first (it adds `ID_WIKIDATA`, `WIKIDATA_LABEL`, `CONFIDENCE`,
`TIM_WIKIPEDIA_SEARCH` + indexes, mirroring `T_WC_TMDB_KEYWORD`). For example, via
the MariaDB container:

```bash
docker exec -i <mariadb-container> \
    mysql -u<user> -p<password> <dbname> < doc/sql/migration-company-wikidata.sql
```

(or run the same SQL through phpMyAdmin). The canonical schema dump in
`tmdb-crawler/doc/sql/TMDb-tables.sql` has been updated to match.

**Run it** (same image + env file, scope overridden via `-e`):

```bash
docker run -d --rm \
    --network="host" \
    --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
    -e TMDB_PREPROCESS_SCOPE=wikidata-companies \
    --name tmdb-movie-preprocess-wikidata-companies \
    tmdb-movie-preprocess-python-app
```

The included `tmdb-movie-preprocess-wikidata-companies.sh` wraps build + run.

**Per-entity allowlist (why Process 63 differs from Process 60).** The shared
linker resolves a name to a Wikidata entity, but the *acceptance* test differs by
entity kind. Process 60 (keywords) uses a **blocklist**: accept any entity unless
its `P31` (instance-of) is a work that should never be a topic (film, book, song,
album, video game…). That is wrong for typed entities: a company name can collide
with a person, a place, or a film of the same name. So Process 63 passes a
**per-entity allowlist** of accepted `P31` types (business, company, public
company, film production company, film studio, animation studio, organization,
multinational corporation) and accepts a match **only** if the resolved entity is
one of those types. This trades recall for precision — exactly what you want when
stamping an authoritative `ID_WIKIDATA`. The allowlist is implemented as an
optional `arracceptedtypes` argument on `f_linktmdbkeywordtowikidata(...)` /
`f_wikidataentitysummary(...)`; when omitted (Process 60/technical) the legacy
blocklist still applies, so existing behaviour is unchanged.

> **Pilot status.** Companies first, to validate match precision on real data.
> After review, the allowlist can be tuned and the same pattern replicated to
> networks, genres, and characters. The `tmdb-front` company page already renders
> the `ID_WIKIDATA` (id + Wikidata media + properties) when present. Review match
> quality with [`doc/sql/wikidata-company-review.sql`](doc/sql/wikidata-company-review.sql).

### Decoupled all-Wikidata job (recommended for scheduling)

Rather than firing each per-entity linker as its own parallel container (which
makes them contend for the Wikimedia rate limit), run them **all sequentially in
one container** via the `wikidata-all` scope:

```bash
docker run -d --rm \
    --network="host" \
    --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
    -e TMDB_PREPROCESS_SCOPE=wikidata-all \
    --name tmdb-movie-preprocess-wikidata \
    tmdb-movie-preprocess-python-app
```

The included `tmdb-movie-preprocess-wikidata.sh` wraps build + run (one decoupled
Wikidata job, not one per entity). Since 2026-10-16 the main
`tmdb-movie-preprocess.sh` launcher no longer calls it (the chaining block is kept
commented out there); run it by hand or from its own cron entry. Apply each linker's migration first. The single-linker scopes
(`wikidata-topics`, `wikidata-companies`) remain for targeted/debug runs.

---

## Process Reference

### Process 1 — WIKIPEDIA_FORMAT_LINE

Parses the `WIKIPEDIA_FORMAT_LINE` field on `T_WC_TMDB_MOVIE` to extract technical presentation metadata.

**Reads:** `T_WC_TMDB_MOVIE.WIKIPEDIA_FORMAT_LINE`, `T_WC_TMDB_MOVIE.DAT_WIKIPEDIA_FORMAT_LINE`
**Writes:** `T_WC_TMDB_MOVIE` (technical flag columns), `T_WC_T2S_MOVIE_TECHNICAL` (medium_format + aspect_ratio junction, §12.5)

**Incremental selection (watermark).** Rather than re-parsing every movie that has a format line on every run, Process 1 only processes movies whose `WIKIPEDIA_FORMAT_LINE` was (re)stamped since the **last successful run**. The upstream crawler sets `DAT_WIKIPEDIA_FORMAT_LINE` (a `datetime`, indexed) whenever it writes `WIKIPEDIA_FORMAT_LINE`, so that column is the change marker:

```sql
SELECT ID_MOVIE, WIKIPEDIA_FORMAT_LINE FROM T_WC_TMDB_MOVIE
WHERE WIKIPEDIA_FORMAT_LINE IS NOT NULL AND WIKIPEDIA_FORMAT_LINE <> ''
  AND DAT_WIKIPEDIA_FORMAT_LINE >= DATE_SUB('<last_run>', INTERVAL 60 MINUTE)
ORDER BY ID_MOVIE ASC
```

- The watermark is the **start time of the previous successful run**, stored in the server variable `strtmdbmoviepreprocesswikipediaformatlinelastrun` and written **only after the run completes** (so a crash leaves the old watermark and the failed window is retried).
- On the **first run** (watermark empty) it falls back to a **full scan** to backfill everything.
- A configurable look-back buffer (`lngformatlinelookbackminutes`, default **60 min**) is subtracted from the watermark to absorb clock skew between the crawler host and this process, so a row stamped near the boundary is never missed (re-processing is idempotent).
- If no rows changed since the last run, the parse/junction work is skipped entirely and only the watermark is re-stamped.

**Operations:**
- Normalises the format line string (lowercase, cleaning).
- Extracts: colour/B&W flag, silent flag, 3D flag, colour technology, film technology, aspect ratio, film format, sound system, sound technology, number of audio tracks.
- Validates the resulting format line and sets `IS_VALID_FORMAT`.
- Batch-updates the source table in place.
- Rebuilds the `medium_format` + `aspect_ratio` junction rows in `T_WC_T2S_MOVIE_TECHNICAL` for the processed movies (per-movie, scoped re-sync — see §12.5), then refreshes `MOVIE_COUNT` on `T_WC_T2S_TECHNICAL`.

> **Note:** selection is keyed on `DAT_WIKIPEDIA_FORMAT_LINE`, and the **`wikipedia-crawler` repo is the guarantor** of that marker: it writes `WIKIPEDIA_FORMAT_LINE` and `DAT_WIKIPEDIA_FORMAT_LINE = NOW()` (`Europe/Paris`) in the same upsert (`wikipedia_crawler.py`, `arrcouples` write of `T_WC_TMDB_MOVIE`), so the date always advances whenever the format line changes — and in the same timezone this process stamps its watermark. To force a full re-parse, clear the watermark (set `strtmdbmoviepreprocesswikipediaformatlinelastrun` to empty / delete the row).

---

### Process 64 - WIKIDATA_COLOR

Fills `IS_COLOR` / `IS_BLACK_AND_WHITE` on `T_WC_TMDB_MOVIE` from the Wikidata colour property `P462` for the films that have **no** French Wikipedia Format line, and signs them `COLOR_SOURCE = 'wikidata'`. The Format line keeps precedence: Process 1 signs its own writes `COLOR_SOURCE = 'format_line'` and this process never touches a film that carries a non-empty line or that signature. TMDB-MOVIE-PREPROCESS-049, option A: an item holding both Wikidata values gives both flags, the provenance column tells them apart.

**Reads:** `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (`P462`, values `Q22006653` colour and `Q838368` black-and-white; rank `deprecated` excluded, `preferred` honoured when the item has one), `T_WC_TMDB_MOVIE` (`ID_WIKIDATA`, `WIKIPEDIA_FORMAT_LINE`, `COLOR_SOURCE`)
**Writes:** `T_WC_TMDB_MOVIE` (`IS_COLOR`, `IS_BLACK_AND_WHITE`, `COLOR_SOURCE`, `TIM_COLOR_SOURCE`, `TIM_UPDATED`), `T_WC_T2S_MOVIE_TECHNICAL` (rows `color_movie` / `black_and_white_movie` only), `T_WC_T2S_TECHNICAL.MOVIE_COUNT`

**Operations (set-based, idempotent, wrapped in its own `try` so a failure costs this process alone):**
- Builds a temporary table with one row per Wikidata item carrying `P462`: `HAS_COLOR`, `HAS_BLACK_AND_WHITE` (about 197 000 rows, keyed on `ID_WIKIDATA`).
- One `UPDATE ... JOIN` on `ID_WIKIDATA`, restricted to films with an empty Format line, a `COLOR_SOURCE` that is `NULL` or `wikidata`, and flags that actually change. `TIM_UPDATED` is bumped so Process 4 copies the row to `T_WC_T2S_MOVIE` in the same run.
- Clears the flags and the signature of `wikidata`-signed films whose item no longer carries `P462`.
- Rewrites the `color_movie` / `black_and_white_movie` junction rows of the touched films (scoped `DELETE`, two `INSERT ... SELECT`), then refreshes `MOVIE_COUNT`. Silent, 3D and aspect-ratio rows are never touched.
- Publishes counts by provenance (`strtmdbmoviepreprocesscoloursource<formatline|wikidata|none>count`), `...wikidatacolouritemscount`, `...wikidatacolourupdatedcount`, `...wikidatacolourclearedcount`, `...wikidatacolourjunctionrowscount`, `...wikidatacolourlastrun`, and blanks `...wikidatacolourerror` on success.

> **Migration (one-shot):** `doc/sql/migration-049-color-source.sql` adds `COLOR_SOURCE` and `TIM_COLOR_SOURCE` to `T_WC_TMDB_MOVIE` and `T_WC_T2S_MOVIE` and signs the existing line-derived flags `format_line`. Apply it by hand before the first run. First run on demand with `./tmdb-movie-preprocess-wikidata-colour.sh` (scope `wikidata-colour`, alias `wikidata-color`, Process 64 only); afterwards it runs inside `main` between 1 and 2. Recipe: `doc/sql/test-049-colour-source.sql`.

---

### Process 2 — WIKIPEDIA_FORMAT_LINE → T2S_MOVIE_TECHNICAL

Creates and links `T2S_TECHNICAL` dimension records from the technical fields populated by Process 1.

**Reads:** `T_WC_TMDB_MOVIE` (COLOR_TECHNOLOGY, FILM_TECHNOLOGY, SOUND_SYSTEM, SOUND_TECHNOLOGY, FILM_FORMAT)
**Writes:** `T_WC_T2S_TECHNICAL`, `T_WC_T2S_MOVIE_TECHNICAL`

**Subprocesses:** `color_technology`, `film_technology`, `sound_technology`, `sound_system`, `film_format`

**Operations:**
- Builds a lookup dictionary from `T_WC_T2S_TECHNICAL`.
- For each movie, splits pipe-separated technical values and resolves them against the lookup (exact then case-insensitive).
- Inserts new technical descriptions into `T_WC_T2S_TECHNICAL` if not found.
- Links movies to technical specs in `T_WC_T2S_MOVIE_TECHNICAL`, removing stale links.

---

### Process 3 — T2S_TOPIC

Populates the `T_WC_T2S_TOPIC` dimension from TMDb keywords.

**Reads:** `T_WC_TMDB_KEYWORD`, `T_WC_TMDB_PERSON`, `T_WC_TMDB_MOVIE_KEYWORD`, `T_WC_TMDB_SERIE_KEYWORD`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_TMDB_KEYWORD` (counts + KPIs), `T_WC_T2S_TOPIC`, `T_WC_T2S_MOVIE_TOPIC`, `T_WC_T2S_SERIE_TOPIC`

**Subprocesses:** `en-keyword`

> **Note:** Only the `en-keyword` subprocess is active. The list/collection subprocesses (`en-list`, `fr-list`, `en-collection`, `fr-collection`) are retired — lists and collections are no longer copied into `T_WC_T2S_TOPIC` (they live in `T_WC_T2S_LIST` / `T_WC_T2S_COLLECTION` via Processes 42 / 41). The leftover `list`- and `collection`-sourced rows are unconditionally purged at the end of this process.

**Operations:**

**Rolling refresh batch (selection strategy).** Rather than reprocessing every qualifying keyword on every run, Process 3 rotates through them over a configurable cycle (default **30 days**) using the `TIM_T2S_TOPIC_REFRESH` timestamp on `T_WC_TMDB_KEYWORD` — the same pattern as the Wikidata linker in Processes 60/62. At the top of the process a single batch is selected:

```sql
SELECT ID_KEYWORD FROM T_WC_TMDB_KEYWORD
WHERE (USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0)
  AND (TIM_T2S_TOPIC_REFRESH IS NULL OR TIM_T2S_TOPIC_REFRESH < (NOW() - INTERVAL 30 DAY))
ORDER BY CASE WHEN TIM_T2S_TOPIC_REFRESH IS NULL THEN 0 ELSE 1 END,
         TIM_T2S_TOPIC_REFRESH ASC, ID_KEYWORD ASC
LIMIT <batch_size>
```

- The selection is restricted to keywords flagged `USED_FOR_T2S_TOPIC > 0` **OR** `USE_FOR_TAGGING > 0` (not the entire keyword table), and only those never refreshed or last refreshed more than `lngrefreshcycledays` (30) days ago.
- `LIMIT` is **auto-sized** to `ceil(qualifying_count × 1.3 / cycle_days)` so the whole qualifying set rotates within the cycle with ~30% headroom; never-refreshed rows (NULL) are processed first. The first run spreads the initial NULL backlog across the cycle instead of doing all of it at once.
- **The MOVIE_COUNT, SERIE_COUNT, KPI, and topic-build passes are all scoped to this single batch** so each keyword's counts, KPIs and topic rows are rebuilt together and stay mutually consistent.
- **Stamping (stamp-then-skip):** each keyword in the batch has `TIM_T2S_TOPIC_REFRESH` set to the current time up-front, before its topic is built. If the keyword errors out mid-processing it has already rotated out of the batch and is not retried until the next cycle.

The per-keyword work for the selected batch:
- Resets `MOVIE_COUNT`/`SERIE_COUNT` to 0 for the batch, then recomputes `MOVIE_COUNT` (from `T_WC_T2S_MOVIE`) and `SERIE_COUNT` (from `T_WC_T2S_SERIE`); updates `T_WC_TMDB_KEYWORD`.
- Computes per-keyword KPIs: `NAME_WORD_COUNT`, `IS_PERSON` (keyword name matches a `T_WC_TMDB_PERSON.NAME`), `IS_EMPTY` (total movie+serie count < 2).
- For each selected keyword, queries linked movies (`T_WC_TMDB_MOVIE_KEYWORD` ⋈ `T_WC_T2S_MOVIE`) and series (`T_WC_TMDB_SERIE_KEYWORD` ⋈ `T_WC_T2S_SERIE`), both filtered to `ADULT = 0 AND ID_WIKIDATA IS NOT NULL AND ID_WIKIDATA <> ''` and ordered by `IMDB_RATING_WEIGHTED DESC`.
- Upserts the keyword into `T_WC_T2S_TOPIC` **only when it resolves to ≥ 2 elements** (movies + series). Topics resolving to 0 or 1 element are deleted if they already exist. On upsert, the `T_WC_T2S_MOVIE_TOPIC` / `T_WC_T2S_SERIE_TOPIC` junction rows are deleted and rebuilt with sequential `DISPLAY_ORDER`. The upsert never writes `TOPIC_NAME_FR` (Process 78 does), except to set it to NULL when the keyword was renamed, so that 78 retranslates it.
- **Stale delete:** removes `T_WC_T2S_TOPIC` rows with `TOPIC_TYPE IS NULL`, all `list`/`collection`-sourced rows, and `keyword`-sourced rows whose `ID_RECORD` is no longer in `T_WC_TMDB_KEYWORD WHERE USED_FOR_T2S_TOPIC > 0 OR USE_FOR_TAGGING > 0`.
- Post-processing: refreshes `IMDB_RATING`, `IMDB_RATING_WEIGHTED`, `POPULARITY` on `T_WC_T2S_TOPIC` (keyword topics) by averaging across linked movies, then series. The stale-delete and rating post-pass below run over the **full** `T_WC_T2S_TOPIC` table on every run, independent of the rolling batch, so keywords that lose their qualifying flag are cleaned up promptly.

> **Migration (rolling-refresh batch).** The batch rotation requires one new column on `T_WC_TMDB_KEYWORD`. If you are upgrading an existing database, run:
> ```sql
> ALTER TABLE T_WC_TMDB_KEYWORD
>   ADD COLUMN TIM_T2S_TOPIC_REFRESH datetime DEFAULT NULL AFTER TIM_WIKIPEDIA_SEARCH,
>   ADD INDEX TIM_T2S_TOPIC_REFRESH (TIM_T2S_TOPIC_REFRESH);
> ```
> On first run every keyword has `TIM_T2S_TOPIC_REFRESH = NULL` and is therefore "due"; the auto-sized `LIMIT` spreads this initial backlog across the cycle. To force an immediate full refresh of a keyword, set its `TIM_T2S_TOPIC_REFRESH` back to `NULL`.

---

### Process 81 - TMDB_KEYWORD_TOPIC_CLASSIFY

Which new keywords become topics, decided by Claude (TMDB-MOVIE-PREPROCESS-080). Process 3 builds a topic from every keyword flagged `USED_FOR_T2S_TOPIC > 0`; the flag was set once, offline, on 2026-03-25 (repo `keywords-processing`), so the 19,892 keywords created since had none and could never become topics.

**Reads:** `T_WC_TMDB_KEYWORD`, `T_WC_TMDB_MOVIE_KEYWORD`, `T_WC_TMDB_SERIE_KEYWORD`, `T_WC_TMDB_MOVIE`, `T_WC_TMDB_SERIE`
**Writes:** `T_WC_TMDB_KEYWORD` (`CLASSIFIER_CATEGORY`, `USED_FOR_T2S_TOPIC`), only where `USED_FOR_T2S_TOPIC` is NULL

**Operations:**
- Selects the unflagged keywords tagged on at least `KEYWORD_TOPIC_MIN_USAGE` live movies and series (default 5), most used first, at most `KEYWORD_TOPIC_MAX_PER_RUN`. A keyword below the threshold stays NULL and is looked at again once more works carry it. On the 2026-03-25 classification, 0.1 % of the keywords used once were kept, 2.5 % at 2 to 4 uses, 23 % at 5 to 9, 96 % at 10 or more.
- Builds the prompt from the rules of `keywords-processing/prompt-keywords-tagging.txt` and from examples: up to 8 keywords per (category, decision) pair among those already classified and used 5 times or more, picked by CRC32 of the id so the prompt is identical on every chunk and every run (about 420 examples, 7,700 tokens, sent with a 1-hour cache breakpoint: from the second chunk on, they are read at a tenth of the price).
- **Places are never topics** (Philippe, 2026-12-12; process 72 serves places): the prompt says so, the examples show every `location` keyword as rejected, and the parser forces decision 0 on category `location`. The 657 place topics accepted in March stay.
- Sends chunks of 50 keywords, each with its usage and up to three popular titles; validates `[{"id", "category", "topic"}]` (snake_case category of at most 50 characters, decision 0 or 1).
- Stores the summary in `strtmdbmoviepreprocesskeywordtopicsummary` and `...skipreason`. Never fails the run.

### Process 80 - TMDB_KEYWORD_NAME_FR

French keyword names written by Claude (TMDB-MOVIE-PREPROCESS-080). TMDb keywords have no French label. Every keyword is translated once, topic or not, so that a keyword promoted to topic later arrives with its French name; process 78 copies the names into the topics.

**Reads:** `T_WC_TMDB_KEYWORD`, `T_WC_TMDB_MOVIE_KEYWORD`, `T_WC_TMDB_SERIE_KEYWORD`, `T_WC_TMDB_MOVIE`, `T_WC_TMDB_SERIE`
**Writes:** `T_WC_TMDB_KEYWORD` (`NAME_FR`, `NAME_FR_FROM`)

**Operations:**
- Selects the keywords without a French name, or whose `NAME` changed since it was translated (`NAME_FR_FROM`, the English name translated, differs, exact comparison), topic keywords first, then by usage, at most `KEYWORD_FR_MAX_PER_RUN` (default 5000).
- Sends chunks of 100, `KEYWORD_FR_WORKERS` at a time (default 4), each keyword with up to three of its most popular non-adult titles to disambiguate the tag. The prompt (`STR_KEYWORD_FR_SYSTEM_PROMPT` in `tmdb_preprocess_helpers.py`) asks for the tag a French film site would show, lowercase except proper nouns, established French forms kept (`world war ii` -> `seconde guerre mondiale`, `london, england` -> `londres, angleterre`), hashtags unchanged, as a strict JSON array `[{"id", "fr"}]`.
- Validates the answer (ids of the chunk, once each, non-empty, at most 250 characters); a failed request is retried once, then the chunk is skipped; 400/401/403/404 stop the step for the run. The database is only written from the main thread.
- Writes with `UPDATE ... SET NAME_FR = ?, NAME_FR_FROM = NAME WHERE ID_KEYWORD = ? AND BINARY NAME = ?`: a keyword renamed meanwhile is left for the next run.
- First pass: about 109,000 keywords, some 1,100 chunks, roughly $40 on Sonnet 5.5 and two hours with four workers.
- Stores the summary in `strtmdbmoviepreprocesskeywordfrsummary` and `...skipreason`. Never fails the run.

### Process 78 - T2S_TOPIC_NAME_FR

Copies `T_WC_TMDB_KEYWORD.NAME_FR` into `T_WC_T2S_TOPIC.TOPIC_NAME_FR` (TMDB-MOVIE-PREPROCESS-078, a copy since -080). embedding-update (process 201) embeds `TOPIC_NAME` and `TOPIC_NAME_FR` into the ChromaDB `topics` collection, which fastapi-text2sql uses to resolve the topics of a French question. From 2026-12-11 to 2026-12-12 this step translated the topics itself with Claude (2,000 were done; `migration-080` copies them back into the keywords).

**Reads:** `T_WC_TMDB_KEYWORD`, `T_WC_T2S_TOPIC`
**Writes:** `T_WC_T2S_TOPIC` (`TOPIC_NAME_FR`, `TIM_UPDATED`)

**Operations:** one `UPDATE ... JOIN` over the keyword topics whose French name is missing or differs from the keyword's, copying only a `NAME_FR` made from the topic's current English name (`NAME_FR_FROM = TOPIC_NAME`, exact comparison). `TIM_UPDATED` moves so embedding-update re-embeds the row. Stores the count copied and the count of topics still without a French name in `strtmdbmoviepreprocesstopicfrsummary`.

**Interplay with Process 3.** Process 3 never writes `TOPIC_NAME_FR` on a keyword topic (its upsert dict leaves the column out, and `f_sqlupdatearray` only sets the columns it is given), so a refresh keeps the French name. A topic deleted then recreated comes back NULL and 78 copies the name again. When TMDb renames a keyword (stored `TOPIC_NAME` differs, exact comparison), Process 3 sets `TOPIC_NAME_FR` to NULL in the same update; 80 translates the new name and 78 copies it.

### Process 79 - T2S_SCREENPLAY_TOPIC

Themes read in the screenplays, carried into the movie-topic junction (LLM-TASKS-015). Scope `screenplay-topics`, wrapper `tmdb-movie-preprocess-screenplay-topics.sh`, statements in `f_screenplaytopicsteps()` (`tmdb_preprocess_helpers.py`), whose docstring holds the reasons. In `main` it runs after 3 and 78.

imsdb-scripts-to-tmdb had Claude read 1,195 IMSDb screenplays and stores the themes of each story, matched onto TMDb keywords, with a confidence and a quote of the script. A judge model found the themes of confidence `high` correct 96 times in 100 (129 of 134 graded rows, none wrong) and those of confidence `medium` 74 times in 100: only `high` is carried. The quote stays in the IMSDb table: it is text under copyright and never enters a T2S table.

**Reads:** `T_WC_IMSDB_SCRIPT_TOPIC`, `T_WC_IMSDB_SCRIPT`, `T_WC_T2S_TOPIC`, `T_WC_T2S_MOVIE`, `T_WC_TMDB_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_TOPIC` (rows of `SOURCE = 'screenplay'`, and `DISPLAY_ORDER` of the topics that changed), `T_WC_T2S_TOPIC` (`MOVIE_COUNT` of the topics that changed)

**Operations**, in one transaction:
- Lists the links the facts give: a theme of confidence `high` whose keyword is a living topic (`T_WC_T2S_TOPIC.ID_RECORD`, `TOPIC_SOURCE = 'keyword'`), for a movie present in `T_WC_T2S_MOVIE` and passing the filter of Process 3 (`ADULT = 0`, a Wikidata id).
- Deletes the `screenplay` rows the facts no longer give (new reading of a script, topic gone).
- Inserts the links the movie does not have. A link the movie already has from TMDb is neither doubled nor relabelled.
- In the topics that gained or lost a link, and only those, ranks `DISPLAY_ORDER` again with the rule of Process 3 (`IMDB_RATING_WEIGHTED` descending, unrated last, then `ID_MOVIE`) and counts `MOVIE_COUNT` again. A topic Process 3 rewrote that night has lost its screenplay links and gets them back here (they count as created in the telemetry); the other topics are not written.
- A script must still be `MATCH_STATUS = 'matched'`: one later judged uncertain, or an early draft, stops speaking for the movie. The text of the script is not compared with the one that was read (a theme holds for a corrected copy of the same screenplay).
- A lock wait timeout or a deadlock (1205, 1213) rolls the pass back and plays it again, three attempts in all.
- Skips itself, with the reason in `strtmdbmoviepreprocessscreenplaytopicskipped`, while `T_WC_T2S_MOVIE_TOPIC.SOURCE` (`doc/sql/migration-llm-tasks-015-link-source.sql`) or `T_WC_IMSDB_SCRIPT_TOPIC` is missing. A failure is isolated (`strtmdbmoviepreprocessscreenplaytopicerror`): the junction keeps its content and the pipeline continues.

**Interplay with Process 3.** Process 3 deletes every link of a topic when it rewrites it (30-day rotation), the screenplay ones included; 79 runs after it and puts them back the same night. Doing the carry inside Process 3 would make a new link wait up to a month for its topic's turn. Do not launch the wrapper while the nightly run is inside Process 3: a link committed between Process 3's delete and its insert of the same pair would be taken over by Process 3 and keep the label `screenplay` until the topic's next turn. The topic averages (`IMDB_RATING`, `POPULARITY`) are computed by Process 3 for every topic each night: a carried movie enters them on the following run.

**Dry run.** `test-llm-tasks-015-screenplay-carry.py` (root) writes `doc/sql/test-llm-tasks-015-screenplay-carry.sql`, which plays the same statements, and the INSERT of step 3c-bis of Process 72, on temporary copies of the tables and checks them (no pair held twice, ranks 1 to n, `MOVIE_COUNT` equal to the links, a second pass that changes nothing, a link the facts do not give removed). Run of 2026-12-12: the facts give 2,970 links, 2,246 are new for the movie, in 707 topics. It gives the same proof after the first carry: the screenplay rows already live are left out of the copies. Regenerate and run it again after any change to those statements.

---

### Process 4 — T2S_MOVIE

Copies filtered movie records from `T_WC_TMDB_MOVIE` into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE`, `T_WC_IMDB_MOVIE_RATING_IMPORT`, `T_WC_TMDB_MOVIE_LANG`, `T_WC_WIKIDATA_MOVIE_V1`
**Writes:** `T_WC_T2S_MOVIE`

**Filter:** `ADULT = 0` AND `ID_IMDB` not null/empty

**Incremental selection (watermark).** The base copy only re-processes movies whose source `TIM_UPDATED` advanced since the **last successful run** (same pattern as Process 1). The watermark is the previous run's start time, stored in the server variable `strtmdbmoviepreprocesst2smovielastrun` and written **only after the run completes** (a crash leaves the old watermark so the failed window retries). On the **first run** (empty watermark) it falls back to a full scan. A configurable look-back buffer (`lngt2smovielookbackminutes`, default **60 min**) absorbs clock skew; re-processing is an idempotent upsert. This is exact for movies because the qualification filter (`ADULT` / `ID_IMDB`) lives on the same row, so any change that makes a movie (dis)qualify also bumps `TIM_UPDATED`.

**Operations:**
- Base copy: `INSERT … ON DUPLICATE KEY UPDATE` for ~34 fields (title, IMDb ID, release date, ratings, Wikidata ID, technical flags, financial data), processed in chunks of 5000 by `ID_MOVIE` range and restricted to the incremental change-set.
- **Stale delete:** a single full-table anti-join (`T_WC_T2S_MOVIE LEFT JOIN T_WC_TMDB_MOVIE … WHERE source IS NULL`) removes T2S rows whose source no longer qualifies. Runs every run regardless of the watermark, so source deletions (and movies that became `ADULT` / lost their `ID_IMDB`) are always caught.
- **Enrichment** (IMDb rating, IMDb weighted rating, French title from `T_WC_TMDB_MOVIE_LANG`, Wikidata fields from `T_WC_WIKIDATA_MOVIE_V1`): full-table set-based UPDATEs run **once per run** (previously per chunk), because their source data changes independently of a movie's `TIM_UPDATED`. The global IMDb weighted-rating average is computed once up-front instead of via a per-chunk `CROSS JOIN` subquery.

---

### Process 5 — T2S_SERIE

Copies filtered series records from `T_WC_TMDB_SERIE` into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE`, `T_WC_IMDB_MOVIE_RATING_IMPORT`, `T_WC_TMDB_SERIE_LANG`, `T_WC_WIKIDATA_SERIE_V1`
**Writes:** `T_WC_T2S_SERIE`

**Filter:** `ADULT = 0` AND `ID_IMDB` not null/empty

**Incremental selection (watermark).** Same self-gated incremental pattern as Process 4 (the qualification filter lives on the source row, so any (dis)qualifying change bumps `TIM_UPDATED`). The base copy re-processes only series changed since the **last successful run**, tracked by the server variable `strtmdbmoviepreprocesst2sserielastrun` (written only after completion; first run = full scan; `lngt2sserielookbackminutes`, default 60 min, absorbs clock skew).

**Operations:**
- Base copy: `INSERT … ON DUPLICATE KEY UPDATE` for ~30 fields, in chunks of 5000 by `ID_SERIE` range, restricted to the incremental change-set.
- **Stale delete:** a single full-table anti-join removes T2S rows whose source no longer qualifies; runs every run regardless of the watermark.
- **Enrichment** (IMDb rating, IMDb weighted rating, French title from `T_WC_TMDB_SERIE_LANG`, Wikidata fields from `T_WC_WIKIDATA_SERIE_V1`): full-table set-based UPDATEs run **once per run**, with the global IMDb weighted-rating average computed once up-front instead of via a per-chunk `CROSS JOIN`.

---

### Process 6 — T2S_PERSON

Copies filtered person records from `T_WC_TMDB_PERSON` into the T2S layer, enriched with Wikidata data.

**Reads:** `T_WC_TMDB_PERSON`, `T_WC_WIKIDATA_PERSON_V1`
**Writes:** `T_WC_T2S_PERSON`

**Filter:** `ADULT = 0` AND `ID_IMDB` not null/empty AND `ID_WIKIDATA` not null/empty

**Incremental selection (watermark).** Same self-gated incremental pattern as Process 4 (the qualification filter — `ADULT` / `ID_IMDB` / `ID_WIKIDATA` — lives on the source row, so any (dis)qualifying change bumps `TIM_UPDATED`). The base copy re-processes only persons changed since the **last successful run**, tracked by `strtmdbmoviepreprocesst2spersonlastrun` (written only after completion; first run = full scan; `lngt2spersonlookbackminutes`, default 60 min, absorbs clock skew).

**Operations:**
- Base copy: `INSERT … ON DUPLICATE KEY UPDATE` for ~24 fields, in chunks of 5000 by `ID_PERSON` range, restricted to the incremental change-set.
- **Stale delete:** a single full-table anti-join removes T2S rows whose source no longer qualifies; runs every run regardless of the watermark.
- **Enrichment** (`WIKIDATA_NAME`, `ALIASES`, `INSTANCE_OF` from `T_WC_WIKIDATA_PERSON_V1`): a full-table set-based UPDATE run **once per run** (previously per chunk).

---

### Process 7 — T2S_COMPANY

Computes movie/serie counts per production company and copies qualifying companies into the T2S layer.

**Reads:** `T_WC_TMDB_COMPANY`, `T_WC_TMDB_MOVIE_COMPANY`, `T_WC_TMDB_SERIE_COMPANY`
**Writes:** `T_WC_TMDB_COMPANY` (counts), `T_WC_T2S_COMPANY`

**Operations:**
- Computes and updates `MOVIE_COUNT` and `SERIE_COUNT` on `T_WC_TMDB_COMPANY` via **set-based reset-then-update** keyed on `ID_COMPANY` (a single `UPDATE … SET count = 0` followed by one `UPDATE … JOIN (… GROUP BY ID_COMPANY)` per count, replacing the former per-row `f_sqlupdatearray` loop grouped by `NAME`). The reset means companies that lost all their movies/series fall back to 0 and drop out of the rebuild; counts are keyed on `ID_COMPANY` rather than `NAME`, so same-named companies are each counted independently.
- Copies companies with at least one movie or serie into `T_WC_T2S_COMPANY` in 1000-record chunks.
- Deletes stale records.

---

### Process 48 — T2S_CHARACTER

Not in any scope: its entry is commented out in `tmdb-movie-preprocess.py`, so it runs only when wired in by hand.

Builds one row per distinct cast string from the acting credits in `T_WC_T2S_PERSON_MOVIE` and `T_WC_T2S_PERSON_SERIE`, in the `T_WC_TMDB_*` tables. It is not the character entity of the read-model: `T_WC_T2S_CHARACTER` is built by Process 82 from Wikidata (corrected 2026-12-12, the section used to name the T2S tables).

**Reads:** `T_WC_T2S_PERSON_MOVIE`, `T_WC_T2S_PERSON_SERIE`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_TMDB_CHARACTER`, `T_WC_TMDB_MOVIE_CHARACTER`, `T_WC_TMDB_SERIE_CHARACTER`, `T_WC_TMDB_PERSON_CHARACTER`

**Filter:** `CREDIT_TYPE = 'cast'` AND `DELETED = 0 (or NULL)` AND `CAST_CHARACTER` not null/empty

**Operations:**
- Inserts missing cast strings into `T_WC_TMDB_CHARACTER` based on `CAST_CHARACTER` (no splitting).
- Rebuilds character junction tables from person-movie and person-serie acting credits.
- Updates per-character KPIs:
  - `MOVIE_COUNT`, `SERIE_COUNT`, `PERSON_COUNT`
  - `IMDB_RATING` (averaged across linked movies and series)
  - `POPULARITY` (averaged across linked persons)
- Full stale delete: removes characters no longer present in either source credit table.

### Process 8 — T2S_NETWORK

Computes serie counts per broadcast network and copies qualifying networks into the T2S layer.

**Reads:** `T_WC_TMDB_NETWORK`, `T_WC_TMDB_SERIE_NETWORK`
**Writes:** `T_WC_TMDB_NETWORK` (counts), `T_WC_T2S_NETWORK`

**Operations:**
- Computes and updates `SERIE_COUNT` on `T_WC_TMDB_NETWORK` via **set-based reset-then-update** keyed on `ID_NETWORK` (a single `UPDATE … SET SERIE_COUNT = 0` followed by one `UPDATE … JOIN (… GROUP BY ID_NETWORK)`, replacing the former per-row `f_sqlupdatearray` loop grouped by `NAME`). The reset means networks that lost all their series fall back to 0 and drop out of the rebuild; counts are keyed on `ID_NETWORK` rather than `NAME`, so same-named networks are each counted independently.
- Copies networks with `SERIE_COUNT > 0` into `T_WC_T2S_NETWORK` in 1000-record chunks.
- Deletes stale records.

---

### Process 9 — T2S_PERSON_MOVIE

Links persons to movies in the T2S layer, validating that both ends exist in T2S tables.

**Reads:** `T_WC_TMDB_PERSON_MOVIE`, `T_WC_T2S_PERSON`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_PERSON_MOVIE`

**Operations:**
- Processes in chunks of 1000 records.
- Validates FK existence in `T_WC_T2S_PERSON` and `T_WC_T2S_MOVIE` before inserting.
- `INSERT … ON DUPLICATE KEY UPDATE` for credit fields: type, character, department, job, display order.
- Writes `CAST_CHARACTER = 'Self'` for a cast credit without a label in a documentary (`IS_DOCUMENTARY = 1`), so that the computed column `IS_SELF_CREDIT` is 1 (since 1.1.220, TMDB-MOVIE-PREPROCESS-086). An inference, not a TMDb value: `T_WC_TMDB_PERSON_MOVIE` keeps the empty label. Fiction films are left alone.
- Writes `DELETED = 0` (since 2026-10-01; it was left NULL before, so any consumer filtering `DELETED = 0` on a credit table matched nothing, which is what made several Process 70 refresh SQLs return 0 rows). Deleted credits are removed physically, never flagged.
- Deletes stale records within processed ranges.

---

### Process 10 — T2S_PERSON_SERIE

Links persons to series in the T2S layer (same pattern as Process 9).

**Reads:** `T_WC_TMDB_PERSON_SERIE`, `T_WC_T2S_PERSON`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_PERSON_SERIE`

**Operations:** Same as Process 9 but for series.

---

### Process 11 — T2S_MOVIE_GENRE

Copies movie↔genre relations into the T2S layer (filtered to movies that exist in `T_WC_T2S_MOVIE`).

**Reads:** `T_WC_TMDB_MOVIE_GENRE`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_GENRE`

**Operations:**
- Rebuilds the full target into `T_WC_T2S_MOVIE_GENRE_BUILD` in one pass.
- Uses `ROW_NUMBER()` ranking during the rebuild to compute stable `DISPLAY_ORDER` values.
- Atomically swaps `T_WC_T2S_MOVIE_GENRE_BUILD` into place with `RENAME TABLE`.
- Drops `T_WC_T2S_MOVIE_GENRE_OLD` automatically after a successful swap.

---

### Process 12 — T2S_SERIE_GENRE

Copies serie↔genre relations into the T2S layer (filtered to series that exist in `T_WC_T2S_SERIE`).

**Reads:** `T_WC_TMDB_SERIE_GENRE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_GENRE`

**Operations:** Same as Process 11 but for series, using a full rebuild into `T_WC_T2S_SERIE_GENRE_BUILD`, atomic rename swap, and automatic cleanup of `T_WC_T2S_SERIE_GENRE_OLD`.

---

### Process 36 — T2S_MOVIE_SIMILAR

Copies the grounded TMDb **similar-movie** neighbours into the T2S layer. Both the source movie and each neighbour must exist in `T_WC_T2S_MOVIE`, so every stored neighbour is showable. Backlog: TMDB-MOVIE-PREPROCESS-027.

**Reads:** `T_WC_TMDB_MOVIE_SIMILAR`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_SIMILAR`

**Operations:** Same rebuild pattern as Process 11 (full rebuild into `_BUILD`, atomic `RENAME TABLE` swap, `_OLD` cleanup). Two `INNER JOIN`s to `T_WC_T2S_MOVIE` (source + neighbour) drop rows absent from the read-model; `ROW_NUMBER()` re-densifies the TMDb page-1 rank into `DISPLAY_ORDER`. Runs after Process 4 (T2S_MOVIE).

---

### Process 37 — T2S_MOVIE_RECOMMENDATION

Same as Process 36 for the behaviour-based **recommended-movie** neighbours. Backlog: TMDB-MOVIE-PREPROCESS-027.

**Reads:** `T_WC_TMDB_MOVIE_RECOMMENDATION`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_RECOMMENDATION`

**Operations:** Identical rebuild + double-join grounding + `ROW_NUMBER()` re-densify as Process 36, on `ID_MOVIE_RECOMMENDED`.

---

### Process 87, T2S_MOVIE_LIKE

"Movies like X": for each film with 10,000 IMDb votes or more, the 50 films most like it among the films with 5,000 votes or more, from the T2S topics the two share. The API reads it with one indexed read and applies the quality filter of the question itself. Backlog: TMDB-MOVIE-PREPROCESS-085. Code: `tmdb_preprocess_movie_like.py`, whose docstring gives the reason for each choice.

**Reads:** `T_WC_T2S_MOVIE` (`IMDB_VOTES`, `ADULT`), `T_WC_T2S_MOVIE_TOPIC` (both `SOURCE` values), `T_WC_T2S_TOPIC`, `T_WC_T2S_MOVIE_COLLECTION` and `T_WC_T2S_COLLECTION` (`COLLECTION_SOURCE = 'collection'`)
**Writes:** `T_WC_T2S_MOVIE_LIKE` (created by the first run), server variable `strtmdbmoviepreprocessmovielikestats`

**Operations:**
- A topic weighs `LN(pool size / films of the pool holding it)`, counted among the 5,000-vote pool, not the catalogue: mood keywords are common among well-known films, so they weigh little. Topics on more than 5 % of the pool are skipped.
- `SCORE` = weights of the shared topics / (weight sum of the candidate)^0.25; `TOPIC_SCORE` keeps the raw sum. Films sharing at least 3 topics come first; when there are fewer than 50, films sharing 2 fill the list below them (`SHARED_TOPIC_COUNT` = 2). Place topics (keywords classified `location`), family ties (`relationship`) and six plot devices (kidnapping, car accident, rescue, mission, death, airplane) weigh half; production facts (`production_meta`: based on true story, remake, aftercreditsstinger) are dropped. A tighter share cap would not catch them: they are rare (kidnapping is on 1.9 % of the pool). The first run divided by `SQRT(weight sum of each film)`, which ranked films with very few topics first (Brainstorm ahead of The Matrix for Inception). TMDb recommendations are not part of the score.
- `TOP_TOPIC_IDS`: the three shared topics that weigh most (the "because" of an answer). `IS_SAME_COLLECTION`: the two films are in the same TMDb saga.
- Computed in memory with numpy, written to `T_WC_T2S_MOVIE_LIKE_BUILD`, row count checked, then swapped in with `RENAME TABLE`.

---

### Process 38 — T2S_SERIE_SIMILAR

Series mirror of Process 36 (content-based similar series). Backlog: TMDB-MOVIE-PREPROCESS-028.

**Reads:** `T_WC_TMDB_SERIE_SIMILAR`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_SIMILAR`

**Operations:** Same rebuild pattern; two `INNER JOIN`s to `T_WC_T2S_SERIE` (source + neighbour). Runs after Process 5 (T2S_SERIE).

---

### Process 39 — T2S_SERIE_RECOMMENDATION

Series mirror of Process 37 (behaviour-based recommended series). Backlog: TMDB-MOVIE-PREPROCESS-028.

**Reads:** `T_WC_TMDB_SERIE_RECOMMENDATION`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_RECOMMENDATION`

**Operations:** Identical to Process 38, on `ID_SERIE_RECOMMENDED`.

---

### Process 13 — T2S_MOVIE_COMPANY

Copies movie↔company relations into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE_COMPANY`, `T_WC_T2S_MOVIE`, `T_WC_T2S_COMPANY`
**Writes:** `T_WC_T2S_MOVIE_COMPANY`

**Operations:** Full staging-table rebuild with atomic swap; validates existence of both `ID_MOVIE` and `ID_COMPANY` in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 14 — T2S_SERIE_COMPANY

Copies serie↔company relations into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_COMPANY`, `T_WC_T2S_SERIE`, `T_WC_T2S_COMPANY`
**Writes:** `T_WC_T2S_SERIE_COMPANY`

**Operations:** Same as Process 13 but for series.

---

### Process 15 — T2S_SERIE_NETWORK

Copies serie↔network relations into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_NETWORK`, `T_WC_T2S_SERIE`, `T_WC_T2S_NETWORK`
**Writes:** `T_WC_T2S_SERIE_NETWORK`

**Operations:** Full staging-table rebuild with atomic swap; validates existence of both `ID_SERIE` and `ID_NETWORK` in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 16 — T2S_MOVIE_PRODUCTION_COUNTRY

Copies movie production countries into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE_PRODUCTION_COUNTRY`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_PRODUCTION_COUNTRY`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_MOVIE` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 17 — T2S_SERIE_PRODUCTION_COUNTRY

Copies serie production countries into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_PRODUCTION_COUNTRY`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_PRODUCTION_COUNTRY`

**Operations:** Same as Process 16 but for series.

---

### Processes 85 and 86 — T2S_MOVIE_ORIGIN_COUNTRY, T2S_SERIE_ORIGIN_COUNTRY

Copies the work's own country (TMDb `origin_country`) into the T2S layer. The production countries also hold every country that co-financed a work (*A Separation* and *Hot Fuzz* have FR among theirs), so a nationality ("French films") is read from the origin country, not from them.

**Reads:** `T_WC_TMDB_MOVIE_ORIGIN_COUNTRY`, `T_WC_TMDB_SERIE_ORIGIN_COUNTRY` (written by tmdb-crawler), `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_MOVIE_ORIGIN_COUNTRY`, `T_WC_T2S_SERIE_ORIGIN_COUNTRY`

**Operations:** Same rebuild and swap as Processes 16 and 17. Skipped while the TMDb table does not exist (`doc/sql/migration-origin-country.sql` not run yet); the first swap creates the T2S table when the migration did not. Run order: right after 17.

---

### Process 18 — T2S_MOVIE_SPOKEN_LANGUAGE

Copies movie spoken languages into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE_SPOKEN_LANGUAGE`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_SPOKEN_LANGUAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_MOVIE` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 19 — T2S_SERIE_SPOKEN_LANGUAGE

Copies serie spoken languages into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_SPOKEN_LANGUAGE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_SPOKEN_LANGUAGE`

**Operations:** Same as Process 18 but for series.

---

### Process 20 — T2S_COMPANY_IMAGE

Copies company images into the T2S layer.

**Reads:** `T_WC_TMDB_COMPANY_IMAGE`, `T_WC_T2S_COMPANY`
**Writes:** `T_WC_T2S_COMPANY_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_COMPANY` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 21 — T2S_MOVIE_IMAGE

Copies movie images into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE_IMAGE`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_MOVIE` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 22 — T2S_NETWORK_IMAGE

Copies network images into the T2S layer.

**Reads:** `T_WC_TMDB_NETWORK_IMAGE`, `T_WC_T2S_NETWORK`
**Writes:** `T_WC_T2S_NETWORK_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_NETWORK` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 23 — T2S_PERSON_IMAGE

Copies person images into the T2S layer.

**Reads:** `T_WC_TMDB_PERSON_IMAGE`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_PERSON_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_PERSON` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 24 — T2S_SERIE_IMAGE

Copies serie images into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_IMAGE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_SERIE` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 25 — T2S_MOVIE_VIDEO

Copies movie videos into the T2S layer.

**Reads:** `T_WC_TMDB_MOVIE_VIDEO`, `T_WC_T2S_MOVIE`
**Writes:** `T_WC_T2S_MOVIE_VIDEO`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_MOVIE` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 26 — T2S_SERIE_VIDEO

Copies serie videos into the T2S layer.

**Reads:** `T_WC_TMDB_SERIE_VIDEO`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SERIE_VIDEO`

**Operations:** Same as Process 25 but for series.

---

### Process 27 — T2S_SEASON

Copies TV season records from `T_WC_TMDB_SEASON` into the T2S layer, gated by membership of the parent series in `T_WC_T2S_SERIE`.

**Reads:** `T_WC_TMDB_SEASON`, `T_WC_T2S_SERIE`, `T_WC_IMDB_MOVIE_RATING_IMPORT`
**Writes:** `T_WC_T2S_SEASON`

**Filter:** `ID_SERIE` exists in `T_WC_T2S_SERIE`

**Incremental selection (watermark).** The base copy re-processes a season when **either** its own source `TIM_UPDATED` advanced since the **last successful run**, **or** its parent series `TIM_UPDATED` advanced — a parent series newly qualifying for T2S bumps its own `TIM_UPDATED` but not the season's, so both are checked to stay correct. The watermark is the previous run's start time, stored in `strtmdbmoviepreprocesst2sseasonlastrun` and written **only after the run completes** (a crash leaves the old watermark so the failed window retries); the first run (empty watermark) falls back to a full scan. A look-back buffer (`lngt2sseasonlookbackminutes`, default **60 min**) absorbs clock skew; re-processing is an idempotent upsert.

**Operations:**
- Base copy: `INSERT … ON DUPLICATE KEY UPDATE` for ~22 fields (renames `TITLE` → `SEASON_TITLE`; drops crawler-only `TIM_*_COMPLETED` flags), processed in chunks of 5000 by `ID_SEASON` range and restricted to the incremental change-set. The parent series membership gate is enforced with an `INNER JOIN` to `T_WC_T2S_SERIE` (previously an `IN (SELECT …)` subquery).
- **Enrichment** (`IMDB_RATING`, `IMDB_RATING_WEIGHTED` from `T_WC_IMDB_MOVIE_RATING_IMPORT` via `ID_IMDB` join, for seasons that carry an IMDb id): full-table set-based UPDATEs run **once per run** (previously per chunk), with the global IMDb weighted-rating average computed once up-front instead of via a per-chunk `CROSS JOIN`. In practice almost no season carries an IMDb id, because **IMDb rates titles and episodes but never seasons**, so these two columns are filled for real by the **season rollup at the end of Process 28** (see below), which derives them from the season's episodes. That rollup runs in 28 and not here precisely because 27 executes *before* 28: computing it here would average the previous run's episode ratings and stay one run behind forever.
- **Stale delete:** a single full-table anti-join removes seasons gone from source or whose parent series is no longer in T2S. Runs every run regardless of the watermark.

---

### Process 28 — T2S_EPISODE

Copies TV episode records from `T_WC_TMDB_EPISODE` into the T2S layer, gated by membership of the parent series and season.

**Reads:** `T_WC_TMDB_EPISODE`, `T_WC_T2S_SERIE`, `T_WC_T2S_SEASON`, `T_WC_IMDB_MOVIE_RATING_IMPORT`
**Writes:** `T_WC_T2S_EPISODE`

**Filter:** `ID_SERIE` exists in `T_WC_T2S_SERIE` AND `ID_SEASON` exists in `T_WC_T2S_SEASON`

**Incremental selection (watermark).** The base copy re-processes an episode when **either** its own source `TIM_UPDATED` advanced since the **last successful run**, **or** its parent series / season `TIM_UPDATED` advanced — a parent newly qualifying for T2S bumps its own `TIM_UPDATED` but not the episode's, so all three are checked to stay correct. The watermark is the previous run's start time, stored in `strtmdbmoviepreprocesst2sepisodelastrun` and written **only after the run completes**; the first run (empty watermark) falls back to a full scan. A look-back buffer (`lngt2sepisodelookbackminutes`, default **60 min**) absorbs clock skew.

**Operations:**
- Base copy: `INSERT … ON DUPLICATE KEY UPDATE` for ~27 fields (renames `TITLE` → `EPISODE_TITLE`; drops crawler-only `TIM_*_COMPLETED` flags), processed in chunks of 5000 by `ID_EPISODE` range and restricted to the incremental change-set. The parent series/season membership gate is enforced with `INNER JOIN`s to `T_WC_T2S_SERIE` / `T_WC_T2S_SEASON` (previously `IN (SELECT …)` subqueries).
- Enriches `IMDB_RATING`, `IMDB_VOTES` and `IMDB_RATING_WEIGHTED` from `T_WC_IMDB_MOVIE_RATING_IMPORT` (most episodes lack an `ID_IMDB`, so this populates a sparse minority: measured coverage 2026-07-26 is ~6 % of episodes aired in 2024, ~5 % in 2025, ~4 % in 2026, the denominator being saturated with daily soaps and local productions that carry no IMDb id) — set-based UPDATEs covering the **whole table once per run**, because the IMDb source changes independently of an episode's `TIM_UPDATED`, with the global IMDb weighted-rating average computed once up-front instead of via a per-chunk `CROSS JOIN`. Since **TMDB-MOVIE-PREPROCESS-033** these passes are **chunked by `ID_EPISODE` range** (5000, same granularity as the base copy): coverage is identical, only the transaction size changes, so a table in the millions of rows no longer holds one long write lock. `IMDB_VOTES` is carried next to the rating because a rating alone is not interpretable on an episode (9.3 on 43 000 votes and 9.3 on 12 votes are different claims) and because consumers need it to prefer the IMDb figure over the far thinner TMDb `VOTE_COUNT`. The column is added idempotently (`ADD COLUMN IF NOT EXISTS`) at the start of the process, so the step self-installs and stays safe to re-run.
- **Stale delete:** a single full-table anti-join removes episodes gone from source or whose parent series/season is no longer in T2S. Runs every run regardless of the watermark.
- **Season rollup** (**TMDB-MOVIE-PREPROCESS-034**), the last step of the process, writing to `T_WC_T2S_SEASON`: derives each season's IMDb rating from its own episodes, since IMDb never rates seasons. `IMDB_RATING` is the **plain mean** of the season's rated episodes, deliberately not vote-weighted (opening episodes are always the most watched, so vote-weighting would systematically over-represent the start of a season). `IMDB_RATING_WEIGHTED` applies the **same bayesian shrinkage** as movies, series and episodes to that mean, using the season's summed episode votes as the vote mass, so the column keeps one meaning across every entity type and cross-type sorts stay valid. Episodes with no rating are excluded rather than counted as zero, so a season still airing is scored on the episodes actually aired and rated; both aggregates use the same episode population. Chunked by `ID_SEASON` range (5000). Worked example, House of the Dragon season 3 on 2026-07-27 with five of eight episodes rated: mean **8.42** over 158 010 votes, shrunk to roughly **8.24**. Known edge, not handled: a season whose episodes all lose their ratings keeps its last computed value, since the pass is an `INNER JOIN` and never resets.

---

### Process 29 — T2S_PERSON_SEASON

Links persons to seasons in the T2S layer (cast, crew, aggregate-credits roles), validating that person, series, and season all exist in T2S.

**Reads:** `T_WC_TMDB_PERSON_SEASON`, `T_WC_T2S_PERSON`, `T_WC_T2S_SERIE`, `T_WC_T2S_SEASON`
**Writes:** `T_WC_T2S_PERSON_SEASON`

**Operations:**
- Processes in chunks of 1000 records by `ID_TMDB_PERSON_SEASON` range.
- `INSERT … ON DUPLICATE KEY UPDATE` for credit fields: type, character, department, job, `TOTAL_EPISODE_COUNT`, display order.
- The target row id is the source `ID_TMDB_PERSON_SEASON` (same convention as Processes 9 / 10).
- Deletes stale records within processed ranges.

---

### Process 31 — T2S_PERSON_EPISODE

Links persons to episodes in the T2S layer (cast, crew, guest stars), validating that person, series, season, and episode all exist in T2S.

**Reads:** `T_WC_TMDB_PERSON_EPISODE`, `T_WC_T2S_PERSON`, `T_WC_T2S_SERIE`, `T_WC_T2S_SEASON`, `T_WC_T2S_EPISODE`
**Writes:** `T_WC_T2S_PERSON_EPISODE`

**Operations:**
- Same pattern as Process 29, with the four-way FK existence gate.
- Carries `CREDIT_TYPE ∈ {cast, crew, guest}`.

---

### Process 32 — T2S_SEASON_IMAGE

Copies season images (posters, backdrops) into the T2S layer.

**Reads:** `T_WC_TMDB_SEASON_IMAGE`, `T_WC_T2S_SEASON`
**Writes:** `T_WC_T2S_SEASON_IMAGE`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_SEASON` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 33 — T2S_EPISODE_IMAGE

Copies episode stills into the T2S layer.

**Reads:** `T_WC_TMDB_EPISODE_IMAGE`, `T_WC_T2S_EPISODE`
**Writes:** `T_WC_T2S_EPISODE_IMAGE`

**Operations:** Same as Process 32 but for episodes; validates `ID_EPISODE` exists in T2S.

---

### Process 34 — T2S_SEASON_VIDEO

Copies season videos (trailers, clips) into the T2S layer.

**Reads:** `T_WC_TMDB_SEASON_VIDEO`, `T_WC_T2S_SEASON`
**Writes:** `T_WC_T2S_SEASON_VIDEO`

**Operations:** Full staging-table rebuild with atomic swap; validates `ID_SEASON` exists in T2S; automatically drops the previous `_OLD` table after a successful swap.

---

### Process 35 — T2S_EPISODE_VIDEO

Copies episode videos into the T2S layer.

**Reads:** `T_WC_TMDB_EPISODE_VIDEO`, `T_WC_T2S_EPISODE`
**Writes:** `T_WC_T2S_EPISODE_VIDEO`

**Operations:** Same as Process 34 but for episodes; validates `ID_EPISODE` exists in T2S.

---

### Process 50 - T2S_GENRE

Copies the TMDb genre vocabulary and its translations into the T2S layer, under T2S column names (TMDB-MOVIE-PREPROCESS-053), so `fastapi-text2sql` no longer reads the TMDb reference tables (FASTAPI-TEXT2SQL-313).

**Reads:** `T_WC_TMDB_GENRE`, `T_WC_TMDB_GENRE_LANG`
**Writes:** `T_WC_T2S_GENRE` (`ID_GENRE`, `GENRE_NAME`, `APPLIES_TO_MOVIE`, `APPLIES_TO_SERIE`), `T_WC_T2S_GENRE_LANG` (`ID_ROW`, `ID_GENRE`, `LANG`, `GENRE_NAME`)

**Filter:** none; `APPLIES_TO_MOVIE` / `APPLIES_TO_SERIE` carry the movie and series scopes.

**Operations:** The source's legacy lowercase `id` / `name` become `ID_GENRE` / `GENRE_NAME`; `ID_ROW` of the translations is kept. Both tables are created if missing (first run), then kept in step by `INSERT … ON DUPLICATE KEY UPDATE` followed by the deletion of the rows gone from the source. **Never a rebuild, a `TRUNCATE` or a table swap** (Philippe, 2026-10-04): a query on `T_WC_T2S_GENRE` must always find the table and its rows, at any moment of the run. Runs right before Processes 11 and 12 in `main`, so the genre junctions and their reference are refreshed in the same pass.

---

### Process 51 - T2S_PERSON_ALSO_KNOWN_AS

Copies the person aliases of the T2S persons only (TMDB-MOVIE-PREPROCESS-054). The source holds the aliases of every TMDb person; `fastapi-text2sql` resolves names against them, so an alias of a person outside `T_WC_T2S_PERSON` could win a match that the generated SQL would never find.

**Reads:** `T_WC_TMDB_PERSON_ALSO_KNOWN_AS` (written and normalized by `tmdb-person-preprocess`, Process 2), `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_PERSON_ALSO_KNOWN_AS`

**Filter:** `ID_PERSON` exists in `T_WC_T2S_PERSON`

**Operations:** Same columns as the source, `ID_ROW` kept (the API uses it as the row id). `PERSON_NAME_NORM` / `PERSON_NAME_KEY` are generated columns with the same expressions as the source, recomputed by MariaDB rather than copied. The table is created if missing, then fully rebuilt through a `*_BUILD` table and an atomic `RENAME TABLE` swap. The `_BUILD` table is created from the DDL written in the code, not `LIKE` the live table, so a change to the generated columns reaches the live table at the next run without a manual drop. Since TMDB-PERSON-PREPROCESS-008 the `PERSON_NAME_NORM` class is `[^\p{L}\p{M}\p{N} ]+`: combining marks are kept, because in Devanagari, Thai, Kannada and the other abugidas the vowels are marks, and dropping them split every word. Runs right after Process 6 in `main`, so the gate is the `T_WC_T2S_PERSON` of the same run. The log prints how many aliases were kept out of the source total.

**Wikidata aliases (TMDB-MOVIE-PREPROCESS-070, FASTAPI-TEXT2SQL-293).** After the TMDb rows, the aliases of `T_WC_WIKIDATA_PERSON.ALIASES_JSON` (en, fr) of each T2S person linked by `ID_WIKIDATA` go into the same `_BUILD` table with `ALIAS_SOURCE = 'wikidata'` (the TMDb rows carry `'tmdb'`, the column default), so the person resolver of `fastapi-text2sql` finds birth names, pseudonyms and other spellings TMDb does not list. `f_personaliaswikidatainsert` (`tmdb_preprocess_helpers.py`) leaves out, in this order: a form whose `PERSON_NAME_KEY` the person already holds (main name or TMDb alias), one word for a name of several, a form with no capital letter, a form with a lowercase descriptor word (`singer`, `actrice`…), and a form that is the main name of another T2S person; two forms of one person with the same key keep one row. Their `ID_ROW` starts at 1,000,000,000 and is renumbered at every run. While wikidata-crawler loads (`f_wikidataloadbusy`), the Wikidata rows of the served table are carried over instead. A failure of this part is logged, stored in `strtmdbmoviepreprocesspersonaliaswikidataerror`, and the table is swapped with the TMDb rows only. Measured before the first run: `doc/sql/check-293-person-wikidata-alias-collisions-20261105.txt` (about 109,000 new aliases for 74,000 persons); dry run of the exact statements: `doc/sql/check-070-person-wikidata-alias-dry-run.sql`, generated from the helper.

---

### Process 52 - T2S_TITLE_ALIAS

Builds the movie and series title aliases (TMDB-MOVIE-PREPROCESS-069): the second table of a two-level title resolution in `fastapi-text2sql`, as `T_WC_T2S_PERSON_ALSO_KNOWN_AS` is for person names (FASTAPI-TEXT2SQL-360). The API looks a title up in `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` first, and in these tables only when that misses.

**Reads:** `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_WIKIDATA_MOVIE`, `T_WC_WIKIDATA_SERIE` (`LABELS_JSON`, `ALIASES_JSON`), `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_STRING_VALUE` (P1476, read by wikidata-crawler since WIKIDATA-CRAWLER-031)
**Writes:** `T_WC_T2S_MOVIE_TITLE_ALIAS`, `T_WC_T2S_SERIE_TITLE_ALIAS`

**Forms, in this order:** the Wikidata title P1476 (every language, `LANG_CODE` from the statement, deprecated rank left out), the labels in en, fr and mul, the aliases in en and fr (one row per array element, through `JSON_TABLE`). `ALIAS_SOURCE` says which: `title`, `label`, `alias`.

**Filter:** a living T2S row linked by `ID_WIKIDATA`, and a form different from the three TMDb titles of the row (`MOVIE_TITLE`, `MOVIE_TITLE_FR`, `ORIGINAL_TITLE`, and their series twins). The comparison runs in `utf8mb4_unicode_ci`, so case and accents do not count, as in the SQL the API generates; every form is converted to that collation first. The unique key (`ID_MOVIE`, `TITLE`), in the same collation, drops the duplicates across sources, the first source inserted winning.

**Operations:** full rebuild of each table in a `*_BUILD` copy created from `STR_TITLE_ALIAS_DDL` (`tmdb_preprocess_helpers.py`), then an atomic `RENAME TABLE` swap. `TITLE_NORM` / `TITLE_KEY` are generated with the expressions of `PERSON_NAME_NORM` / `PERSON_NAME_KEY`. `ID_ROW` is renumbered at every run: consumers key on `ID_MOVIE` / `ID_SERIE`, never on it. Skips itself behind `f_wikidataloadbusy()` while wikidata-crawler writes the Wikidata tables (-063), keeping the previous tables; reason in `strtmdbmoviepreprocesstitlealiasskipped`, last error in `strtmdbmoviepreprocesstitlealiaserror`. Preview without writing: `doc/sql/check-069-title-alias-preview.sql`.

---

### Process 60 — Link Wikidata items to topics

Links TMDb keywords to Wikidata items before process `3` builds `T_WC_T2S_TOPIC`, and spreads the work over rolling daily batches.

> **Decoupled from the main run.** This process is network-bound and rate-limited (~3h45m) and is **not** part of the `main` scope. It runs under the `wikidata-topics` scope as a separately scheduled container (`TMDB_PREPROCESS_SCOPE=wikidata-topics`, see Docker → "Decoupled Wikidata-topics job"). It writes only `T_WC_TMDB_KEYWORD.ID_WIKIDATA`, which Process 3 reads on its own rolling cadence, so the two stay correct without running in the same invocation.

**Reads:** `T_WC_TMDB_KEYWORD`, Wikipedia API, Wikidata API
**Writes:** `T_WC_TMDB_KEYWORD`

**Selection strategy:**
- Processes up to `3000` keywords per run.
- Selects rows where `NAME` is not null/empty.
- Orders by `TIM_WIKIPEDIA_SEARCH ASC, ID_KEYWORD ASC` so never-checked and oldest-checked keywords are processed first.
- Updates `TIM_WIKIPEDIA_SEARCH` for matched, unmatched, and exception cases so the batch rotates across the full keyword table over time.

**Operations:**
- Searches Wikipedia candidates for each keyword and resolves the selected page to a Wikidata item.
- Validates the Wikidata entity type against a blocked `P31` set to reject media-work entity classes that should not become generic topics.
- Stores the matched Wikidata ID, English Wikidata label, and match confidence on `T_WC_TMDB_KEYWORD`.
- Persists the last attempted search timestamp in `TIM_WIKIPEDIA_SEARCH` even when no match is found or a request fails.
- Uses a throttled Wikimedia request wrapper with retry/backoff on HTTP `429` responses.

**Updated columns on `T_WC_TMDB_KEYWORD`:**
- `ID_WIKIDATA`
- `WIKIDATA_LABEL`
- `CONFIDENCE`
- `TIM_WIKIPEDIA_SEARCH`

---

### Process 62 — Link Wikidata items to T2S technical

Backfills `ID_WIKIDATA` on `T_WC_T2S_TECHNICAL` by searching Wikipedia for each technical entity's `DESCRIPTION` and resolving the matched page to a Wikidata item. Also enriches rows whose `ID_WIKIDATA` was set manually (or by a legacy process) but whose `WIKIDATA_LABEL` is still empty. Runs immediately after process `2` so downstream consumers see fresh Wikidata IDs within the same run.

**Reads:** `T_WC_T2S_TECHNICAL`, Wikipedia API, Wikidata API
**Writes:** `T_WC_T2S_TECHNICAL`

**Selection strategy:**
- Selects rows where `DESCRIPTION` is not null/empty and `DELETED` is null or `0`, and either
    - `ID_WIKIDATA` is null/empty (linking branch), or
    - `ID_WIKIDATA` is set but `WIKIDATA_LABEL` is null/empty (enrichment branch for pre-existing manual links).
- Orders by `TIM_WIKIPEDIA_SEARCH ASC, ID_TECHNICAL ASC` so never-checked and oldest-checked rows are processed first.
- Updates `TIM_WIKIPEDIA_SEARCH` for matched, unmatched, and exception cases so no-match rows do not block the queue on retry.

**Operations:**
- **Linking branch** (`ID_WIKIDATA` empty) — reuses the topic-linking helper (`f_linktmdbkeywordtowikidata`) so the candidate search, page resolution, and `P31` blocked-types filter behave identically to Process 60. Stores the matched Wikidata ID, English Wikidata label, and match confidence (the fuzzy score returned by the helper).
- **Enrichment branch** (`ID_WIKIDATA` already set) — trusts the existing QID, skips the Wikipedia search, and calls `f_wikidataentitysummary` directly to fetch the English label. Stores `WIKIDATA_LABEL` and `CONFIDENCE = 1.0` (trusted manual link). The `P31` blocked-types filter is intentionally bypassed for these rows because a human chose the QID on purpose.
- Persists the last attempted search timestamp in `TIM_WIKIPEDIA_SEARCH` even when no label is resolved or a request fails.
- Uses the shared throttled Wikimedia request wrapper with retry/backoff on HTTP `429` responses.

**Updated columns on `T_WC_T2S_TECHNICAL`:**
- `ID_WIKIDATA`
- `WIKIDATA_LABEL`
- `CONFIDENCE`
- `TIM_WIKIPEDIA_SEARCH`

> If you are upgrading an existing database, run:
> ```sql
> ALTER TABLE T_WC_T2S_TECHNICAL
>   ADD COLUMN WIKIDATA_LABEL varchar(255) DEFAULT NULL AFTER ID_WIKIDATA,
>   ADD COLUMN CONFIDENCE double DEFAULT NULL AFTER WIKIDATA_LABEL,
>   ADD COLUMN TIM_WIKIPEDIA_SEARCH datetime DEFAULT NULL AFTER CONFIDENCE;
> ```

---

### Process 30 — TMDB_MOVIE_LANG_META

Generates language-specific, NLP-preprocessed metadata for movies. Runs daily or every Wednesday.

**Reads:** `T_WC_TMDB_MOVIE`, `T_WC_TMDB_MOVIE_LANG`, `T_WC_TMDB_KEYWORD`, `T_WC_WIKIDATA_ITEM_V1`
**Writes:** `T_WC_TMDB_MOVIE_LANG_META`, `T_WC_TMDB_MOVIE_LANG_PREPROCESSED`

**Filter:** `ID_IMDB` and `ID_WIKIDATA` both not null/empty

**Operations:**
- For each movie, retrieves localised title and overview.
- Lemmatised keywords and overview text using the French spaCy model (`fr_core_news_lg`). _(Removed — the spaCy dependency is no longer part of this project.)_
- Processes format line technical specs.
- Inserts normalised, language-specific records into `T_WC_TMDB_MOVIE_LANG_META`.
- Inserts preprocessed text into `T_WC_TMDB_MOVIE_LANG_PREPROCESSED` for similarity analysis.

---

### Process 40 — T2S_ITEM

Copies Wikidata item records (English + French labels) into the T2S layer.

**Reads:** `T_WC_WIKIDATA_ITEM_V1`
**Writes:** `T_WC_T2S_ITEM`

**Operations:**
- Rebuilds the full target in `T_WC_T2S_ITEM_BUILD` from `T_WC_WIKIDATA_ITEM_V1`.
- Preserves `WIKIPEDIA_IMAGE_PATH` and `INSTANCE_OF` from the English Wikidata source rows.
- Applies French-label enrichment to the build table before the atomic rename swap.
- Atomically swaps the build table into place and automatically drops `T_WC_T2S_ITEM_OLD` after a successful swap.

---

### Process 41 — T2S_COLLECTION

Populates `T_WC_T2S_COLLECTION` from TMDb lists and collections, with linked movies and series.

**Reads:** `T_WC_TMDB_LIST`, `T_WC_TMDB_LIST_LANG`, `T_WC_TMDB_COLLECTION`, `T_WC_TMDB_COLLECTION_LANG`, `T_WC_CUSTOM_LIST` (TARGET_TABLE = 2), `T_WC_TMDB_MOVIE`, `T_WC_TMDB_SERIE`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_COLLECTION`, `T_WC_T2S_MOVIE_COLLECTION`, `T_WC_T2S_SERIE_COLLECTION`

**Subprocesses:** `en-list`, `fr-list`, `en-collection`, `fr-collection`, `custom-collection`

**Operations:**
- For each list/collection record, queries associated movies and series filtered by `ADULT = 0` and `ID_WIKIDATA IS NOT NULL`.
- **en-list / fr-list:** Movie links in `T_WC_T2S_MOVIE_COLLECTION` are written in `DAT_RELEASE ASC` order; series links in `T_WC_T2S_SERIE_COLLECTION` are written in `DAT_FIRST_AIR DESC` order.
- **en-collection / fr-collection:** Movie links in `T_WC_T2S_MOVIE_COLLECTION` are written in `DAT_RELEASE ASC` order.
- **custom-collection:** Processes records from `T_WC_CUSTOM_LIST` where `TARGET_TABLE = 2`. Elements are resolved using up to four cumulative mechanisms:
  - **Mechanism 1 (IMDb list):** Parses `tt\d+` IDs from the `ID_IMDB_LIST` field; preserves input order via SQL `FIELD()`.
  - **Mechanism 2 (Wikidata):** Extracts a `P\d+` property and `Q\d+` item from `WIKIDATA_PROPERTIES`; joins against the V2 statements (`T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE`, deprecated rank excluded).
  - **Mechanism 3 (TMDb keyword):** Parses `T_WC_TMDB_KEYWORD.NAME = '...'` from `TMDB_ELEMENTS`; joins against `T_WC_TMDB_MOVIE_KEYWORD` / `T_WC_TMDB_SERIE_KEYWORD`.
  - **Mechanism 4 (external-id property, TMDB-MOVIE-PREPROCESS-044):** `WIKIDATA_PROPERTIES` markers `ID:P…` / `ORDER:P…`: membership by the presence of that external-id property, read in the **V2** statements; `ORDER:P…` pours a numeric property into `ORIGINAL_ORDER`. The markers are read and **removed** before the mechanism-2 parse, so a lone `Q…` left beside them keeps an illustrative role (`ID_WIKIDATA`, Wikipedia image) without waking mechanism 2. Wired into Process 41 only for now; `f_customexternalidsourcesql` is entity-agnostic (`movie` / `serie`), so 42 and 45 take two lines each when needed.
- **custom-collection configuration notes:** only rows with `DELETED = 0` are read (`TARGET_TABLE` routes them: `1` list → 42, `2` collection → 41, `3` group → 43, `4` movement → 45). `DISPLAY_ORDER` in `T_WC_T2S_MOVIE_COLLECTION` / `_SERIE_COLLECTION` is just a 1..N counter following `SORT_BY` (default `4`; `1`/`2` put NULL `ORIGINAL_ORDER` last). A catalogue numbered by its publisher therefore needs no new sort code: `ORDER:P…` plus `SORT_BY = 1`. Worked example, the Criterion Collection: `WIKIDATA_PROPERTIES = 'ID:P9584 ORDER:P12279 Q1204187'`, `SORT_BY = 1`, `TARGET_TABLE = 2` (`P9584` the criterion.com film id for membership, `P12279` the spine number for order, `Q1204187` the company item for `ID_WIKIDATA` and the image). Reconciliation is built in: titles that stopped matching are deleted, a collection falling to one element or none is dropped, and rows whose custom list vanished are purged. `TMDB_TARGET_RECORD` (`ID_COLLECTION = n` / `ID_LIST = n`) pushes the members into an existing TMDb collection instead of creating one, additively and without deletion.
- **custom-collection ordering:** `SORT_BY` controls display order for both movies and series:
  - `1` = original IMDb list order ascending
  - `2` = original IMDb list order descending
  - `3` = `IMDB_RATING_WEIGHTED` ascending
  - `4` = `IMDB_RATING_WEIGHTED` descending
  - `5` = release date ascending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
  - `6` = release date descending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
- **custom-collection rating source:** `IMDB_RATING_WEIGHTED` is read from `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` for score-based ordering, while release dates and IMDb IDs still come from `T_WC_TMDB_MOVIE` / `T_WC_TMDB_SERIE`.
- When a custom collection resolves a Wikidata `Q...` item, `ID_WIKIDATA` and `WIKIPEDIA_IMAGE_PATH` are populated using the shared helper lookup across Wikidata item/movie/serie/person tables.
- Inserts/updates the collection record, then upserts linked movie and serie entries with sequential display order based on the SQL result order.
- Skips records with fewer than 2 total elements; deletes any existing record for those.
- Post-processing: updates `IMDB_RATING` and `IMDB_RATING_WEIGHTED` on `T_WC_T2S_COLLECTION` from linked movies.
- Full stale delete: removes `T_WC_T2S_COLLECTION` rows whose source record is no longer present in the corresponding TMDb source table or `T_WC_CUSTOM_LIST`.

---

### Process 42 — T2S_LIST

Populates `T_WC_T2S_LIST` from TMDb lists and custom lists, with linked movies and series.

**Reads:** `T_WC_TMDB_LIST`, `T_WC_TMDB_LIST_LANG`, `T_WC_CUSTOM_LIST` (TARGET_TABLE = 1), `T_WC_TMDB_MOVIE`, `T_WC_TMDB_SERIE`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_LIST`, `T_WC_T2S_MOVIE_LIST`, `T_WC_T2S_SERIE_LIST`

**Subprocesses:** `en-list`, `fr-list`, `custom-list`, `list-delete`

**Operations:**
- **en-list / fr-list:** Copies TMDb lists (English and French) with their linked movies and series.
- **custom-list:** Processes records from `T_WC_CUSTOM_LIST` where `TARGET_TABLE = 1`. Elements are resolved using up to three cumulative mechanisms:
  - **Mechanism 1 (IMDb list):** Parses `tt\d+` IDs from the `ID_IMDB_LIST` field; preserves input order via SQL `FIELD()`.
  - **Mechanism 2 (Wikidata):** Extracts a `P\d+` property and `Q\d+` item from `WIKIDATA_PROPERTIES`; joins against the V2 statements (`T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE`, deprecated rank excluded).
  - **Mechanism 3 (TMDb keyword):** Parses `T_WC_TMDB_KEYWORD.NAME = '...'` from `TMDB_ELEMENTS`; joins against `T_WC_TMDB_MOVIE_KEYWORD` / `T_WC_TMDB_SERIE_KEYWORD`.
- **custom-list ordering:** `SORT_BY` controls display order for both movies and series:
  - `1` = original IMDb list order ascending
  - `2` = original IMDb list order descending
  - `3` = `IMDB_RATING_WEIGHTED` ascending
  - `4` = `IMDB_RATING_WEIGHTED` descending
  - `5` = release date ascending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
  - `6` = release date descending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
- When multiple mechanisms match, results are combined with `UNION ALL`, deduplicated by element ID, and ordered according to `SORT_BY`.
- **custom-list rating source:** `IMDB_RATING_WEIGHTED` is read from `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` for score-based ordering, while release dates and IMDb IDs still come from `T_WC_TMDB_MOVIE` / `T_WC_TMDB_SERIE`.
- **list-delete:** Removes list records that no longer have a corresponding source entry.
- All mechanisms apply filter: `ADULT = 0 AND ID_WIKIDATA IS NOT NULL AND ID_WIKIDATA <> ''`.
- When a custom list resolves a Wikidata `Q...` item, `ID_WIKIDATA` and `WIKIPEDIA_IMAGE_PATH` are populated using the shared helper lookup across Wikidata item/movie/serie/person tables.
- Post-processing: updates `IMDB_RATING` and `IMDB_RATING_WEIGHTED` on `T_WC_T2S_LIST` from linked movies.

---

### Process 43 — T2S_GROUP

Builds person groups from Wikidata membership, employment, and sports-team relationships, and from custom group definitions.

**Reads:** `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (V2), `T_WC_WIKIDATA_PERSON`, `T_WC_WIKIDATA_ITEM` / `T_WC_WIKIDATA_ITEM_V1` (labels), `T_WC_CUSTOM_LIST` (TARGET_TABLE = 3), `T_WC_TMDB_PERSON`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_GROUP`, `T_WC_T2S_PERSON_GROUP`

**Subprocesses / Wikidata properties:**
- `en-group` → P463 (member of)
- `en-employer` → P108 (employer)
- `sport-team` → P54 (member of sports team)
- `custom-group` → `T_WC_CUSTOM_LIST` (TARGET_TABLE = 3)

**Selection strategy (pre-filter).** The Wikidata sub-processes (`en-group`/P463, `en-employer`/P108, `sport-team`/P54) do **not** iterate every distinct item value of the property. P463 ("member of") alone resolves to hundreds of thousands of distinct items, the overwhelming majority of which link to 0 or 1 tracked TMDb person and would only be deleted as singletons. The driving query therefore pre-filters to **items that resolve to ≥ 2 linked TMDb persons**, mirroring the per-item person join (`T_WC_TMDB_PERSON ⋈ T_WC_WIKIDATA_PERSON ⋈ T_WC_WIKIDATA_STATEMENT ⋈ T_WC_WIKIDATA_ITEM_VALUE`) and the group-creation gate (`f_persondrivingsql()` in `tmdb_preprocess_helpers.py`):

```sql
SELECT pv.ID_ITEM
FROM T_WC_WIKIDATA_STATEMENT sp
JOIN T_WC_WIKIDATA_ITEM_VALUE pv ON pv.ID_STATEMENT = sp.ID_STATEMENT
INNER JOIN T_WC_TMDB_PERSON ON T_WC_TMDB_PERSON.ID_WIKIDATA = sp.ID_WIKIDATA
INNER JOIN T_WC_WIKIDATA_PERSON ON T_WC_TMDB_PERSON.ID_WIKIDATA = T_WC_WIKIDATA_PERSON.ID_WIKIDATA
WHERE sp.ID_PROPERTY = '<P463|P108|P54>'
AND (sp.`RANK` IS NULL OR sp.`RANK` <> 'deprecated')
GROUP BY pv.ID_ITEM
HAVING COUNT(DISTINCT T_WC_TMDB_PERSON.ID_PERSON) >= 2
ORDER BY pv.ID_ITEM ASC
```

This is a pure performance change — the output set is unchanged because the previous per-item code already deleted any group resolving to < 2 persons.

**Operations:**
- For each Wikidata property/item pair, retrieves the item's English and French labels and description; `WIKIPEDIA_IMAGE_PATH` is resolved through the shared helper lookup.
- Inserts/updates `T_WC_T2S_GROUP`.
- Queries persons linked to the item via Wikidata (ordered by popularity) and upserts into `T_WC_T2S_PERSON_GROUP`.
- **custom-group:** Builds groups from `T_WC_CUSTOM_LIST` (TARGET_TABLE = 3) and resolves member persons using up to three cumulative mechanisms (IMDb list `nm\d+`, Wikidata property/item, or a TMDb person name expression).
- When a custom group resolves a Wikidata `Q...` item, `ID_WIKIDATA` is set from that item and `WIKIPEDIA_IMAGE_PATH` is populated through the same helper lookup.
- **custom-group ordering:** `SORT_BY` controls display order for persons:
  - `1` = original IMDb list order ascending
  - `2` = original IMDb list order descending
  - `3` = `IMDB_RATING`/`POPULARITY` ascending
  - `4` = `IMDB_RATING`/`POPULARITY` descending
  - `5` = `DAT_RELEASE`/`BIRTHDAY` ascending
  - `6` = `DAT_RELEASE`/`BIRTHDAY` descending
- Full stale delete: removes custom groups whose source record no longer exists in `T_WC_CUSTOM_LIST`, and removes Wikidata-sourced groups whose item no longer resolves to ≥ 2 linked TMDb persons (a count-based delete that is the inverse of the pre-filter, so it also cleans up groups that degraded from ≥ 2 to < 2 persons since the last run).

---

### Process 83 - T2S_CHARACTER_JUDGE

The model step of the characters (TMDB-MOVIE-PREPROCESS-079), module `tmdb_preprocess_character_judge.py`. Runs before 82, in `main` and in `characters`. Claude Haiku 5.5 answers, through the Message Batches API (half price, answers within 24 hours), the two questions the rules of 82 cannot settle: **fold**, is an item 82 folded into a character the same character in another version (Brainiac 5 is not Brainiac); **spread**, is a cast credit spelled as a resolvable name of a character, in a work the character has no link to, this character ("Napoléon Ier" in Kolberg is Napoleon, "Bonaparte" in The Expendables 3 is not). Claude Opus 5.5 answers every fold and one spread question in 80, to measure the agreement.

**Each run** collects the batches sent by the run before, then sends the questions that are new, changed (SHA-256 of the prompt version and the facts) or failed. One row per question and model in `T_WC_T2S_CHARACTER_VERDICT` (`doc/sql/migration-079-character-verdict.sql`, applied by hand; 83 skips while it is missing). First run, 2026-12: 683 folds and 25,320 spread questions, about 5 USD with the Opus sample. Variables: `ANTHROPIC_API_KEY` (skip without it), `CHARACTER_JUDGE_MAX_PER_RUN` (default 30,000 questions), `CHARACTER_JUDGE_DRY_RUN=1` (counts, sends nothing). Server variables `strtmdbmoviepreprocesscharacterjudgesummary` and `...skipreason`.

**Applied by 82** only for the kinds listed in `ARR_CHARACTER_VERDICT_APPLIED` (`tmdb_preprocess_characters.py`), empty until the agreement with Opus is measured (`doc/sql/check-079-character-verdicts.sql`): a fold judged `different` gives the item back its own character; a credit judged `yes` becomes a link with `LINK_SOURCE = 'model'`. Tests: `test-079-judge-questions.py` writes the read-only test of 83's queries; `test-079-character-build.py` plays the verdict steps with four known verdicts.

### Process 82 - T2S_CHARACTER

Characters as an entity (TMDB-MOVIE-PREPROCESS-079). Scope `characters`, wrapper `tmdb-movie-preprocess-characters.sh`, builder `f_buildcharactertables()` in `tmdb_preprocess_characters.py`, whose module docstring and constants hold the rules. Also in `main`, after 73, since 2026-12-13: the first pass of the scope built 58,344 characters in 295 s (result in `doc/sql/check-079-character-tables-20261213.txt`). Skipped while wikidata-crawler loads (`f_wikidataloadbusy`) and until `doc/sql/migration-079-t2s-character.sql` is applied; `strtmdbmoviepreprocesscharacterskipped` says why, `strtmdbmoviepreprocesscharactererror` holds the last error, and a failure leaves the served tables as they were.

**Reads:** `T_WC_WIKIDATA_STATEMENT` with `ITEM_VALUE`, `STATEMENT_QUALIFIER` and `QUALIFIER_ITEM_VALUE` (P453 on P161 / P725, P674, P1441, P31, P279, and the fold properties P144, P4969, P460, P11799, P1074, P1889), `T_WC_WIKIDATA_CHARACTER`, `T_WC_WIKIDATA_ITEM`, `T_WC_WIKIDATA_PERSON` (labels, descriptions, aliases), `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_T2S_PERSON`, `T_WC_T2S_PERSON_MOVIE`, `T_WC_T2S_PERSON_SERIE` (cast credits)
**Writes:** `T_WC_T2S_CHARACTER`, `T_WC_T2S_CHARACTER_ITEM`, `T_WC_T2S_CHARACTER_ALIAS`, `T_WC_T2S_MOVIE_CHARACTER`, `T_WC_T2S_SERIE_CHARACTER`, `T_WC_T2S_PERSON_CHARACTER` (full rebuild in `_BUILD` tables, one atomic `RENAME`; `ID_CHARACTER` stable, a character that left the perimeter stays with `DELETED = 1`)

**Identity.** One character per Wikidata item tied to a T2S film or series (role of a cast or voice statement, characters of the work, present in work). `CHARACTER_UID` is `wd:<Q-id of the main item>`. Items that are versions of one character are folded into it (the Joker has five items, Batman thirteen): they must be tied by Wikidata (based on, derivative work, said to be the same as, alternate universe counterpart, fictional analog of), share a name (same label once a parenthesis is removed or, under a property that says "a version of", the label of one among the aliases of the other or the label of a member already folded), and not be said different (P1889). `T_WC_T2S_CHARACTER_ITEM` lists the items of each character, with the ids of the five most popular movies (`TOP_MOVIES`) and series (`TOP_SERIES`) tied to each, which tell apart versions of the same name (filled once `doc/sql/migration-468-character-item-works.sql` is applied). Real persons portrayed are characters, `IS_REAL_PERSON = 1`, with `ID_PERSON` when the person is in `T_WC_T2S_PERSON`. Left out: the item "self", items typed as a given name, a profession, a role, a kinship, a title, a disambiguation page or a list, and cache-only class items.

**The link carries the work.** `T_WC_T2S_MOVIE_CHARACTER` and `T_WC_T2S_SERIE_CHARACTER` hold (work, character, person), unique on the three, `ID_PERSON = 0` when no actor is known, `IS_VOICE`, the TMDb credit string, and `LINK_SOURCE`: `role` (Wikidata names work, actor and character), `credit` (Wikidata names the work, the actor comes from a TMDb credit that carries a name of the character, whole or as one role of a "A / B" credit), `spelling` (a TMDb credit in a work Wikidata does not name, under a spelling proper to the character), `work` (no actor found). `T_WC_T2S_PERSON_CHARACTER` is derived: one row per actor and character, with counts and years.

**Spellings.** A spelling is learnt where Wikidata gives a (work, actor) pair one character and TMDb one string. It links credits in other works only when it belongs to the character (seen for it alone or in 80 % of the roles so spelled, and, when the spelling is a name, the character is its best-known bearer) and either 80 % of the works that carry it are tied to the character, or it is a name of the character of two words or more and 20 % are ("Sherlock Holmes" yes, "Joker" alone no). Constants `DBL_CHARACTER_SAFE_SHARE`, `DBL_CHARACTER_SAFE_NAME_SHARE` and `DBL_CHARACTER_SAFE_OWN_SHARE`.

**Names.** `T_WC_T2S_CHARACTER_ALIAS` holds the labels, the Wikidata aliases, the labels of the folded items and the TMDb spellings, English and French (`xx` for a TMDb spelling), with `CREDIT_WORK_COUNT` (works with a cast credit spelled so) and `LINKED_WORK_COUNT` (of which linked to the character). `IS_RESOLVABLE = 1` marks the names a question may be answered by: the character is the best-known bearer, and it has enough works against the unrelated credits spelled so, a quarter as many for a label (of the main item or of a folded one), twice as many for a Wikidata alias or a TMDb spelling, since the question is then answered under another name. "Batman", "Joker" and "Maigret" resolve; "Philippe", "Death" and "Drake" (an alias of Dracula) do not, and the API keeps its credit-string path for them. `T_WC_T2S_CHARACTER.IS_RESOLVABLE` flags the characters with such a name: the only ones embedding-update embeds (process 218, `t2scharacters`).

**Dry run.** `test-079-character-build.py` writes `doc/sql/test-079-character-build.sql`, which replays the same statements on temporary tables and checks the ids the evaluations of the bank assert (3052 to 3062 and the older character questions). Run both again after any change to `f_charactersteps()`.

Process 48 (`T_WC_TMDB_CHARACTER`, one row per cast string) is another thing and stays in no scope.

### Process 77 - T2S_SONG

Songs used in movies and series (TMDB-MOVIE-PREPROCESS-077). Scope `songs`, wrapper `tmdb-movie-preprocess-songs.sh`, builder `f_buildsongtables()` in `tmdb_preprocess_helpers.py`, whose docstring holds the rules. In `main` it runs after 75 and before 76. Skipped while wikidata-crawler loads (`f_wikidataloadbusy`) and until `doc/sql/migration-077-song-performer.sql` is applied; `strtmdbmoviepreprocesssongskipped` says why, `strtmdbmoviepreprocesssongerror` holds the last failure, and the tables then keep their previous content.

**Reads:** `T_WC_WIKIDATA_SUBCLASS` (the song cone), `T_WC_WIKIDATA_STATEMENT` with `ITEM_VALUE` and `TIME_VALUE` (P31, P175, P577, P942, P2550, P10664), `T_WC_WIKIDATA_ITEM`, `T_WC_WIKIDATA_PERSON`, `T_WC_WIKIDATA_MOVIE`, `T_WC_WIKIDATA_SERIE`, `T_WC_WIKIPEDIA_PAGE_LANG_SECTION` and `_LINK` (links of the music sections), `T_WC_T2S_WIKIPEDIA_SONG` (written by wikipedia-crawler), `T_WC_T2S_PERSON`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_SONG` (upsert, `ID_SONG` stable, an item that left the cone goes `DELETED = 1`), `T_WC_T2S_SONG_PERFORMER` (rebuilt), `T_WC_T2S_WIKIPEDIA_SONG.SONG_ID_WIKIDATA` and `.PERFORMER_ID_WIKIDATA`, `T_WC_T2S_MOVIE_SONG` and `T_WC_T2S_SERIE_SONG` (rebuilt in one transaction)

**Song cone.** P31 under song (Q7366), single (Q134556), musical work/composition (Q105543609) or composed musical work (Q207628), without albums, single-release tracks and stage works. `SONG_KIND` is `single`, `song` or `work`. The two work roots were added on 2026-12-11: most carols, hymns, anthems and standards carry Q105543609 and nothing else (`check-077-song-classes-20261211.txt`).

**Matching the songs Claude read.** Title equal after normalisation, then the performer must agree (equal, or one contained in the other); the year breaks a tie; a single candidate with no performer at all and of kind `work` (a traditional or composed work) matches without one. Dry run of 2026-12-11 (`check-077-process-dry-run-20261211.txt`, before that last condition): 17,032 items in the cone (8,828 works, 7,432 singles, 732 songs; 13,399 with a performer), 11,205 of the 192,220 Wikipedia rows matched (9,195 by performer, 2,006 as works), 338 rows of the first load leaving the cone. Anything else stays unmatched: on 2026-12-11 the title alone picked a different song with the same name as often as the right one (`check-077-song-match-measure-20261211.txt`). An unmatched row stays readable as text, which the API falls back on. A matched row adds an `llm` link, or fills `USAGE_CODE`, `PAGE_PERFORMER` and `EVIDENCE` on a link already made from the page's links.

`doc/sql/migration-t2s-songs.sql` (1.1.80) created the three first tables and held the first load; the process replaces that load.

### Process 88 - T2S_OCCUPATION

The occupations of the persons, from Wikidata `P106` (TMDB-MOVIE-PREPROCESS-013). Scope `occupations`, wrapper `tmdb-movie-preprocess-occupations.sh`, builder `f_buildoccupationtables()` in `tmdb_preprocess_occupations.py`, whose docstring holds the rules. In `main` it runs after 77 and before 76, so after 6 (persons) and before 71 (images). Skipped while wikidata-crawler loads (`strtmdbmoviepreprocessoccupationskipped` says why); a failure is isolated (`strtmdbmoviepreprocessoccupationerror`) and the tables keep their previous content.

**Reads:** `T_WC_T2S_PERSON`, `T_WC_WIKIDATA_STATEMENT` with `T_WC_WIKIDATA_ITEM_VALUE` (P106), `T_WC_WIKIDATA_ITEM` (labels and descriptions)
**Writes:** `T_WC_T2S_OCCUPATION`, `T_WC_T2S_PERSON_OCCUPATION` (both created by the first run, then rebuilt in `_BUILD` copies and swapped by one `RENAME`)

- One occupation per Wikidata item held by at least one person; every statement counts except the deleted and `deprecated` ones, so an actor whose preferred occupation is "actor" keeps "politician". No hierarchy: "film actor" is not also written as "actor".
- `ID_OCCUPATION` is stable; an occupation nobody holds any more stays with `DELETED = 1` and `PERSON_COUNT = 0`. Consumers filter `DELETED = 0`. Two Wikidata items may share a name.
- `OCCUPATION_NAME_FR` falls back to the English name; `OVERVIEW_FR` has no fallback. `POPULARITY` is the average of the persons, as for groups.
- `DISPLAY_ORDER` of a link: preferred occupations first, then the most common ones in the base. It is not the order of the Wikidata page, which the crawler does not store.
- `WIKIPEDIA_MAIN_IMAGE_URL` and its French twin are copied by Process 71, and stay NULL until wikipedia-crawler reads the occupation pages.

### Process 76 - T2S_PAGE_DETAILS

What the movie, series, person, season and episode pages of the web front show and the read-model lacked, so that those pages can be served by the API from the read-model only. Scope `page-details`, wrapper `tmdb-movie-preprocess-page-details.sh`, builder `f_buildpagedetails()` in `tmdb_preprocess_helpers.py`. In `main` it runs after 75, so after every T2S copy whose rows it completes and filters on.

**Part 1, columns** added by `doc/sql/migration-t2s-page-details.sql` (DDL, run by Philippe): on `T_WC_T2S_MOVIE` the refresh dates of credits, release dates and watch providers, the Wikipedia format line and its date, the Facebook, Instagram and X ids and their refresh date, the OMDb awards summary (`OMDB_AWARDS`) and US box office (`OMDB_BOX_OFFICE_USD`); on `T_WC_T2S_SERIE` the same refresh dates and social ids, `RT_SCORE` and `METACRITIC_SCORE` from OMDb only, and the two OMDb columns; on `T_WC_T2S_PERSON` `PLACE_OF_BIRTH`, the credits refresh date and five social ids (TikTok and YouTube too); on `T_WC_T2S_SEASON` and `T_WC_T2S_EPISODE` the credits refresh date. Each column is written only once it exists (`strtmdbmoviepreprocesspagedetailscolumnsmissing` counts those still missing), by UPDATE JOINs chunked by 50 000 ids. The OMDb join is a LEFT JOIN: a value OMDb no longer gives goes back to NULL.

**Part 2, tables** the process creates itself and rebuilds in full on every run (`_BUILD` copy, then an atomic `RENAME`): `T_WC_T2S_KEYWORD` (with the French name, `KEYWORD_NAME_FR`), `T_WC_T2S_MOVIE_KEYWORD`, `T_WC_T2S_SERIE_KEYWORD`, `T_WC_T2S_MOVIE_WATCH_PROVIDER` and `T_WC_T2S_SERIE_WATCH_PROVIDER` (the countries of `T_WC_COUNTRY` not flagged deleted, which is what the country selector of the web front offers), `T_WC_T2S_MOVIE_RELEASE_DATE` (every country), `T_WC_T2S_COUNTRY` (names in English and French), `T_WC_T2S_LANGUAGE` (the names of `T_WC_TMDB_LANG_LANG`, one per language named and language of the name), `T_WC_T2S_SEASON_LANG` and `T_WC_T2S_EPISODE_LANG` (translated titles and overviews, the shape of `T_WC_T2S_MOVIE_LANG`), and `T_WC_T2S_MOVIE_CREDIT_FULL`, `T_WC_T2S_SERIE_CREDIT_FULL`, `T_WC_T2S_SEASON_CREDIT_FULL` and `T_WC_T2S_EPISODE_CREDIT_FULL` (every TMDb credit of the title, persons outside `T_WC_T2S_PERSON` included, with the person's name and profile picture copied; the read-model credit tables `T_WC_T2S_PERSON_<WORK>` keep only the persons of the read-model; about 20M rows in all on 2026-12-03). Rows are kept only for the movies, series, seasons and episodes of the read-model.

**Not for the search.** None of these tables or columns is in `READ_MODEL_TABLES` of fastapi-text2sql (`generated_sql_guard.py`) nor described in its SQL prompt: they serve the entity endpoints of the API only. A failure is isolated: `strtmdbmoviepreprocesspagedetailserror`, the tables keep their previous content.

### Process 75 - T2S_WORK_FINANCE

Budgets and box office from Wikidata (TMDB-MOVIE-PREPROCESS-066): one row per `P2130` (cost) or `P2142` (box office) statement and T2S movie or series, keyed by (`ID_STATEMENT`, `ITEM_TYPE`, `ID_ITEM`): a Q-id shared by two T2S works gives two rows (1.1.24; 1.1.22 kept one). TMDb keeps one budget and one revenue per film (`BUDGET`, `REVENUE`); Wikidata adds the figure per place and over time, in its own currency. Scope `finance`, wrapper `tmdb-movie-preprocess-finance.sh`, builder `f_buildworkfinancetable()` in `tmdb_preprocess_helpers.py`.

**Reads:** `T_WC_WIKIDATA_STATEMENT`, `T_WC_WIKIDATA_QUANTITY_VALUE`, `T_WC_WIKIDATA_STATEMENT_QUALIFIER` with `QUALIFIER_ITEM_VALUE`, `QUALIFIER_TIME_VALUE`, `QUALIFIER_QUANTITY_VALUE` (V2, the first process to read qualifiers), `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_T2S_LOCATION`
**Writes:** `T_WC_T2S_WORK_FINANCE` (created by the process if absent)

**Columns.** `ITEM_TYPE` (`movie`, `serie`) and `ID_ITEM`; `FINANCE_KIND` (`budget`, `box_office`); `AMOUNT` (`DECIMAL(30,10)`, the source scale), `ID_CURRENCY` (the unit's Q-id) and `CURRENCY_CODE` (ISO 4217 for the currencies of `ARR_WORK_FINANCE_CURRENCY_CODES`, NULL for the others); `ID_PLACE_WIKIDATA` (qualifier `P3005` valid in place, else `P17`, `P1001`, `P276`, `P291`), `ID_LOCATION` (its T2S location when there is one), `IS_WORLDWIDE` (`Q13780930`), `N_PLACES` (how many place qualifiers the statement carries: above 1, the first pick hides others); `DAT_POINT` and `POINT_PRECISION` (`P585`), `N_POINTS` (how many `P585`), `DAT_START` / `START_PRECISION` (`P580`), `DAT_END` / `END_PRECISION` (`P582`), `ID_PERIOD_WIKIDATA` (`P1264`); `CHART_RANK` (`P1352`); `ID_METHOD_WIKIDATA` (`P459`); `WIKIDATA_RANK`.

**Rules.** Deprecated statements are left out, and statements or qualifiers whose `VALUE_TYPE` is not the expected one; no `DELETED` filter on the V2 reads (house rule, kept after the audit of 2026-10-21). **Dates (1.1.24):** a qualifier date is written only when its parts make a real Gregorian day at precision 9 (year), 10 (month) or 11 (day), years 1000 to 9999, no time zone; at precisions 9 and 10 it is the first day of the year or month, to be read with its `*_PRECISION`. Anything else (31 February, month 13, Julian calendar, decade, a zone) stays NULL, the precision column still says what the source held. 1.1.22 rebuilt every date with `MAKEDATE` + `INTERVAL`, which turned a year into an exact-looking 1 January and pushed 31 February into March. A table of the 1.1.22 shape is dropped and recreated on the first 1.1.24 run. Audit queries: `doc/sql/check-066-audit-controles.sql`, `-extraction.sql`, `-dates.sql`; dry run of the new SELECT: `doc/sql/check-066-work-finance-dry-run-audit.sql`. Full recompute each run, an upsert that moves `TIM_UPDATED` only when a row changes, and the statements no longer read are deleted. Skipped while wikidata-crawler loads (`f_wikidataloadbusy`), like 72 and 73. A failure is isolated: `strtmdbmoviepreprocessworkfinanceerror`. Counts in `strtmdbmoviepreprocessworkfinance{rows,budget,boxoffice,worldwide,dated,deleted}count`.

**Size (census of 2026-10-20).** About 7 200 budget and 7 800 box office statements on movies (7 139 and 5 913 films), 23 on series; USD on most, 61 currencies for budgets.

### Process 74 - T2S_GROUP_WORK

A group's works (TMDB-MOVIE-PREPROCESS-059): the films and series a group made, derived from its members' credits and from the group's own Wikidata item credited on the work. Runs after 43 (groups) and 9, 10, 29, 31 (person credits). Scope `group-works`, wrapper `tmdb-movie-preprocess-group-works.sh`, builder `f_buildgroupworktables()` in `tmdb_preprocess_helpers.py`.

**Reads:** `T_WC_T2S_GROUP` (`GROUP_SOURCE`, `PERSON_COUNT`), `T_WC_T2S_PERSON_GROUP`, `T_WC_T2S_PERSON_MOVIE`, `T_WC_T2S_PERSON_SERIE`, `T_WC_T2S_PERSON_SEASON`, `T_WC_T2S_PERSON_EPISODE`, `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (V2), `T_WC_TMDB_MOVIE` / `T_WC_TMDB_SERIE` (`ID_WIKIDATA`), `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_GROUP_MOVIE`, `T_WC_T2S_GROUP_SERIE`

**The rule (Philippe, 2026-10-11).** A work attaches when `IS_GROUP_CREDITED = 1`, or when `MEMBER_COUNT >= 2` AND `MEMBER_SHARE >= 0.4`. The two thresholds are the constants `INT_GROUP_WORK_MIN_MEMBERS` and `DBL_GROUP_WORK_MIN_SHARE` at the top of the builder. Only attached rows are stored.

**Group families.** Only `GROUP_SOURCE IN ('P463', 'custom')` (member of, and the custom groups of `T_WC_CUSTOM_LIST`). `P108` (employer) and `P54` (sports team) are left out: two colleagues or teammates sharing a film is coincidence. Section G of the acceptance file measures what the rule would attach for every family, for the record.

**Columns.**
- `MEMBER_COUNT`: distinct members credited on the work, cast or crew. For a series, the series, season and episode credits are rolled up (the aggregate series cast holds the latest season only, TMDB-CRAWLER-033).
- `MEMBER_SHARE`: `MEMBER_COUNT / PERSON_COUNT`, 0..1, 4 decimals.
- `IS_GROUP_CREDITED`: the group's own Q-item is the value of a live (non-deprecated) V2 statement `P161`, `P175`, `P58`, `P86`, `P170`, `P162`, `P57` or `P725` on the work's `ID_WIKIDATA`. Custom groups carry `ID_CUSTOM_LIST` in `ID_WIKIDATA`, not a Q-id, and attach by their members only.
- `CREDIT_KINDS`: `cast`, `crew` or `cast,crew`, from `CREDIT_TYPE`; NULL when the group is credited but no member is.
- `DISPLAY_ORDER` per group: `IS_GROUP_CREDITED` desc, `MEMBER_COUNT` desc, `DAT_RELEASE` / `DAT_FIRST_AIR` asc (undated last).

**Operations.** Set-based SQL on temporary tables, per major: groups in scope, member credits (driven from the group, then `PERSON_GROUP`, then the credit table by `ID_PERSON`, `STRAIGHT_JOIN`), group credits (driven from the group's Q-id through `ITEM_VALUE.ID_ITEM`, then the statement, then the work), the attached result and its display order. Then one `INSERT ... ON DUPLICATE KEY UPDATE` on the served table (`TIM_UPDATED` moves only when a value changed) and one `DELETE` of the rows no longer attached. Session in READ COMMITTED when the binary log allows it, as 72 and 73. A failure is caught, written to `strtmdbmoviepreprocessgroupworkerror`, and the pipeline continues.

**Server variables.** `strtmdbmoviepreprocessgroupwork{startdatetime,enddatetime,processedcount,createdcount,deletedcount,processedseconds}` (EntityTelemetry), `strtmdbmoviepreprocessgroupworkgroupcount`, `strtmdbmoviepreprocessgroupwork{movie,serie}count` (rows stored), `...{movie,serie}createdcount`, `...{movie,serie}updatedcount`, `...{movie,serie}deletedcount`, `...{movie,serie}creditedcount`, and `strtmdbmoviepreprocessgroupworkerror`.

---

### Process 44 — T2S_AWARD

Builds award records from the Wikidata "award received" property (P166). Since TMDB-MOVIE-PREPROCESS-071 (1.1.54) a row of the three link tables is **one win** (one P166 statement and one year), with the year, the ceremony and, for a person, the work rewarded; an award category points to its family through `ID_AWARD_PARENT`.

**Reads:** `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (V2), `T_WC_WIKIDATA_STATEMENT_QUALIFIER` + `T_WC_WIKIDATA_QUALIFIER_TIME_VALUE` + `T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE` (qualifiers P585, P1686, P805), `T_WC_WIKIDATA_TIME_VALUE` (year of a ceremony), `T_WC_WIKIDATA_SUBCLASS` (award cone), `T_WC_WIKIDATA_ITEM` / `T_WC_WIKIDATA_ITEM_V1` (labels), `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_AWARD_CLASS` (the P279 cone under `Q618779`), `T_WC_T2S_AWARD`, `T_WC_T2S_MOVIE_AWARD`, `T_WC_T2S_SERIE_AWARD`, `T_WC_T2S_PERSON_AWARD`

**Selection strategy (pre-filter).** The driving query selects only P166 items that have **≥ 1 linked T2S movie, series, or person** — not every distinct item value of the property. Items whose award recipients are not tracked in the T2S read model would produce an award row with zero links (pure noise), so they are skipped via three OR'd `EXISTS` probes against `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` / `T_WC_T2S_PERSON` (all `ID_WIKIDATA`-indexed), mirroring the per-item link queries:

```sql
SELECT DISTINCT av.ID_ITEM
FROM T_WC_WIKIDATA_STATEMENT sa
JOIN T_WC_WIKIDATA_ITEM_VALUE av ON av.ID_STATEMENT = sa.ID_STATEMENT
WHERE sa.ID_PROPERTY = 'P166'
  AND (sa.`RANK` IS NULL OR sa.`RANK` <> 'deprecated')
  AND (   EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE  m  WHERE m.ID_WIKIDATA  = sa.ID_WIKIDATA AND m.ID_WIKIDATA  <> '')
       OR EXISTS (SELECT 1 FROM T_WC_T2S_SERIE  s  WHERE s.ID_WIKIDATA  = sa.ID_WIKIDATA AND s.ID_WIKIDATA  <> '')
       OR EXISTS (SELECT 1 FROM T_WC_T2S_PERSON pe WHERE pe.ID_WIKIDATA = sa.ID_WIKIDATA AND pe.ID_WIKIDATA <> ''))
  -- plus f_awardconefilter(av.ID_ITEM): the value's P31 class is in T_WC_T2S_AWARD_CLASS, or it has no P31
ORDER BY av.ID_ITEM ASC
```

The query is built by `f_awarddrivingsql()` in `tmdb_preprocess_helpers.py`, shared with Process 47 (property `P1411`). At the head of 44 and 47, `f_awardconeguard()` rebuilds `T_WC_T2S_AWARD_CLASS` from `T_WC_WIKIDATA_SUBCLASS` and skips the process when the cone is below `LNG_AWARD_CONE_FLOOR`.

> Unlike Processes 43/46, this **changes the output**: awards with no tracked recipients are no longer created, and the stale delete below removes any that already exist. On the first run after this change, expect a one-time deletion of all previously-created empty award rows.

**Operations:**
- Selects the qualifying P166 items (per the pre-filter above).
- For each award item, retrieves English/French label and description; `WIKIPEDIA_IMAGE_PATH` is resolved with the shared helper lookup.
- Inserts/updates `T_WC_T2S_AWARD`.
- Writes the wins of the award into the three link tables with `f_awardwinsync()`, movies and series in `IMDB_RATING_WEIGHTED DESC` order, persons in `POPULARITY DESC` order (see "One row per win" below).
- Stale delete (inverse of the pre-filter): removes any award whose item no longer has ≥ 1 linked T2S entity (covers items gone from Wikidata, now-empty awards, and awards degraded to zero tracked recipients); orphan junction rows are then cleaned via `ID_AWARD NOT IN (SELECT ID_AWARD FROM T_WC_T2S_AWARD)` on each junction table.
- Post-processing: updates average `IMDB_RATING`, `IMDB_RATING_WEIGHTED`, and `POPULARITY` on `T_WC_T2S_AWARD` from linked entities, each entity counted once whatever its number of wins.
- Families: `f_awardfamilysync()` fills `T_WC_T2S_AWARD.ID_AWARD_PARENT`.

**One row per win (TMDB-MOVIE-PREPROCESS-071).** Prerequisite once: `doc/sql/migration-071-award-wins.sql` (twelve columns). While a column is missing, or while wikidata-crawler is loading, the process skips itself, prints why and writes the reason to the server variable `strtmdbmoviepreprocessawardwinskipreason`; the award tables stay as they were.

- **The logical key of a link row** is (`ID_STATEMENT`, entity id, `AWARD_YEAR`). `ID_STATEMENT` is the P166 statement (`T_WC_WIKIDATA_STATEMENT.ID_STATEMENT`). A statement carrying several years (733 statements on 2026-11-10) gives one row per year.
- **`AWARD_YEAR`**: qualifier `P585` of the statement, else the year (`P585`) of the ceremony named by its qualifier `P805`; `NULL` when Wikidata gives neither, and when the year is before 1000 or after next year (Wikidata holds a year 15 and a year 19577). For the Oscars and the Césars it is the year of the ceremony, not of the film.
- **`ID_CEREMONY_WIKIDATA`**: the `P805` ceremony whose year is the year of the row, or the only ceremony of a single-row statement; a Wikidata id, not resolved to a T2S row.
- **`ID_MOVIE_FOR`, `ID_SERIE_FOR`** (persons only): the work of qualifier `P1686`, resolved through `T_WC_T2S_MOVIE.ID_WIKIDATA` / `T_WC_T2S_SERIE.ID_WIKIDATA`. `NULL` when Wikidata names no work, when the work is not a T2S movie or series, and on a multi-year statement naming several works (nothing says which work goes with which year). A single-year statement naming several works keeps the lowest id.
- **`DISPLAY_ORDER`** is the rank of the entity within the award, identical on every row of that entity.
- **`MOVIE_COUNT`, `SERIE_COUNT`, `PERSON_COUNT`** on `T_WC_T2S_AWARD` stay numbers of distinct winners, not of wins.
- **Readers**: the same (entity, award) pair can sit on several rows, so a list of the awards of an entity or of the winners of an award needs `DISTINCT` or `GROUP BY`; the number of wins is the number of rows.
- **First run after the migration**: award by award, the win rows are written, then the rows left from before (`ID_STATEMENT IS NULL`) are deleted. The link tables are never empty in between.
- **`ID_AWARD_PARENT`**: the family of a category, one level. A family is an award row that is an instance (`P31`) of "group of awards" (`Q107655869`); a category reaches it by `P31`, by `P361` (part of), or by the family's `P527` (has parts). With several candidate families: the one with the most member categories, then the route `P31` > `P361` > `P527`, then the lowest Q number. A family read by hand (`DICT_AWARD_FAMILY_BY_HAND`, the Jean Hersholt Humanitarian Award under the Academy Awards) fills in when no route gives one. The step changes nothing when it finds no pair while parents exist (a crawler load in progress must not empty the column). Until wikidata-crawler 1.1.25 has run (WIKIDATA-CRAWLER-032, `P361` and `P527` on cached entities), only the `P31` route answers: 1 485 categories on 2026-11-10, and "Academy Award for Best Picture" has no family yet.
- **Server variables**: `strtmdbmoviepreprocessawardwinrowcount`, `strtmdbmoviepreprocessawardwindeletedcount`, `strtmdbmoviepreprocessawardfamilycount`.
- **Not covered**: nominations (Process 47) keep one row per (entity, nomination) pair.

---

### Process 45 — T2S_MOVEMENT

Populates `T_WC_T2S_MOVEMENT` from custom lists that define cinematic movements.

**Reads:** `T_WC_CUSTOM_LIST` (TARGET_TABLE = 4), `T_WC_TMDB_MOVIE`, `T_WC_TMDB_SERIE`, `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`
**Writes:** `T_WC_T2S_MOVEMENT`, `T_WC_T2S_MOVIE_MOVEMENT`, `T_WC_T2S_SERIE_MOVEMENT`

**Subprocesses:** `custom-movement`, `movement-delete`

**Operations:**
- **custom-movement:** For each active custom list (TARGET_TABLE = 4, DELETED = 0), resolves member movies and series using the same three cumulative mechanisms as Process 42 (IMDb list, Wikidata property/item, TMDb keyword).
- **custom-movement ordering:** `SORT_BY` controls display order for both movies and series:
  - `1` = original IMDb list order ascending
  - `2` = original IMDb list order descending
  - `3` = `IMDB_RATING_WEIGHTED` ascending
  - `4` = `IMDB_RATING_WEIGHTED` descending
  - `5` = release date ascending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
  - `6` = release date descending (`DAT_RELEASE` for movies, `DAT_FIRST_AIR` for series)
- **custom-movement rating source:** `IMDB_RATING_WEIGHTED` is read from `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` for score-based ordering, while release dates and IMDb IDs still come from `T_WC_TMDB_MOVIE` / `T_WC_TMDB_SERIE`.
- When a custom movement resolves a Wikidata `Q...` item, `ID_WIKIDATA` and `WIKIPEDIA_IMAGE_PATH` are populated using the shared helper lookup across Wikidata item/movie/serie/person tables.
- Skips records with fewer than 2 total elements; deletes any existing record for those.
- **movement-delete:** Removes movement records whose source custom list no longer exists or has been deleted.
- Post-processing: updates `IMDB_RATING` and `IMDB_RATING_WEIGHTED` on `T_WC_T2S_MOVEMENT` from linked movies; cascades orphan cleanup to `T_WC_T2S_MOVIE_MOVEMENT` and `T_WC_T2S_SERIE_MOVEMENT`.
- All mechanisms apply filter: `ADULT = 0 AND ID_WIKIDATA IS NOT NULL AND ID_WIKIDATA <> ''`.

---

### Process 46 — T2S_DEATH

Builds death-related dimension records from Wikidata death properties.

**Reads:** `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (V2), `T_WC_WIKIDATA_PERSON`, `T_WC_WIKIDATA_ITEM` / `T_WC_WIKIDATA_ITEM_V1` (labels), `T_WC_TMDB_PERSON`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_DEATH`, `T_WC_T2S_PERSON_DEATH`

**Subprocesses / Wikidata properties:**
- `en-cause-of-death` → P509
- `en-manner-of-death` → P1196

**Selection strategy (pre-filter).** Like Process 43, the driving query pre-filters to **items that resolve to ≥ 2 linked TMDb persons** (same `T_WC_TMDB_PERSON ⋈ T_WC_WIKIDATA_PERSON ⋈ T_WC_WIKIDATA_STATEMENT ⋈ T_WC_WIKIDATA_ITEM_VALUE` join + `HAVING COUNT(DISTINCT ID_PERSON) >= 2`) rather than iterating every P509/P1196 item. The P1196 excluded-items list is preserved inside the pre-filter. This is a pure performance change — the per-item code already deleted any death resolving to < 2 persons.

**Operations:**
- For each Wikidata item used as a value of P509/P1196, retrieves English/French labels and description; `WIKIPEDIA_IMAGE_PATH` is resolved with the shared helper lookup.
- Inserts/updates `T_WC_T2S_DEATH` and links persons into `T_WC_T2S_PERSON_DEATH` ordered by person popularity.
- Full stale delete (count-based, inverse of the pre-filter): removes `T_WC_T2S_DEATH` rows whose item no longer resolves to ≥ 2 linked TMDb persons — covering items gone from the V2 statements, P1196-excluded items, and deaths degraded from ≥ 2 to < 2 persons.

---

### Process 47 — T2S_NOMINATION

Builds nomination records from the Wikidata "nominated for" property (P1411).

**Reads:** `T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE` (V2), `T_WC_WIKIDATA_SUBCLASS` (award cone), `T_WC_WIKIDATA_ITEM` / `T_WC_WIKIDATA_ITEM_V1` (labels), `T_WC_T2S_MOVIE`, `T_WC_T2S_SERIE`, `T_WC_T2S_PERSON`
**Writes:** `T_WC_T2S_NOMINATION`, `T_WC_T2S_MOVIE_NOMINATION`, `T_WC_T2S_SERIE_NOMINATION`, `T_WC_T2S_PERSON_NOMINATION`

**Selection strategy (pre-filter).** Like Process 44, the driving query selects only P1411 items that have **≥ 1 linked T2S movie, series, or person** (three OR'd `EXISTS` probes against `T_WC_T2S_MOVIE` / `T_WC_T2S_SERIE` / `T_WC_T2S_PERSON`), skipping nominations whose recipients are not tracked in the read model.

> Like Process 44, this **changes the output**: nominations with no tracked recipients are no longer created, and the stale delete below removes any that already exist. On the first run after this change, expect a one-time deletion of all previously-created empty nomination rows.

**Operations:**
- Selects the qualifying P1411 items (per the pre-filter above).
- For each nomination item, retrieves English/French label and description; `WIKIPEDIA_IMAGE_PATH` is resolved with the shared helper lookup.
- Inserts/updates `T_WC_T2S_NOMINATION`.
- Links movies, series, and persons that have the nomination (via Wikidata property join) into the respective junction tables with incremental display order.
- Stale delete (inverse of the pre-filter): removes any nomination whose item no longer has ≥ 1 linked T2S entity (items gone from the V2 statements, now-empty, or degraded to zero tracked recipients); orphan junction rows are then cleaned via `ID_NOMINATION NOT IN (SELECT ID_NOMINATION FROM T_WC_T2S_NOMINATION)` on each junction table.
- Rows of `SOURCE` `wikipedia` are never deleted here (Process 89 owns them); a pair Wikidata comes to give is taken over (`SOURCE` back to `wikidata`). Same protection in Process 44.

### Process 89: T2S_WIKIPEDIA_AWARD

Carries the award results that Claude read on the Wikipedia pages and Wikidata does not give into the award and nomination link tables, with `SOURCE = 'wikipedia'` (WIKIPEDIA-CRAWLER-037). Scope `wikipedia-awards`, wrapper `tmdb-movie-preprocess-wikipedia-awards.sh` (`DRY_RUN=1` counts and writes nothing), builder `f_mergewikipediaawards()` in `tmdb_preprocess_wikipedia_awards.py`, whose docstring holds the rules: who gets the award, how a name becomes a person, what counts as already held.

**Reads:** `T_WC_T2S_WIKIPEDIA_AWARD`, `T_WC_T2S_WIKIPEDIA_LLM_READ`, `T_WC_WIKIPEDIA_PAGE_LANG_LINK`, `T_WC_T2S_PERSON_MOVIE`, `T_WC_T2S_PERSON_SERIE`, the T2S entity, award and nomination tables
**Writes:** `T_WC_T2S_MOVIE_AWARD`, `_SERIE_AWARD`, `_PERSON_AWARD`, `_MOVIE_NOMINATION`, `_SERIE_NOMINATION`, `_PERSON_NOMINATION` (rows of `SOURCE` `wikipedia`, and `DISPLAY_ORDER` of the awards they touch), the `*_COUNT` of those awards

- A result with named recipients goes to the persons; when the award is a prize for the work itself (`f_isworkaward()`: best film, best series, best documentary, Palme d'Or...) it goes to the work too.
- Runs after 44 and 47 in the main scope, in one transaction; skipped while the staging table is being loaded, or when more than half of the rows already carried would go.
- **Server variables**: `strtmdbmoviepreprocesswikipediaawardskipped`, `strtmdbmoviepreprocesswikipediaawarderror`, `strtmdbmoviepreprocesswikipediaawardrowcount`.
- Tests: `test-037-wikipedia-award-merge.py` (offline), `doc/sql/test-037-wikipedia-award-merge.sql` (its reads on the live base).

### Process 70 — T2S_EVALUATION_ASSERTION_REFRESH

Refreshes "living" evaluation assertions so time-varying samples/evals (e.g. *trending series ordered by popularity*) stay current. Runs **last** in the `main` scope, after `POPULARITY` is recomputed (Process 5).

**Reads:** `T_WC_T2S_EVALUATION` (rows where `ASSERTION_REFRESH_SQL` is set), plus whatever tables each stored query targets (e.g. `T_WC_T2S_SERIE`).
**Writes:** `T_WC_T2S_EVALUATION` (`ASSERTIONS_QUERY_RESULT`, `ASSERTION_REFRESH_LAST`).

**Operations:**
- Selects evals with a non-empty `ASSERTION_REFRESH_SQL` and `DELETED = 0`, oldest-refreshed first.
- For each, runs the stored canonical query under **guardrails**: a single read-only `SELECT` (no `;`-chaining, no `INTO OUTFILE`/`DUMPFILE`), an `ID_*` column, the first one of the select list carrying the ids (optionally plus `CONTENT_TYPE`, see below; every other column is ignored, later `ID_*` ones such as `ID_IMDB` or `ID_CRITERION_SPINE` included, so a showcase query can carry display and sort columns), bounded by a per-statement `max_statement_time`. It then rewrites `ASSERTIONS_QUERY_RESULT = "<ID_COL> IN (...)"` in the query's returned order and stamps `ASSERTION_REFRESH_LAST = NOW()`.
- Malformed / non-conforming queries are **skipped and logged**; the run never aborts. Counts are published as server variables (`strtmdbmoviepreprocessassertionrefreshcount` / `…skipped`).

**Typed refresh SQL (`ID_CONTENT` + `CONTENT_TYPE`).** A question spanning movies *and* series resolves to a list of integers that is ambiguous on its own: the two id spaces overlap, so `4194` is both the movie *A Matter of Resistance* and the series *Star Wars: The Clone Wars*. An assertion reading `ID_CONTENT IN (4194, ...)` does not say which, and the `/samples` preview that hydrates it has to guess (it tries movies first), so a showcase card can end up with the wrong poster and the wrong title.

Returning the discriminator alongside the id removes the guess. When the query returns exactly two columns, one `ID_*` and one `CONTENT_TYPE`, the ids are split per type and written as one clause per kind:

```sql
SELECT t.ID_CONTENT, t.CONTENT_TYPE FROM (
  SELECT m.ID_MOVIE AS ID_CONTENT, 'movie' AS CONTENT_TYPE, m.DAT_RELEASE AS DAT_FIRST_AIR
  FROM T_WC_T2S_MOVIE m ...
  UNION
  SELECT s.ID_SERIE AS ID_CONTENT, 'serie' AS CONTENT_TYPE, s.DAT_FIRST_AIR
  FROM T_WC_T2S_SERIE s ...
) AS t
ORDER BY t.DAT_FIRST_AIR ASC
LIMIT 50
```

writes `ASSERTIONS_QUERY_RESULT = "ID_MOVIE IN (...) AND ID_SERIE IN (...)"`. This needs no new assertion syntax: the evaluator already synthesizes virtual `ID_MOVIE` / `ID_SERIE` / `ID_PERSON` columns from a unified `ID_CONTENT` + `CONTENT_TYPE` result set, so each clause scores against its own half, and the `AND` requires both halves to be present. Supported `CONTENT_TYPE` values are `movie`, `serie` and `person`; any other value skips the eval rather than guessing. The id cap applies to the combined total.

The one-column form is unchanged and remains right for a single-kind question (`ID_SERIE`, `ID_PERSON`, ...).

> Second writer on `T_WC_T2S_EVALUATION` (authored via the `tmdb-front` back office), scoped to the two assertion-refresh columns only. See backlog AES-05 / TMDB-MOVIE-PREPROCESS-026.

---

## Common Patterns

| Pattern | Description |
|---------|-------------|
| Chunk processing | Most copy processes iterate over source IDs in batches of 1000 to avoid memory pressure. |
| `INSERT … ON DUPLICATE KEY UPDATE` | Idempotent upsert — safe to re-run without duplicating data. |
| Staging rebuild + atomic swap | Processes 7, 8, 11–26, 32–35, and 40 rebuild eligible targets into `*_BUILD`, atomically swap with `RENAME TABLE`, and automatically drop `*_OLD` after success. |
| `cp.f_sqlupdatearray()` | Generic upsert helper from the `citizenphil` module. |
| Multi-mechanism element resolution | Processes 41 (custom-collection), 42, and 45 combine multiple sources with `UNION ALL` + `GROUP BY`. |
| Wikidata filter | Any movie or serie written to a T2S junction table must satisfy `ADULT = 0 AND ID_WIKIDATA IS NOT NULL AND ID_WIKIDATA <> ''`. |
| Shared Wikidata image lookup | `f_getwikidataimagepath()` resolves the first non-empty `WIKIPEDIA_IMAGE_PATH` from `T_WC_WIKIDATA_ITEM_V1`, `T_WC_WIKIDATA_MOVIE_V1`, `T_WC_WIKIDATA_SERIE_V1`, then `T_WC_WIKIDATA_PERSON_V1`. |
| Full stale delete | Some dimension processes delete parent rows whose source record (TMDb list/collection/custom list or Wikidata property) no longer exists, in addition to orphan link cleanup. |
| Wikidata-property driving pre-filter | Processes 43, 44, 46, and 47 do not iterate every distinct item value of a property. They read the V2 statements (`T_WC_WIKIDATA_STATEMENT` + `T_WC_WIKIDATA_ITEM_VALUE`) through the helpers `f_persondrivingsql()` / `f_awarddrivingsql()`. Group/death (43/46) pre-filter to items with ≥ 2 linked TMDb persons (`GROUP BY … HAVING COUNT(DISTINCT ID_PERSON) >= 2`); award/nomination (44/47) pre-filter to items with ≥ 1 linked T2S movie/series/person (OR'd `EXISTS`). Each end-of-process stale delete is the exact inverse of its pre-filter. |
| Server variables | `cp.f_setservervariable()` persists the current process/record for external monitoring. |

---

## Source → Target Table Map

| Source tables | Target T2S tables |
|---------------|-------------------|
| T_WC_TMDB_MOVIE | T_WC_T2S_MOVIE, T_WC_TMDB_MOVIE_LANG_META |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P462) | T_WC_TMDB_MOVIE (colour flags, COLOR_SOURCE), T_WC_T2S_MOVIE_TECHNICAL (color_movie / black_and_white_movie) |
| T_WC_TMDB_SERIE | T_WC_T2S_SERIE |
| T_WC_WIKIDATA_STATEMENT (P31 song cone, P175, P577, P942, P2550, P10664) + Wikipedia music-section links + T_WC_T2S_WIKIPEDIA_SONG | T_WC_T2S_SONG, T_WC_T2S_SONG_PERFORMER, T_WC_T2S_MOVIE_SONG, T_WC_T2S_SERIE_SONG (process 77) |
| T_WC_TMDB_PERSON | T_WC_T2S_PERSON |
| T_WC_TMDB_COMPANY | T_WC_T2S_COMPANY |
| T_WC_TMDB_NETWORK | T_WC_T2S_NETWORK |
| T_WC_TMDB_PERSON_MOVIE | T_WC_T2S_PERSON_MOVIE |
| T_WC_TMDB_PERSON_SERIE | T_WC_T2S_PERSON_SERIE |
| T_WC_TMDB_MOVIE_GENRE | T_WC_T2S_MOVIE_GENRE |
| T_WC_TMDB_SERIE_GENRE | T_WC_T2S_SERIE_GENRE |
| T_WC_TMDB_MOVIE_SIMILAR | T_WC_T2S_MOVIE_SIMILAR |
| T_WC_TMDB_MOVIE_RECOMMENDATION | T_WC_T2S_MOVIE_RECOMMENDATION |
| T_WC_TMDB_SERIE_SIMILAR | T_WC_T2S_SERIE_SIMILAR |
| T_WC_TMDB_SERIE_RECOMMENDATION | T_WC_T2S_SERIE_RECOMMENDATION |
| T_WC_TMDB_MOVIE_COMPANY | T_WC_T2S_MOVIE_COMPANY |
| T_WC_TMDB_SERIE_COMPANY | T_WC_T2S_SERIE_COMPANY |
| T_WC_TMDB_SERIE_NETWORK | T_WC_T2S_SERIE_NETWORK |
| T_WC_TMDB_MOVIE_PRODUCTION_COUNTRY | T_WC_T2S_MOVIE_PRODUCTION_COUNTRY |
| T_WC_TMDB_SERIE_PRODUCTION_COUNTRY | T_WC_T2S_SERIE_PRODUCTION_COUNTRY |
| T_WC_TMDB_MOVIE_ORIGIN_COUNTRY | T_WC_T2S_MOVIE_ORIGIN_COUNTRY |
| T_WC_TMDB_SERIE_ORIGIN_COUNTRY | T_WC_T2S_SERIE_ORIGIN_COUNTRY |
| T_WC_TMDB_MOVIE_SPOKEN_LANGUAGE | T_WC_T2S_MOVIE_SPOKEN_LANGUAGE |
| T_WC_TMDB_SERIE_SPOKEN_LANGUAGE | T_WC_T2S_SERIE_SPOKEN_LANGUAGE |
| T_WC_TMDB_COMPANY_IMAGE | T_WC_T2S_COMPANY_IMAGE |
| T_WC_TMDB_MOVIE_IMAGE | T_WC_T2S_MOVIE_IMAGE |
| T_WC_TMDB_NETWORK_IMAGE | T_WC_T2S_NETWORK_IMAGE |
| T_WC_TMDB_PERSON_IMAGE | T_WC_T2S_PERSON_IMAGE |
| T_WC_TMDB_SERIE_IMAGE | T_WC_T2S_SERIE_IMAGE |
| T_WC_TMDB_MOVIE_VIDEO | T_WC_T2S_MOVIE_VIDEO |
| T_WC_TMDB_SERIE_VIDEO | T_WC_T2S_SERIE_VIDEO |
| T_WC_TMDB_SEASON | T_WC_T2S_SEASON |
| T_WC_TMDB_EPISODE | T_WC_T2S_EPISODE |
| T_WC_TMDB_PERSON_SEASON | T_WC_T2S_PERSON_SEASON |
| T_WC_TMDB_PERSON_EPISODE | T_WC_T2S_PERSON_EPISODE |
| T_WC_TMDB_SEASON_IMAGE | T_WC_T2S_SEASON_IMAGE |
| T_WC_TMDB_EPISODE_IMAGE | T_WC_T2S_EPISODE_IMAGE |
| T_WC_TMDB_SEASON_VIDEO | T_WC_T2S_SEASON_VIDEO |
| T_WC_TMDB_EPISODE_VIDEO | T_WC_T2S_EPISODE_VIDEO |
| T_WC_TMDB_GENRE / T_WC_TMDB_GENRE_LANG | T_WC_T2S_GENRE, T_WC_T2S_GENRE_LANG |
| T_WC_TMDB_PERSON_ALSO_KNOWN_AS (T2S persons only) | T_WC_T2S_PERSON_ALSO_KNOWN_AS |
| T_WC_WIKIDATA_MOVIE / _SERIE (labels, aliases), P1476 statements, minus the TMDb titles | T_WC_T2S_MOVIE_TITLE_ALIAS, T_WC_T2S_SERIE_TITLE_ALIAS |
| T_WC_TMDB_LIST / T_WC_CUSTOM_LIST (TARGET_TABLE=1) | T_WC_T2S_LIST, T_WC_T2S_MOVIE_LIST, T_WC_T2S_SERIE_LIST |
| T_WC_TMDB_COLLECTION / T_WC_CUSTOM_LIST (TARGET_TABLE=2) | T_WC_T2S_COLLECTION, T_WC_T2S_MOVIE_COLLECTION, T_WC_T2S_SERIE_COLLECTION |
| T_WC_TMDB_KEYWORD / T_WC_TMDB_LIST / T_WC_TMDB_COLLECTION | T_WC_T2S_TOPIC |
| T_WC_TMDB_KEYWORD.NAME_FR (translated by Claude, process 80; copied by process 78) | T_WC_T2S_TOPIC.TOPIC_NAME_FR |
| T_WC_IMSDB_SCRIPT_TOPIC (themes of confidence high read by Claude in the screenplays, process 79), T_WC_IMSDB_SCRIPT_PLACE (main settings, process 72 step 3c-bis) | T_WC_T2S_MOVIE_TOPIC, T_WC_T2S_MOVIE_LOCATION (rows of SOURCE = 'screenplay') |
| T_WC_TMDB_MOVIE (technical fields) | T_WC_T2S_TECHNICAL, T_WC_T2S_MOVIE_TECHNICAL |
| T_WC_WIKIDATA_ITEM_V1 | T_WC_T2S_ITEM |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P463, P108, P54) / T_WC_CUSTOM_LIST (TARGET_TABLE=3) | T_WC_T2S_GROUP, T_WC_T2S_PERSON_GROUP |
| T_WC_T2S_PERSON_GROUP + T_WC_T2S_PERSON_MOVIE / _SERIE / _SEASON / _EPISODE, T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P161, P175, P58, P86, P170, P162, P57, P725) | T_WC_T2S_GROUP_MOVIE, T_WC_T2S_GROUP_SERIE |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P840, P915), T_WC_WIKIDATA_COORDINATE_VALUE (P625) | T_WC_T2S_LOCATION, T_WC_T2S_LOCATION_CLASS, T_WC_T2S_LOCATION_ANCESTOR, T_WC_T2S_MOVIE_LOCATION, T_WC_T2S_SERIE_LOCATION, T_WC_T2S_EPISODE_LOCATION |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P144) | T_WC_T2S_SOURCE_WORK, T_WC_T2S_SOURCE_WORK_CLASS, T_WC_T2S_MOVIE_SOURCE_WORK, T_WC_T2S_SERIE_SOURCE_WORK |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_QUANTITY_VALUE (P2130, P2142) and their qualifiers | T_WC_T2S_WORK_FINANCE |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P166) | T_WC_T2S_AWARD, T_WC_T2S_MOVIE_AWARD, T_WC_T2S_SERIE_AWARD, T_WC_T2S_PERSON_AWARD |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P106), T_WC_WIKIDATA_ITEM | T_WC_T2S_OCCUPATION, T_WC_T2S_PERSON_OCCUPATION |
| T_WC_CUSTOM_LIST (TARGET_TABLE=4) | T_WC_T2S_MOVEMENT, T_WC_T2S_MOVIE_MOVEMENT, T_WC_T2S_SERIE_MOVEMENT |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P509, P1196) | T_WC_T2S_DEATH, T_WC_T2S_PERSON_DEATH |
| T_WC_WIKIDATA_STATEMENT + T_WC_WIKIDATA_ITEM_VALUE (P1411) | T_WC_T2S_NOMINATION, T_WC_T2S_MOVIE_NOMINATION, T_WC_T2S_SERIE_NOMINATION, T_WC_T2S_PERSON_NOMINATION |
| T_WC_T2S_PERSON_MOVIE / T_WC_T2S_PERSON_SERIE (acting credits, Process 48, in no scope) | T_WC_TMDB_CHARACTER, T_WC_TMDB_MOVIE_CHARACTER, T_WC_TMDB_SERIE_CHARACTER, T_WC_TMDB_PERSON_CHARACTER |
| T_WC_WIKIDATA_STATEMENT with its qualifiers (P453 on P161 / P725, P674, P1441) + T_WC_T2S_PERSON_MOVIE / T_WC_T2S_PERSON_SERIE (Process 82) | T_WC_T2S_CHARACTER, T_WC_T2S_CHARACTER_ITEM, T_WC_T2S_CHARACTER_ALIAS, T_WC_T2S_MOVIE_CHARACTER, T_WC_T2S_SERIE_CHARACTER, T_WC_T2S_PERSON_CHARACTER |
