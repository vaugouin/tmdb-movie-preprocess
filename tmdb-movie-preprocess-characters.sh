#!/bin/bash

# Rebuild of the character entity (Process 82 ONLY), on demand.
# TMDB-MOVIE-PREPROCESS-079.
#
# Rebuilds in full T_WC_T2S_CHARACTER, T_WC_T2S_CHARACTER_ITEM, T_WC_T2S_CHARACTER_ALIAS,
# T_WC_T2S_MOVIE_CHARACTER, T_WC_T2S_SERIE_CHARACTER and T_WC_T2S_PERSON_CHARACTER from the
# Wikidata V2 statements (P453 role qualifier of P161 / P725, P674, P1441) and the TMDb cast
# credits of T_WC_T2S_PERSON_MOVIE / T_WC_T2S_PERSON_SERIE. The rules are at the top of
# tmdb_preprocess_characters.py.
#
# PREREQUISITE, once: doc/sql/migration-079-t2s-character.sql applied on the live base.
# Without it the process is skipped and says why (strtmdbmoviepreprocesscharacterskipped).
#
# SKIPPED WHILE wikidata-crawler LOADS its tables (same guard as the locations and the
# source works): run it again once the crawler is idle.
#
# THIS SCOPE DOES NOT FILL THE IMAGE COLUMNS of T_WC_T2S_CHARACTER.
#
# AFTER: run doc/sql/test-079-character-build.sql again; it replays the same statements on
# temporary tables and checks the ids the evaluations assert.
#
# Runs in the FOREGROUND (no -d): the counts print as it goes.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-characters) ]; then
    echo "tmdb-movie-preprocess-characters Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    # Rebuild so the image carries the latest code.
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=characters \
        --name tmdb-movie-preprocess-characters \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-characters run finished."
fi
