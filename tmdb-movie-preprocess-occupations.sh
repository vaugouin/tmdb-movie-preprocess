#!/bin/bash

# On-demand rebuild of the occupations of the persons (Process 88 ONLY,
# TMDB-MOVIE-PREPROCESS-013): T_WC_T2S_OCCUPATION and T_WC_T2S_PERSON_OCCUPATION, from the
# Wikidata P106 statements. The main nightly run rebuilds them too, after Process 77; this
# wrapper is for the first build and for reruns, without the whole pipeline. The tables are
# created by the first run: no migration needed. The process skips itself, and says so, while
# wikidata-crawler loads the Wikidata tables.
#
# Runs in the FOREGROUND (no -d) so the counts print live.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-occupations) ]; then
    echo "tmdb-movie-preprocess-occupations Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=occupations \
        --name tmdb-movie-preprocess-occupations \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-occupations run finished."
fi
