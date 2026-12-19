#!/bin/bash

# On-demand build of T_WC_T2S_MOVIE_LIKE (Process 87 ONLY, TMDB-MOVIE-PREPROCESS-085):
# "movies like X", the 50 films most like each film with 10,000 IMDb votes or more, from
# the T2S topics they share. The main nightly run rebuilds it too, right after Process 37;
# this wrapper is for the first build and for a rerun after a topic change, without the
# whole pipeline. Reuses the same image + env file as the main job;
# TMDB_PREPROCESS_SCOPE=movie-like (passed via -e, overriding the env file) restricts the
# run to Process 87. The table is created by the first run: no migration needed.
#
# Runs in the FOREGROUND (no -d) so the counts and timings print live.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-movie-like) ]; then
    echo "tmdb-movie-preprocess-movie-like Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=movie-like \
        --name tmdb-movie-preprocess-movie-like \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-movie-like run finished."
fi
