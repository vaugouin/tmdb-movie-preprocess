#!/bin/bash

# Rebuild of what the entity pages of the web front show (Process 76 ONLY), on demand.
#
# Fills the page columns of T_WC_T2S_MOVIE, _SERIE, _PERSON, _SEASON and _EPISODE added by
# doc/sql/migration-t2s-page-details.sql (refresh dates, social ids, Wikipedia format line,
# place of birth, OMDb awards and US box office, series critics scores), then rebuilds the
# tables the process creates by itself: T_WC_T2S_KEYWORD, _MOVIE_KEYWORD, _SERIE_KEYWORD,
# _MOVIE_WATCH_PROVIDER, _SERIE_WATCH_PROVIDER, _MOVIE_RELEASE_DATE, _COUNTRY, _LANGUAGE,
# _SEASON_LANG and _EPISODE_LANG.
#
# In the main scope it runs after every T2S copy. This wrapper is for the first pass right
# after the migration, and for reruns. Columns the migration has not added yet are skipped
# (server variable strtmdbmoviepreprocesspagedetailscolumnsmissing counts them).
#
# Runs in the FOREGROUND (no -d): the counts print as it goes.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-page-details) ]; then
    echo "tmdb-movie-preprocess-page-details Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=page-details \
        --name tmdb-movie-preprocess-page-details \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-page-details run finished."
fi
