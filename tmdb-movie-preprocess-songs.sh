#!/bin/bash

# Rebuild of the songs (Process 77 ONLY), on demand. TMDB-MOVIE-PREPROCESS-077.
#
# T_WC_T2S_SONG (song, single and musical-work items of Wikidata, with their performers P175),
# T_WC_T2S_SONG_PERFORMER, the match of the songs Claude read on Wikipedia pages
# (T_WC_T2S_WIKIPEDIA_SONG.SONG_ID_WIKIDATA) and the links T_WC_T2S_MOVIE_SONG /
# T_WC_T2S_SERIE_SONG.
#
# BEFORE, once: doc/sql/migration-077-song-performer.sql (route 2). Without it the process
# skips and says so in strtmdbmoviepreprocesssongskipped; it also skips while wikidata-crawler
# loads.
# In the main scope it runs after 75 and before 76. This wrapper is for the first pass and
# for reruns. AFTER: run doc/sql/test-077-songs.sql.
#
# Runs in the FOREGROUND (no -d): the counts print as it goes.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-songs) ]; then
    echo "tmdb-movie-preprocess-songs Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=songs \
        --name tmdb-movie-preprocess-songs \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-songs run finished."
fi
