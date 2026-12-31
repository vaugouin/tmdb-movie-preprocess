#!/bin/bash

# Merge of the Wikipedia award results (Process 89 ONLY), on demand. WIKIPEDIA-CRAWLER-037.
#
# Process 89 carries the award results Claude read on the Wikipedia pages
# (T_WC_T2S_WIKIPEDIA_AWARD), when Wikidata does not give them, into the six award and
# nomination link tables, with SOURCE = 'wikipedia'. Its rules are at the head of
# tmdb_preprocess_wikipedia_awards.py. In the main scope it runs right after 47.
#
#   DRY_RUN=1 ./tmdb-movie-preprocess-wikipedia-awards.sh    counts, writes nothing
#   ./tmdb-movie-preprocess-wikipedia-awards.sh              writes
#
# To undo: DELETE the rows of SOURCE 'wikipedia' of the six tables, and take 89 out of the
# main scope; processes 44 and 47 restore their own ranks and counts at the next run.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-wikipedia-awards) ]; then
    echo "tmdb-movie-preprocess-wikipedia-awards Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=wikipedia-awards \
        -e TMDB_WIKIPEDIA_AWARD_DRY_RUN="${DRY_RUN:-0}" \
        --name tmdb-movie-preprocess-wikipedia-awards \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-wikipedia-awards run finished."
fi
