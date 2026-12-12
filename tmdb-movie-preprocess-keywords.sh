#!/bin/bash

# TMDb keywords with Claude (Processes 81, 80 and 78 ONLY), on demand. TMDB-MOVIE-PREPROCESS-080.
#
# 81 classifies the keywords without a topic flag (used on 5+ works) as topics or not, 80
# translates the keywords without a French name into T_WC_TMDB_KEYWORD.NAME_FR, 78 copies
# the French names into T_WC_T2S_TOPIC.TOPIC_NAME_FR. They need ANTHROPIC_API_KEY in the .env
# below, and doc/sql/migration-080-keyword-name-fr.sql applied once.
#
# In the main scope they run every night around process 3, so this wrapper serves the first
# pass over the ~109,000 keywords and reruns. Optional argument: the number of keywords 80
# translates in this run (KEYWORD_FR_MAX_PER_RUN), e.g. 120000 for the whole first pass.
# Newly accepted keywords become topics at the next main run (process 3 is not in this scope).

if [ $(docker ps -q -f name=tmdb-movie-preprocess-keywords) ]; then
    echo "tmdb-movie-preprocess-keywords Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    extra=()
    if [ -n "$1" ]; then
        extra=(-e "KEYWORD_FR_MAX_PER_RUN=$1")
    fi
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=keywords \
        "${extra[@]}" \
        --name tmdb-movie-preprocess-keywords \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-keywords run finished."
fi
