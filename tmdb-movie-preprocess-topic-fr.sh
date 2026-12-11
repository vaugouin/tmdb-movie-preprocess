#!/bin/bash

# French topic names by Claude (Process 78 ONLY), on demand. TMDB-MOVIE-PREPROCESS-078.
#
# Process 78 fills T_WC_T2S_TOPIC.TOPIC_NAME_FR from the English TOPIC_NAME with the
# Anthropic Messages API, for the topics whose French name is NULL or empty, at most
# TOPIC_FR_MAX_PER_RUN of them per run (default 2000, most used topics first). It needs
# ANTHROPIC_API_KEY in the .env below; without it the process logs one line and does nothing.
#
# In the main scope, 78 runs right after 3, so the ~14,500 existing topics are translated
# over a few nightly runs anyway: this wrapper only hurries the first pass (run it a few
# times, or raise TOPIC_FR_MAX_PER_RUN for one run), and serves reruns.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-topic-fr) ]; then
    echo "tmdb-movie-preprocess-topic-fr Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=topic-fr \
        --name tmdb-movie-preprocess-topic-fr \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-topic-fr run finished."
fi
