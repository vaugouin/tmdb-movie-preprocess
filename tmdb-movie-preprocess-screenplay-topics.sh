#!/bin/bash

# Themes read in the screenplays (Process 79 ONLY), on demand. LLM-TASKS-015.
#
# Process 79 carries into T_WC_T2S_MOVIE_TOPIC the themes of confidence high that Claude read
# in the IMSDb screenplays (T_WC_IMSDB_SCRIPT_TOPIC, written by imsdb-scripts-to-tmdb), as rows
# of SOURCE 'screenplay', and removes the ones the facts no longer give. It calls no model and
# needs no key. Prerequisite once: doc/sql/migration-llm-tasks-015-link-source.sql; without it
# the process logs what is missing and does nothing.
#
# In the main scope, 79 runs every night after 3 and 78: this wrapper serves the first carry
# right after the migration, and a rerun after a new reading of the scripts. The main settings
# of the same screenplays are carried by Process 72: tmdb-movie-preprocess-locations.sh.
#
# Do not run it while the nightly main run is inside Process 3 (T2S_TOPIC): Process 3 deletes
# the links of a topic, then writes them back pair by pair, and a screenplay link committed in
# between for one of those pairs would be taken over as it is, label included.

if [ $(docker ps -q -f name=tmdb-movie-preprocess-screenplay-topics) ]; then
    echo "tmdb-movie-preprocess-screenplay-topics Docker container is already running."
else
    cd /home/debian/docker/tmdb-movie-preprocess
    docker build -t tmdb-movie-preprocess-python-app .
    docker run --rm --network="host" \
        --env-file /home/debian/docker/tmdb-movie-preprocess/.env \
        -e TMDB_PREPROCESS_SCOPE=screenplay-topics \
        --name tmdb-movie-preprocess-screenplay-topics \
        tmdb-movie-preprocess-python-app
    echo "tmdb-movie-preprocess-screenplay-topics run finished."
fi
