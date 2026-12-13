#!/bin/bash

# Usage: ./local_test.sh [--incremental|--persist] [--no-cache]
# Builds the images and runs the pipeline (steps 1-9), leaving mongodb
# running. Then run ./system_tests.sh to validate them; the full test is
#   ./local_test.sh --incremental && ./system_tests.sh
# Arguments:
#   --incremental: Run Full Production Flow (scrape then publish as separate executions) - default
#   --persist: Run Loop/Persistent mode (runs continuously)
#   --no-cache: Build Docker images without cache

TEST_MODE=""
BUILD_NO_CACHE="N"

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --incremental)
            TEST_MODE="production"
            shift
            ;;
        --persist)
            TEST_MODE="loop"
            shift
            ;;
        --no-cache)
            BUILD_NO_CACHE="y"
            shift
            ;;
        *)
            echo "Unknown argument: $1"
            echo "Usage: ./local_test.sh [--incremental|--persist] [--no-cache]"
            exit 1
            ;;
    esac
done

# If test mode not provided via flags, prompt interactively
if [ -z "$TEST_MODE" ]; then
    echo ""
    echo "Select test mode:"
    echo "1) --incremental - Full Production Flow (default - run scrape then publish as separate executions)"
    echo "2) --persist - Loop/Persistent mode (runs continuously)"
    read -p "Enter choice (incremental/persist): (Enter for incremental) " TEST_MODE_INPUT
    TEST_MODE_INPUT=${TEST_MODE_INPUT:-incremental}
    
    if [ "$TEST_MODE_INPUT" == "persist" ]; then
        TEST_MODE="loop"
    else
        TEST_MODE="production"
    fi
    
    echo ""
    read -p "Do you want to build without cache? (y/N): (Enter for N) " BUILD_NO_CACHE
    BUILD_NO_CACHE=${BUILD_NO_CACHE:-N}
fi

# Steps 1-2: the test environment, shared with system_tests.sh.
source "$(dirname "$0")/test_env.sh"


# The one polling loop of this script (#204). Run a check every 5 s until it
# returns 0 (done) or 2 (failed for good), or until timeout_seconds pass.
# A timeout of 0 means no limit. Usage: wait_until <timeout_seconds> <what> <check...>
wait_until() {
    local timeout_seconds=$1
    local what=$2
    shift 2
    local waited=0

    while true; do
        # Step 1: one look. The check runs in this shell, so it can set variables.
        "$@"
        local result=$?
        if [ $result -eq 0 ]; then
            return 0
        elif [ $result -eq 2 ]; then
            return 1
        fi

        # Step 2: give up after the timeout, otherwise look again in 5 s.
        if [ "$timeout_seconds" -gt 0 ] && [ $waited -ge "$timeout_seconds" ]; then
            echo -e "\033[31mTimeout after ${timeout_seconds}s waiting for $what. Exiting.\033[0m"
            return 1
        fi
        echo "Waiting for $what... (${waited}s)"
        sleep 5
        waited=$((waited + 5))
    done
}

# One look at a container's Docker health: 0 healthy, 2 unhealthy, 1 not yet.
container_is_healthy() {
    local container_name=$1
    health_status=$(docker inspect --format='{{.State.Health.Status}}' "$container_name" 2>/dev/null)
    if [ "$health_status" == "healthy" ]; then
        echo "$container_name is healthy."
        return 0
    elif [ "$health_status" == "unhealthy" ]; then
        echo -e "\033[31m$container_name is unhealthy. Exiting.\033[0m"
        return 2
    fi
    return 1
}

# Wait up to 100 s for a container to report healthy.
check_container_health() {
    wait_until 100 "$1 to become healthy" container_is_healthy "$1"
}

# `docker compose up` exits 0 even when the container it ran exited non-zero,
# so read the container's own exit code.
container_exit_code() {
    docker inspect --format='{{.State.ExitCode}}' "$1" 2>/dev/null
}

# Run the same script as the daily quality gate (scripts/quality_gate.sh).
# The test scrapes only a few files (LIMIT, two chains), so rate and coverage
# floors are 0. What must hold: every indicator was computed, no downloaded
# file was lost before the parser, and no parsed file is missing from the
# output CSVs. Usage: run_quality_gate [docker args...] -- [gate args...]
run_quality_gate() {
    local docker_args=()
    while [ $# -gt 0 ] && [ "$1" != "--" ]; do
        docker_args+=("$1")
        shift
    done
    [ "$1" == "--" ] && shift
    docker run --rm "${docker_args[@]}" \
        -e QUALITY_SCRAPER_MIN_DOWNLOAD_SUCCESS_RATE=0 \
        -e QUALITY_PARSER_MIN_PARSE_SUCCESS_RATE=0 \
        -e QUALITY_SCRAPER_MAX_NO_DATA_SCRAPERS=${QUALITY_SCRAPER_MAX_NO_DATA_SCRAPERS:-2} \
        -e QUALITY_MIN_END_TO_END_COVERAGE=0 \
        -e QUALITY_MAX_UNPARSED_DOWNLOADS=0 \
        -e QUALITY_MAX_NOT_IN_CSV=0 \
        erlichsefi/data-fetcher:${IMAGE_TAG} ./scripts/quality_gate.sh "$@"
    if [ $? -ne 0 ]; then
        echo -e "\033[31mQuality indicators failed. Exiting.\033[0m"
        return 1
    fi
}

# With PERF_OUT set, sample the container's cgroup every second while it runs
# and write $PERF_OUT/<label>.json: peak memory (as docker stats counts it,
# without inactive page cache), CPU-seconds and wall time (#184).
sample_container_usage() {
    local container_name=$1
    local out=$2
    local peak=0 cpu_usec=0 start
    start=$(date +%s)
    while [ "$(docker inspect -f '{{.State.Running}}' "$container_name" 2>/dev/null)" == "true" ]; do
        # cgroup v2 first, then v1. CPU is printed in microseconds.
        read -r mem cpu < <(docker exec "$container_name" sh -c '
            c=/sys/fs/cgroup
            if [ -f $c/memory.current ]; then
                cur=$(cat $c/memory.current)
                inactive=$(awk "/^inactive_file /{print \$2}" $c/memory.stat)
                usage=$(awk "/^usage_usec /{print \$2}" $c/cpu.stat)
            else
                cur=$(cat $c/memory/memory.usage_in_bytes)
                inactive=$(awk "/^total_inactive_file /{print \$2}" $c/memory/memory.stat)
                usage=$(( $(cat $c/cpuacct/cpuacct.usage) / 1000 ))
            fi
            echo $((cur - inactive)) $usage' 2>/dev/null)
        # Numbers only: when the container exits between the check above and
        # the exec, docker prints its exec error on stdout, which must not
        # end the sampling before the result is written.
        if [[ "$mem" =~ ^-?[0-9]+$ && "$cpu" =~ ^[0-9]+$ ]]; then
            [ "$mem" -gt "$peak" ] && peak=$mem
            cpu_usec=$cpu
        fi
        sleep 1
    done
    echo "{\"peak_mem_mb\": $((peak / 1048576)), \"cpu_s\": $((cpu_usec / 1000000)), \"wall_s\": $(( $(date +%s) - start ))}" > "$out"
}

# One look at a running data processor, for run_data_processor_watching_health:
# 0 once it exited, 2 when it turned unhealthy or has no health check, 1 while
# it runs. Sets seen_healthy=true once it reports healthy.
fetcher_exited_while_healthy() {
    local container_name=$1
    local state running health_status
    state=$(docker inspect -f '{{.State.Running}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container_name" 2>/dev/null)
    running=${state%% *}
    health_status=${state#* }
    # A passed check counts even when it fell between two looks: a short run
    # can be healthy for only a few seconds, and this looks every 5 s.
    if docker inspect -f '{{if .State.Health}}{{range .State.Health.Log}}{{.ExitCode}} {{end}}{{end}}' "$container_name" 2>/dev/null | grep -qw 0; then
        seen_healthy=true
    fi
    if [ "$running" != "true" ]; then
        return 0
    fi
    if [ "$health_status" == "unhealthy" ]; then
        # Docker can report unhealthy as the container stops, right after the
        # run ended: look again, and leave the verdict to the exit code then.
        sleep 2
        if [ "$(docker inspect -f '{{.State.Running}}' "$container_name" 2>/dev/null)" != "true" ]; then
            return 0
        fi
        echo -e "\033[31m$container_name turned unhealthy while running:\033[0m"
        docker inspect -f '{{range .State.Health.Log}}{{.End}} exit={{.ExitCode}} {{.Output}}{{end}}' "$container_name"
        return 2
    elif [ "$health_status" == "none" ]; then
        echo -e "\033[31m$container_name has no health check. Exiting.\033[0m"
        return 2
    elif [ "$health_status" == "healthy" ]; then
        seen_healthy=true
    fi
    return 1
}

# Run the data processor for one OPERATION and watch Docker's health status of
# the container while it runs: it must never turn unhealthy, and with
# require_healthy=true it must report healthy at least once (#129).
# With PERF_OUT set, also record its resource usage under the label $2.
run_data_processor_watching_health() {
    local require_healthy=$1
    local perf_label=$2
    local container_name="data-fetcher"
    local seen_healthy=false
    local sampler_pid=""

    docker compose up -d data_processor || return 1
    docker logs -f "$container_name" &
    local logs_pid=$!
    if [ -n "$PERF_OUT" ] && [ -n "$perf_label" ]; then
        mkdir -p "$PERF_OUT"
        sample_container_usage "$container_name" "$PERF_OUT/$perf_label.json" &
        sampler_pid=$!
    fi

    # Watch until the container exits, with no time limit (the job has one).
    if ! wait_until 0 "$container_name to finish" fetcher_exited_while_healthy "$container_name"; then
        kill $logs_pid 2>/dev/null
        return 1
    fi
    kill $logs_pid 2>/dev/null
    [ -n "$sampler_pid" ] && wait "$sampler_pid"

    exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$container_name")
    if [ "$exit_code" != "0" ]; then
        echo -e "\033[31m$container_name exited with code $exit_code\033[0m"
        return 1
    fi
    if [ "$require_healthy" == "true" ] && [ "$seen_healthy" != "true" ]; then
        echo -e "\033[31m$container_name never reported healthy while running\033[0m"
        return 1
    fi
    echo "$container_name finished; health while running: never unhealthy, seen healthy=$seen_healthy"
}

echo "Step 3: Stopping and removing existing Docker containers"
docker compose down -v
docker compose rm -f
# The services have fixed container names, so a leftover from a run under a
# different compose project name (or a cancelled run) would block this one.
docker rm -f raw-data-mongodb data-fetcher >/dev/null 2>&1 || true

echo "Step 4: Cleaning app data directory"
# Compose binds the app_data volume to $APP_DATA_PATH itself, so the container's
# dumps, outputs, status and push cache live directly in it. Empty it, so a run
# that stopped early (failed, cancelled, timed out) can't leak into this one (#203).

# Step 4.1: refuse to delete when the path is unset or '/'. In CI the path is the
# test's own system_test_app_data folder, set in system_test_pr.yml.
if [ -z "$APP_DATA_PATH" ] || [ "$APP_DATA_PATH" == "/" ]; then
    echo -e "\033[31mAPP_DATA_PATH is empty or '/'; refusing to clean it. Exiting.\033[0m"
    exit 1
fi

# Step 4.2: delete everything inside it, hidden files too. The container writes
# as root, so delete from a container; the folder itself stays for the bind mount.
mkdir -p "$APP_DATA_PATH"
docker run --rm -v "$APP_DATA_PATH":/app_data alpine:3.20 \
    sh -c 'find /app_data -mindepth 1 -delete' || exit 1
echo "Cleaned contents of $APP_DATA_PATH including hidden files"

echo "Step 6: Building Docker images from this checkout"
# Build the same way publish_docker.yml does (scripts/build_docker.sh), under a
# local tag that compose then uses. Always build: the fetcher names a published
# image, and without a local build `docker compose up` pulls them, so the
# test would skip this code.
export IMAGE_TAG=local
BUILD_ARGS=(--tag "$IMAGE_TAG")
if [[ "$BUILD_NO_CACHE" =~ ^[Yy]$ ]]; then
    BUILD_ARGS+=(--no-cache)
fi

if ! ./scripts/build_docker.sh --target data_processing "${BUILD_ARGS[@]}"; then
    echo -e "\033[31mDocker build failed. Exiting.\033[0m"
    exit 1
fi

echo "Step 7: Starting MongoDB (from docker-compose.ci.yml; the test publishes to it)"
docker compose up -d mongodb

# The data processor pings MongoDB once at start-up and exits if it is not up,
# so wait until it answers. On failure print its logs, which CI otherwise loses.
echo "Step 7.1: Waiting for MongoDB to accept connections"
mongo_ready=false
for _ in $(seq 1 60); do
    if docker exec raw-data-mongodb mongosh --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; then
        mongo_ready=true
        break
    fi
    sleep 2
done
if [ "$mongo_ready" != "true" ]; then
    echo -e "\033[31mMongoDB did not accept connections within 120 seconds. Its logs:\033[0m"
    docker ps -a --filter name=raw-data-mongodb
    docker logs --tail 100 raw-data-mongodb
    exit 1
fi

echo "Step 8: Starting data processor"

if [ "$TEST_MODE" == "production" ]; then
    echo "Step 8.1: Running SCRAPE operation (scraping,converting,clean_dump_files,api_update)"
    export OPERATION="scraping,converting,clean_dump_files,api_update"
    run_data_processor_watching_health true scrape
    
    if [ $? -ne 0 ] || [ "$(container_exit_code data-fetcher)" != "0" ]; then
        echo -e "\033[31mScrape operation failed. Exiting.\033[0m"
        exit 1
    fi
    
    echo "Step 8.2: Scrape operation completed successfully"

    if [ -n "$PERF_OUT" ]; then
        # By this script's folder: the main run calls it from main's checkout.
        "$(dirname "$0")/perf_collect_files.sh" "$APP_DATA_PATH/scraping_status" "$PERF_OUT" || exit 1
    fi

    echo "Step 8.2.1: Checking the quality indicators aggregated locally, before publishing"
    run_quality_gate -v "${APP_DATA_PATH}/quality:/quality:ro" -- --cache-dir /quality || exit 1

    echo "Step 8.3: Running PUBLISHING operation (publishing,clean_all_source_data)"
    export OPERATION="publishing,clean_all_source_data"
    run_data_processor_watching_health false publish
    
    if [ $? -ne 0 ] || [ "$(container_exit_code data-fetcher)" != "0" ]; then
        echo -e "\033[31mPublishing operation failed. Exiting.\033[0m"
        exit 1
    fi
    
    echo "Step 8.4: Publishing operation completed successfully"
else
    echo "Step 8.1: Running in Loop/Persistent mode"
    
    export STOP_DAG_CONDITION=NEVER
    export SECOND_TO_WAIT_BETWEEN_OPERATIONS=0
    export EXEC_FINAL_OPERATIONS_CONDITION=ONCE
    export SECOND_TO_WAIT_AFTER_FINAL_OPERATIONS=60000
    
    docker compose up data_processor -d
    
    echo "Step 8.2: Waiting until the fetcher reports the loop published and cleaned up (#204)"
    # system_tests/fetcher_published.py reads the fetcher's health report once,
    # from inside its container: done when publishing and clean_all_source_data
    # both succeeded, failed when the fetcher is unhealthy. At most 3 minutes.
    wait_until 180 "the loop's publishing and clean_all_source_data" \
        docker exec data-fetcher python system_tests/fetcher_published.py || exit 1

    check_container_health "data-fetcher" || exit 1

    echo "Step 8.3: Checking the quality indicators the loop just published"
    # The loop cleaned the local quality folder after publishing, so check
    # the copy it uploaded to the test dataset.
    run_quality_gate \
        -e KAGGLE_API_TOKEN=${KAGGLE_API_TOKEN} \
        -e KAGGLE_DATASET_REMOTE_NAME=${KAGGLE_DATASET_REMOTE_NAME} || exit 1

fi

    
echo "Step 8.5: Verifying clean_all_source_data operation"
# Verify that clean_all_source_data cleaned all folders and cache
data_folder="${APP_DATA_PATH}/dumps"
outputs_folder="${APP_DATA_PATH}/outputs"
status_folder="${APP_DATA_PATH}/dumps/status"

if [ -d "$data_folder" ]; then
    echo -e "\033[31mERROR: Data folder $data_folder still exists after clean_all_source_data\033[0m"
    exit 1
fi

if [ -d "$outputs_folder" ]; then
    echo -e "\033[31mERROR: Outputs folder $outputs_folder still exists after clean_all_source_data\033[0m"
    exit 1
fi

if [ -d "$status_folder" ]; then
    echo -e "\033[31mERROR: Status folder $status_folder still exists after clean_all_source_data\033[0m"
    exit 1
fi

# Verify cache file is empty or doesn't exist (cache is stored as .push_cache file)
cache_file="${APP_DATA_PATH}/.push_cache"
if [ -f "$cache_file" ]; then
    # Check if cache file is empty (should be empty JSON object {})
    cache_content=$(cat "$cache_file" 2>/dev/null | tr -d '[:space:]')
    if [ "$cache_content" != "{}" ] && [ -n "$cache_content" ]; then
        echo -e "\033[31mERROR: Cache file $cache_file is not empty after clean_all_source_data (content: $cache_content)\033[0m"
        exit 1
    fi
fi
# If cache file doesn't exist, that's also fine (means cache was never created or was deleted)

echo "✓ clean_all_source_data verification passed: all folders and cache cleaned successfully"


echo "Step 9: Checking health of the data_processor container"

if [ "$TEST_MODE" == "loop" ]; then
    check_container_health "data-fetcher" || exit 1
fi

echo "Done. mongodb is still running; run ./system_tests.sh to validate it and the test Kaggle dataset."
