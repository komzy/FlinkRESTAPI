from FlinkRESTAPIMethods import *
import time
import requests
from datetime import datetime
from collections import deque


def poll_backpressure_daemon(base_url, job_id, logFile, shutdown_trigger):
    print("[Backpressure Daemon] Monitoring backpressure started...")

    # ============================================================
    # Configuration
    # ============================================================

    THRESHOLD = 0.36              # 12% backpressure
    WARMUP_SECONDS = 180           # Ignore startup behavior
    WINDOW_SIZE = 15              # 15-second moving average
    SUSTAINED_INCREASES = 20      # 10 consecutive increasing polls
    POLL_INTERVAL = 1             # Poll every 1 second

    # Ignore tiny fluctuations in the moving average.
    # 0.002 = 0.2 percentage points
    INCREASE_TOLERANCE = 0.005

    # ============================================================
    # Per-operator statistics
    # ============================================================

    backpressure_stats = {}

    monitoring_start = time.monotonic()

    while True:

        # ========================================================
        # 1. Check for shutdown from another thread
        # ========================================================

        if shutdown_trigger.is_set():
            print(
                "[Backpressure Daemon] Shutdown trigger caught. "
                "Exiting daemon loop."
            )
            break

        try:

            # ====================================================
            # 2. Get current Flink job information
            # ====================================================

            y = getJobOverview(base_url, job_id)

            if y.status_code != 200:
                print(
                    "[Backpressure Daemon] Unable to retrieve job overview. "
                    "Stopping monitor."
                )
                break

            vertices = y.json().get("vertices", [])

            triggered = False

            # ====================================================
            # 3. Determine whether we are still in warm-up
            # ====================================================

            elapsed = time.monotonic() - monitoring_start
            in_warmup = elapsed < WARMUP_SECONDS

            # ====================================================
            # 4. Process every Flink operator
            # ====================================================

            for vertex in vertices:

                vertex_id = vertex["id"]
                vertex_name = vertex.get("name", vertex_id)

                # ------------------------------------------------
                # Get backpressure for this operator
                # ------------------------------------------------

                url = (
                    f"{base_url}/jobs/{job_id}/vertices/"
                    f"{vertex_id}/backpressure"
                )

                response = requests.get(url)

                if response.status_code != 200:
                    continue

                bp_data = response.json()
                subtasks = bp_data.get("subtasks", [])

                if not subtasks:
                    continue

                # ------------------------------------------------
                # Get backpressure ratio for each subtask
                # ------------------------------------------------

                ratios = [
                    subtask.get("ratio", 0.0)
                    for subtask in subtasks
                ]

                if not ratios:
                    continue

                # ------------------------------------------------
                # Operator backpressure = highest subtask BP
                # ------------------------------------------------

                current_backpressure = max(ratios)

                # =================================================
                # Initialize statistics for this operator
                # =================================================

                if vertex_id not in backpressure_stats:
                    backpressure_stats[vertex_id] = {
                        "name": vertex_name,
                        "samples": 0,
                        "window": deque(maxlen=WINDOW_SIZE),
                        "moving_average": 0.0,
                        "previous_moving_average": None,
                        "increasing_counter": 0
                    }

                stats = backpressure_stats[vertex_id]

                # =================================================
                # 5. Update moving-average window
                # =================================================

                stats["samples"] += 1
                stats["window"].append(current_backpressure)

                moving_average = (
                    sum(stats["window"]) /
                    len(stats["window"])
                )

                previous_moving_average = stats["previous_moving_average"]

                stats["moving_average"] = moving_average

                # =================================================
                # 6. Warm-up period
                # =================================================

                if in_warmup:

                    # print(
                    #     f"[Backpressure Daemon] WARM-UP | "
                    #     f"{vertex_name}: "
                    #     f"current={current_backpressure * 100:.2f}%, "
                    #     f"moving_avg={moving_average * 100:.2f}%"
                    # )

                    # Save the moving average so that when
                    # warm-up ends we have a previous value.
                    stats["previous_moving_average"] = moving_average

                    continue

                # =================================================
                # 7. Determine moving-average trend
                # =================================================

                increasing = False
                decreasing = False

                if previous_moving_average is not None:

                    difference = (
                        moving_average -
                        previous_moving_average
                    )

                    if difference > INCREASE_TOLERANCE:
                        increasing = True

                    elif difference < -INCREASE_TOLERANCE:
                        decreasing = True

                # =================================================
                # 8. Apply termination logic
                #
                # We ONLY care about increasing BP when it is
                # already above the threshold.
                # =================================================

                if moving_average > THRESHOLD:

                    if increasing:

                        stats["increasing_counter"] += 1

                        print(
                            f"[Backpressure Daemon] INCREASING | "
                            f"{vertex_name}: "
                            f"current={current_backpressure * 100:.2f}%, "
                            f"moving_avg={moving_average * 100:.2f}%, "
                            f"previous_avg="
                            f"{previous_moving_average * 100:.2f}%, "
                            f"increase_count="
                            f"{stats['increasing_counter']}/"
                            f"{SUSTAINED_INCREASES}"
                        )

                    elif decreasing:

                        # Backpressure is recovering.
                        # Let the pipeline continue.
                        stats["increasing_counter"] = 0

                        print(
                            f"[Backpressure Daemon] DECREASING / RECOVERING | "
                            f"{vertex_name}: "
                            f"current={current_backpressure * 100:.2f}%, "
                            f"moving_avg={moving_average * 100:.2f}%. "
                            f"Resetting increase counter."
                        )

                    else:

                        # Essentially flat.
                        # Do not kill the pipeline, but also don't
                        # count this as an increasing trend.
                        # stats["increasing_counter"] = 0
                        stats["increasing_counter"] += 1

                        print(
                            f"[Backpressure Daemon] FLATLINED ABOVE THRESHOLD | "
                            f"{vertex_name}: "
                            f"current={current_backpressure * 100:.2f}%, "
                            f"moving_avg={moving_average * 100:.2f}%. "
                            f"No increasing trend, "
                            f"increase_count="
                            f"{stats['increasing_counter']}/"
                            f"{SUSTAINED_INCREASES}"
                        )

                else:

                    # Backpressure is below the threshold.
                    # Reset the increasing counter.
                    stats["increasing_counter"] = 0

                    # print(
                    #     f"[Backpressure Daemon] NORMAL | "
                    #     f"{vertex_name}: "
                    #     f"current={current_backpressure * 100:.2f}%, "
                    #     f"moving_avg={moving_average * 100:.2f}%"
                    # )

                # =================================================
                # 9. Terminate only after sustained increase
                # =================================================

                if (
                    moving_average > THRESHOLD
                    and
                    stats["increasing_counter"] >= SUSTAINED_INCREASES
                ):

                    print(
                        f"[Backpressure Daemon] LIMIT EXCEEDED: "
                        f"{vertex_name} "
                        f"moving average="
                        f"{moving_average * 100:.2f}% "
                        f"has been increasing for "
                        f"{SUSTAINED_INCREASES} consecutive polls."
                    )

                    logFile.write(
                        f"{datetime.now()} "
                        f"Backpressure increasing beyond 12% for "
                        f"{vertex_name}. "
                        f"Current="
                        f"{current_backpressure * 100:.2f}%, "
                        f"Moving average="
                        f"{moving_average * 100:.2f}%, "
                        f"Previous moving average="
                        f"{previous_moving_average * 100:.2f}%, "
                        f"Increasing for "
                        f"{SUSTAINED_INCREASES} consecutive polls.\n\n"
                    )

                    logFile.flush()

                    # Trip shared shutdown trigger
                    shutdown_trigger.set()

                    triggered = True
                    break

                # =================================================
                # 10. Save current moving average for next poll
                # =================================================

                stats["previous_moving_average"] = moving_average

            # ====================================================
            # 11. Exit if shutdown was triggered
            # ====================================================

            if triggered:
                break

        except Exception as e:

            print(
                f"[Backpressure Daemon] Flink REST API connection "
                f"dropped or job ended: {e}"
            )

            if shutdown_trigger.is_set():
                break

        # ========================================================
        # 12. Sleep, but wake immediately if shutdown occurs
        # ========================================================

        if shutdown_trigger.wait(timeout=POLL_INTERVAL):

            print(
                "[Backpressure Daemon] Shutdown trigger caught "
                "during sleep. Exiting."
            )

            break