from FlinkRESTAPIMethods import *
import requests
import time


def poll_backpressure_logging_daemon(base_url,job_id,outputFilePathAndName,wSlide,wSize,approach,expFrequency,sinkDeploymentTime, shutdown_trigger):

    print("[Vertex Backpressure Logger] Started")

    outputFilePathAndName = (outputFilePathAndName.replace("throughput","backpressure"))

    POLL_INTERVAL = 1

    with open(outputFilePathAndName, "a") as statsFile:

        while True:
            if shutdown_trigger.is_set():
                print("[Vertex Backpressure Logger] Shutdown trigger detected")
                break

            try:

                response = getJobOverview(base_url,job_id )

                if response.status_code != 200:
                    print("[Vertex Backpressure Logger] Unable to retrieve job overview.")
                    break

                vertices = response.json().get("vertices",[])

                for vertex in vertices:

                    vertex_id = vertex["id"]

                    vertex_name = vertex.get("name", vertex_id).replace(",", "")

                    vertex_parallelism = vertex.get("parallelism", 1)

                    execDuration = int(vertex.get("duration", 0))
                    outputDuration = execDuration - sinkDeploymentTime

                    bp_url = (
                        f"{base_url}/jobs/{job_id}"
                        f"/vertices/{vertex_id}"
                        f"/backpressure")

                    bp_response = requests.get(bp_url)

                    if bp_response.status_code != 200:
                        continue

                    bp_data = bp_response.json()

                    subtasks = bp_data.get("subtasks",[])

                    if not subtasks:
                        continue


                    if bp_data.get("status") != "ok":
                        continue

                    subtasks = bp_data.get("subtasks", [])

                    if not subtasks:
                        continue

                    ratios = [
                        float(subtask["ratio"])
                        for subtask in subtasks
                        if subtask.get("ratio") is not None
                    ]

                    if not ratios:
                        continue

                    max_backpressure = max(ratios) * 100
                    avg_backpressure = (sum(ratios) / len(ratios)) * 100

                    for subtask in subtasks:
                        ratio = subtask.get("ratio")

                        if ratio is not None and ratio > 1:
                            print(
                                f"[ANOMALY] Vertex: {vertex_name}, "
                                f"Subtask: {subtask.get('subtask')}, "
                                f"Ratio: {ratio}, "
                                f"Status: {bp_data.get('status')}"
                            )

                    # ratios = [subtask.get("ratio", 0.0) for subtask in subtasks]
                    #
                    # if not ratios:
                    #     continue
                    #
                    # max_backpressure = max(ratios) * 100
                    #
                    # avg_backpressure = (sum(ratios) / len(ratios)) * 100

                    row = (
                        f"{vertex_name},"
                        f"{vertex_parallelism},"
                        f"{wSlide},"
                        f"{wSize},"
                        f"{approach},"
                        f"{expFrequency},"
                        f"{outputDuration},"
                        f"{max_backpressure},"
                        f"{avg_backpressure}"
                    )

                    statsFile.write(row + "\n")

                statsFile.flush()

            except Exception as e:

                print(f"[Vertex Backpressure Logger] Error: {e}")

                if shutdown_trigger.is_set():
                    break

            if shutdown_trigger.wait(timeout=POLL_INTERVAL):
                print("[Vertex Backpressure Logger] Shutdown trigger detected during sleep.")
                break