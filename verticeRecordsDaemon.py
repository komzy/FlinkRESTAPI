from FlinkRESTAPIMethods import *
import json
import time


def poll_vertices_daemon(base_url, job_id, outputFilePathAndName, kill_trigger):
    print("polling vertex statistics...")

    outputFilePathAndName = outputFilePathAndName.replace("throughput", "vertices")

    while True:
        if kill_trigger.is_set():
            print("Vertices Daemon kill trigger")
            break

        try:
            write_vertex_stats(base_url, job_id, outputFilePathAndName)
        except Exception as e:
            print("[Vertices Daemon] Flink API went offline or job ended")
            if kill_trigger.is_set():
                break

        if kill_trigger.wait(timeout=1.0):
            print("[Vertices Daemon] kill trigger detected during sleep")
            break


def write_vertex_stats(base_url, job_id, outputFilePathAndName):
    response = getJobOverview(base_url, job_id)
    jsonTxt = json.loads(response.text)

    vertices = jsonTxt.get("vertices", [])

    # Overwrite the file every poll
    with open(outputFilePathAndName, "w") as statsFile:
        statsFile.write("name,read-records,write-records\n")

        for vertex in vertices:
            name = vertex.get("name", "").replace(",","")
            metrics = vertex.get("metrics", {})
            read_records = metrics.get("read-records", 0)
            write_records = metrics.get("write-records", 0)

            statsFile.write(f"{name},{read_records},{write_records}\n")
