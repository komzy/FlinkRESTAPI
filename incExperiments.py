import shutil
import threading

from kafkaUtils import *
import ruamel.yaml
import subprocess
from throughputDaemon import *
from memoryDaemon import *
from backpressureDaemon import *
from recordBackpressureDaemon import *


def main():
    bootStrapServers = "172.16.0.64:9092,172.16.0.81:9092"  # cluster
    # bootStrapServers = "localhost:9092"    #local
    topicPrefix = "out"
    outputTopicPrefix = "outCC"
    parallelism = [30]
    idleness = 1
    windowSize = [100]  # check 25
    windowSlide = [10]  # <--- change

    sourceOffset = "latest"  # "earliest" or "latest
    query = "CC"
    approach = ["naive"]

    # cnr 2000 <---IMPORTANT

    # Input Generator rate
    rateLimiter = 1700.0
    decrement = 100

    # Experiment parameters
    experimentFrequency = 1
    executionTimeSeconds = 40 * 60  # 15,25
    waitBetweenExecutionsSec = 10
    deploymentTime = 1.5 * 60  # pause between flink pipeline deployment and input data generation

    # paths
    conf_file_home = "/home/ubuntu/komal/flink/IncExperiments/conf/parameters_streamingGraph.yml"  # path your system
    conf_file_dest = "/home/ubuntu/komal/flink/IncExperiments/scripts/conf/parameters.yml"  # path on cluster

    generatorConf_home = "/home/ubuntu/komal/flink/IncExperiments/conf/parameters_generator.yml"  # path your system
    generatorConf_dest = "shk-kafka001:/home/ubuntu/kafka/kafka_2.12-2.4.0/conf/parameters.yml"  # path on cluster

    flinkBinaryPath = "/mnt/flink/flinkBinaries/flink-1.20.2/"   # flinkbinary on cluster
    jarFilePath = "/home/ubuntu/komal/flink/IncExperiments/jars/StreamingGraph-1.0.jar"  # flink job jar on your system
    generatorJarPath = "shk-kafka001:/home/ubuntu/kafka/kafka_2.12-2.4.0/SendGzipToKafka-1.0-jar-with-dependencies.jar"  # generator jar on kafkacluster

    yaml = ruamel.yaml.YAML()
    yaml.preserve_quotes = True
    yaml.width = 1000096  # do not wrap long lines in yml file
    stopCluster = flinkBinaryPath + "bin/stop-cluster.sh"
    startCluster = flinkBinaryPath + "bin/start-cluster.sh"

    subprocess.Popen(stopCluster, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).communicate()
    time.sleep(10)  # wait before starting cluster again

    for p in parallelism:
        for wSize in windowSize:
            for wSlide in windowSlide:
                for a in approach:
                    with open(conf_file_home, 'r') as file:
                        conf = yaml.load(file)

                    topic = f"{topicPrefix}-{a}-{p}p-{wSize}wsz-{wSlide}wsl-{int(rateLimiter)}r"
                    outputTopic = f"{outputTopicPrefix}-{a}-{p}p-{wSize}wsz-{wSlide}wsl-{int(rateLimiter)}r"

                    # deleteKafkaTopic(topic, bootStrapServers, kafkaBinaryPath)wait(2)
                    # deleteKafkaTopic(outputTopic, bootStrapServers, kafkaBinaryPath)
                    # deleteKafkaTopic("messages", bootStrapServers, kafkaBinaryPath)
                    #
                    # createKafkaTopic(topic, p, bootStrapServers, kafkaBinaryPath)
                    # createKafkaTopic(outputTopic, p, bootStrapServers, kafkaBinaryPath)
                    # createKafkaTopic("messages",p, bootStrapServers, kafkaBinaryPath)

                    conf['parameters']['kafka']['kafkaBootStrapServers'] = bootStrapServers
                    conf['parameters']['kafka']['inputTopic'] = topic
                    conf['parameters']['kafka']['outputTopic'] = outputTopic
                    conf['parameters']['kafka']['parallelism'] = p
                    conf['parameters']['flink']['idleness'] = idleness
                    conf['parameters']['flink']['windowSize'] = wSize
                    conf['parameters']['flink']['windowSlide'] = wSlide
                    conf['parameters']['flink']['stateExpirationTimer'] = stateExpirationTimer = 1 * wSize
                    conf['parameters']['flink']['sourceOffset'] = sourceOffset
                    conf['parameters']['app']['query'] = query
                    conf['parameters']['app']['approach'] = a

                    with open(conf_file_home, 'w') as file:
                        yaml.dump(conf, file)

                    # copy conf to cluster
                    shutil.copy(conf_file_home, conf_file_dest)
                    print("yaml copied successfully")

                    executeAndSaveLatency(experimentFrequency, executionTimeSeconds, waitBetweenExecutionsSec, p, wSize,
                                          wSlide, a,
                                          jarFilePath, startCluster, stopCluster, topicPrefix, bootStrapServers, topic,
                                          outputTopic,
                                          idleness, stateExpirationTimer, rateLimiter, generatorJarPath, deploymentTime,
                                          generatorConf_home, generatorConf_dest, decrement)


def executeAndSaveLatency(experimentFrequency, executionTimeSeconds, waitBetweenExecutionsSec, parallelism,
                          wSize, wSlide, approach, jarFilePath, startCluster, stopCluster, outputbaseName,
                          bootStrapServers, topic,
                          outputTopic, idleness, stateExpirationTimer, rateLimiter, generatorJarPath, deploymentTime,
                          generatorConf_home, generatorConf_dest, decrement):
    base_url = "http://localhost:8081/"

    kill_trigger = threading.Event()
    i = 0
    while i < experimentFrequency:
        kill_trigger.clear()

        kill_load_kafka_topic(generatorJarPath)  # kill dangling kafka data loading jobs
        time.sleep(1)

        kafkaBinaryPath = "shk-kafka001 /home/ubuntu/kafka/kafka_2.12-2.4.0/"

        deleteKafkaTopic(topic, bootStrapServers, kafkaBinaryPath)
        deleteKafkaTopic(outputTopic, bootStrapServers, kafkaBinaryPath)
        deleteKafkaTopic("messages", bootStrapServers, kafkaBinaryPath)

        createKafkaTopic(topic, parallelism, bootStrapServers, kafkaBinaryPath)
        createKafkaTopic(outputTopic, parallelism, bootStrapServers, kafkaBinaryPath)
        createKafkaTopic("messages", parallelism, bootStrapServers, kafkaBinaryPath)

        # create stat files
        outputFilePathAndName = f"throughput/{outputbaseName}-{approach}-{parallelism}p-{wSize}wsz-{wSlide}wsl_{int(rateLimiter)}r_{i + 1}.csv"
        with open(outputFilePathAndName, "w") as f:
            f.write(
                "parallelism,wSlide,wSize,approach,expfrequency,idleness,edges,outputDuration,outRate,rec,waitTime\n")
        memoryFilePathAndName = outputFilePathAndName.replace("throughput", "memory")
        with open(memoryFilePathAndName, "w") as f:
            f.write(
                "parallelism,wSlide,wSize,approach,expfrequency,outputDuration,TotalJVMHeap,AvgJVMHeap,edges,nodes,feedbackmsgs\n")
        verticesFilePathAndName = outputFilePathAndName.replace("throughput", "vertices")
        with open(verticesFilePathAndName, "w") as f:
            f.write("vertexName,read-records,write-records\n")
        backpressureFilePathandName = (outputFilePathAndName.replace("throughput", "backpressure"))
        with open(backpressureFilePathandName, "w") as f:
            f.write("vertexName,parallelism,wSlide,wSize,approach,expFrequency,outputDuration,maxBackpressure,avgBackpressure\n")

        logFilePathAndName = f"logs/{outputbaseName}-{approach}-{parallelism}p-{wSize}wsz-{wSlide}wsl_{i + 1}.csv"
        logFile = openFile(logFilePathAndName)
        # start cluster
        subprocess.Popen(startCluster, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).communicate()
        print("Cluster Started..")
        time.sleep(25)

        uploadJar(base_url, jarFilePath)
        print("Flink job jar uploaded..")

        x = getAllJars(base_url)
        jar_id = x.json()['files'][0]['id']

        x = submitJob(base_url, jar_id, {})
        if x.status_code == 200:
            status = f"{datetime.now()} Job submitted! {outputTopic} Parallelism: {parallelism} windowStep: {wSize} windowSlide: {wSlide} " \
                     f"Approach: {approach} Frequency: {i}"
            logFile.write(status + "\n \n")
        else:
            print(str(datetime.now()) + " Job could not be submitted: " + x.text)
            exit(0)

        job_id = json.dumps(x.json()['jobid'], indent=4).replace('"', '')

        sourceDeploymentTime = 0
        sinkDeploymentTime = 0

        while True:
            y = getJobOverview(base_url, job_id)

            # Extract vertex list
            vertices = y.json().get('vertices', [])

            sourceDeploymentTime = vertices[1].get("duration", 0)
            sinkDeploymentTime = vertices[-1].get("duration", 0)

            # Get the states for all vertices
            vertex_states = [v.get('status') for v in vertices]

            # Break only when *all* vertices are RUNNING
            if all(state in ("RUNNING", "FINISHED") for state in vertex_states):
                print("All vertices are RUNNING or FINISHED. Job is fully started or completed.")
                logFile.write(
                    f"{datetime.now()} All vertices are RUNNING or FINISHED. Job is fully started or completed.\n\n")
                break

            # Otherwise, sleep and poll again
            time.sleep(1)
        # print(str(datetime.now()) + " Job Status: " + str(y.status_code) + ", " + y.text)
        logFile.write(str(datetime.now()) + "Job Status: " + str(y.status_code) + ", " + y.text + "\n \n")

        time.sleep(deploymentTime)  # wait until pipeline turns blue

        # ----------- Polling Threads ----------------

        # collect source stats by polling
        pollThroughputThread = threading.Thread(target=poll_throughput_daemon,
                                                args=(
                                                    base_url, job_id, outputFilePathAndName, parallelism, wSlide, wSize,
                                                    approach, i, sourceDeploymentTime, sinkDeploymentTime, idleness,
                                                    stateExpirationTimer, deploymentTime, kill_trigger), daemon=True)

        pollThroughputThread.start()

        pollMemoryThread = threading.Thread(target=poll_memory_daemon,
                                            args=(base_url, job_id, outputFilePathAndName, parallelism, wSlide, wSize,
                                                  approach, i, sourceDeploymentTime, sinkDeploymentTime, idleness,
                                                  kill_trigger), daemon=True)
        pollMemoryThread.start()

        pollBPThread = threading.Thread(target=poll_backpressure_daemon,
                                        args=(base_url, job_id, logFile, kill_trigger), daemon=True)
        pollBPThread.start()

        pollMonitorBPThread = threading.Thread(target=poll_backpressure_logging_daemon,
                                               args=(base_url, job_id, outputFilePathAndName,
                                                     wSlide, wSize, approach, i,sinkDeploymentTime, kill_trigger), daemon=True)

        pollMonitorBPThread.start()
        # bitcoinAlpha
        # "pregel_min_2_"
        # "cnr-2000-subset"
        # Load kafka dataset
        # load_kafka_data(topic,bootStrapServers,generatorJarPath,generatorConf_home,generatorConf_dest,"cnr-2000",rateLimiter)
        load_kafka_data2(topic, bootStrapServers, generatorJarPath, generatorConf_home, generatorConf_dest, "cnr-2000",
                         rateLimiter)

        # Execute for executionTimeSeconds
        # time.sleep(executionTimeSeconds)
        high_bp = kill_trigger.wait(timeout=executionTimeSeconds)
        kill_trigger.set()

        job_id = json.dumps(x.json()['jobid'], indent=4).replace('"', '')
        y = getJobOverview(base_url, job_id)
        logFile.write(str(datetime.now()) + "Job Status: " + str(y.status_code) + ", " + y.text + "\n \n")

        pollThroughputThread.join()
        pollMemoryThread.join()
        pollBPThread.join()
        pollMonitorBPThread.join()

        # terminate job
        z = terminateJob(base_url, job_id)
        logFile.write(str(datetime.now()) + "Terminate Job Status: " + str(z.status_code) + ", " + z.text + "\n \n")
        print(str(datetime.now()) + "Terminate Job Status: " + str(z.status_code) + ", " + z.text + "\n \n")
        time.sleep(waitBetweenExecutionsSec)
        kill_load_kafka_topic(generatorJarPath)
        deleteJar(base_url, jar_id)

        if high_bp:
            print("Cluster restart due to high bp....")
            rateLimiter = rateLimiter - decrement
            time.sleep(1)
            subprocess.Popen(stopCluster, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).communicate()
            time.sleep(10)  # wait before starting cluster again
            continue

        print(f"Finished with Rate {rateLimiter}")
        ##exit(0)
        print("Running calculateLatencies jar ...")
        uploadJar(base_url, "/home/ubuntu/komal/flink/IncExperiments/jars/calculateLateny-1.0.jar")
        x = getAllJars(base_url)
        jar_id = x.json()['files'][0]['id']
        status = submitJob(base_url, jar_id, {"programArgs": f"{outputTopic} {i + 1}"})

        if status.status_code == 200:
            print(str(datetime.now()) + " Latencies Job submitted! ")
        else:
            print(str(datetime.now()) + " Latencies job could not be submitted: " + status.text)
            logFile.write(str(datetime.now()) + "\n Job could not be submitted: " + status.text + "\n \n")
            exit(0)
        job_id = json.dumps(status.json()['jobid'], indent=4).replace('"', '')

        time.sleep(500)
        z = terminateJob(base_url, job_id)
        print("Finished calculating latencies for " + outputTopic)
        time.sleep(10)
        # stop cluster
        print("waiting for cluster to stop ....")
        subprocess.Popen(stopCluster, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).communicate()
        time.sleep(10)  # wait before starting cluster again
        # # #incrementing loop variable
        i += 1

    logFile.flush()
    logFile.close()


if __name__ == "__main__":
    main()
