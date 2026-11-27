# TP07 — Practical Data Processing with Apache Hadoop MapReduce

This lab was run in Ubuntu 24.04 on WSL2 with Apache Hadoop 3.4.2, OpenJDK 11.0.33.1, and Python 3.12.3. The cluster had one DataNode and one YARN NodeManager.

Use a Linux environment with Hadoop 3.x configured for HDFS and YARN, a Java version compatible with that Hadoop release, and Python 3.8 or later on the workers. Run the following commands in Bash from this folder. Start HDFS and YARN using your installation's service scripts if needed.

### Run on the configured Windows machine

Open PowerShell and enter the WSL lab account.

```powershell
wsl -d Ubuntu-24.04 -u tp7 --cd /home/tp7
```

In Ubuntu, set the environment for the existing single-node cluster. Run each daemon start command only if that service is stopped.

```bash
export HADOOP_HOME="$HOME/tp7-runtime/hadoop-3.4.2"
export HADOOP_CONF_DIR="$HOME/tp7-runtime/conf"
export HADOOP_PID_DIR="$HOME/tp7-runtime/pids"
export HADOOP_LOG_DIR="$HOME/tp7-runtime/logs"
export HADOOP_HEAPSIZE_MAX=256
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
export PATH="$HADOOP_HOME/bin:$PATH"
hdfs --daemon start namenode
hdfs --daemon start datanode
yarn --daemon start resourcemanager
yarn --daemon start nodemanager
mapred --daemon start historyserver
hdfs dfsadmin -safemode wait
LAB_SOURCE='/mnt/c/Users/Hamada Salim G-Trd/Desktop/TP7-maalool/tp07-hadoop-mapreduce'
mkdir -p "$HOME/tp7-runtime/project"
cp -r "$LAB_SOURCE/src" "$LAB_SOURCE/data" "$HOME/tp7-runtime/project/"
cd "$HOME/tp7-runtime/project"
```

### Verify the environment and upload inputs

```bash
hadoop version
java -version
python3 --version
hdfs dfs -ls /
yarn node -list
find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'
```

Record the versions shown above in the report. Set STREAMING_JAR to the matching JAR printed by find.

```bash
export STREAMING_JAR="$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar"
TP="/user/$USER/tp07"
hdfs dfs -mkdir -p "$TP/input" "$TP/reference"
hdfs dfs -ls "/user/$USER"
hdfs dfs -df -h /
hdfs dfs -put -f data/wordcount.txt data/campus_events.csv "$TP/input/"
hdfs dfs -ls "$TP/input"
hdfs dfs -cat "$TP/input/wordcount.txt"
hdfs dfs -du -h "$TP/input"
hdfs dfs -cat "$TP/input/campus_events.csv"
chmod +x src/*.py
```

Capture the HDFS directory listing and WordCount text. The shell function below submits a Hadoop Streaming job and prints its output. Each job needs an unused HDFS output directory. Put generic options such as `-files` and `-D` ahead of Streaming options such as `-combiner`.

```bash
stream() {
  local output="$1"
  shift
  time hadoop jar "$STREAMING_JAR" "$@" -output "$TP/$output" &&
    hdfs dfs -cat "$TP/$output/part-*"
}

stream wordcount-output \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper 'python3 wc_mapper.py' -reducer 'python3 wc_reducer.py' \
  -input "$TP/input/wordcount.txt"

department() {
  local output="$1" input="$2"
  shift 2
  stream "$output" -files src/campus_mapper.py,src/campus_reducer.py "$@" \
    -mapper 'python3 campus_mapper.py' -reducer 'python3 campus_reducer.py' \
    -input "$TP/$input"
}

department department-counts input/campus_events.csv -D mapreduce.job.reduces=1

stream event-type-counts \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper 'python3 campus_mapper.py event-type' -reducer 'python3 campus_reducer.py' \
  -input "$TP/input/campus_events.csv"

stream late-checkins \
  -files src/late_mapper.py,src/identity_reducer.py \
  -mapper 'python3 late_mapper.py' -reducer 'python3 identity_reducer.py' \
  -input "$TP/input/campus_events.csv"
```

Capture WordCount, department totals and late check-ins. List the WordCount result files with `hdfs dfs -ls "$TP/wordcount-output"`. To retrieve them locally, run `mkdir -p output` followed by `hdfs dfs -get "$TP/wordcount-output" output/`. Run the four experiments below.

```bash
department department-counts-r2 input/campus_events.csv -D mapreduce.job.reduces=2
for job in department-counts department-counts-r2; do
  hdfs dfs -ls "$TP/$job"
done
diff <(hdfs dfs -cat "$TP/department-counts/part-*" | sort) \
     <(hdfs dfs -cat "$TP/department-counts-r2/part-*" | sort)

department department-combiner input/campus_events.csv \
  -D mapreduce.job.reduces=1 -combiner 'python3 campus_reducer.py'

stream late-checkins-map-only -D mapreduce.job.reduces=0 \
  -files src/late_mapper.py -mapper 'python3 late_mapper.py' \
  -input "$TP/input/campus_events.csv"

mkdir -p output
python3 - <<'PY' > output/campus_events_large.csv
from pathlib import Path

header, *rows = Path("data/campus_events.csv").read_text().splitlines()
print(header)
for index in range(10_000):
    _, record = rows[index % len(rows)].split(",", 1)
    print(f"{index + 1},{record}")
PY
hdfs dfs -mkdir -p "$TP/scaled-input"
hdfs dfs -put -f output/campus_events_large.csv "$TP/scaled-input/"
hdfs dfs -du -h "$TP/scaled-input"
department department-scaled scaled-input/campus_events_large.csv -D mapreduce.job.reduces=1
```

Capture at least two experiment screenshots. Compare map output and reduce input records using the job counters. Record input size, actual mapper and reducer counts, elapsed time and output.

```bash
yarn application -list -appStates ALL
yarn application -status APPLICATION_ID
hdfs dfs -ls "$TP"
hdfs dfs -cat "$TP/department-counts/part-*"
```

Replace APPLICATION_ID with a job's ID and capture the status. The ResourceManager UI can also be used if enabled, commonly at http://localhost:8088. Save the required evidence before cleaning up the lab's HDFS directory.

```bash
hdfs dfs -rm -r "$TP"
```

Stop Hadoop services only if you started them for this lab.

```bash
mapred --daemon stop historyserver
yarn --daemon stop nodemanager
yarn --daemon stop resourcemanager
hdfs --daemon stop datanode
hdfs --daemon stop namenode
```

Submit the source, the two small inputs, this README, the report, and screenshots in the GitHub assignment folder. Keep generated data and results under the ignored output directory.
