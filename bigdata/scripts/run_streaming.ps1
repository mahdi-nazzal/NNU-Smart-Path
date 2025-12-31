# scripts/run_streaming.ps1
$ErrorActionPreference = "Stop"
$env:KAFKA_BOOTSTRAP="localhost:9092"
$env:KAFKA_IN_TOPIC="mobility.outdoor.raw.v1"
$env:KAFKA_OUT_TOPIC="congestion.outdoor.1m.v1"
$env:MONGO_URI="mongodb://root:rootpass@localhost:27018"
$env:MONGO_DB="smartpath"

$env:SPARK_CHECKPOINT="$PWD\spark-checkpoints\outdoor"   # ABSOLUTE
$env:SPARK_LOCAL_DIR="D:\spark-tmp"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repoRoot
Write-Host "RepoRoot=$repoRoot"

# Always use an absolute checkpoint path (prevents surprises when running from different folders)
$checkpoint = Join-Path $repoRoot "spark-checkpoints\outdoor"
New-Item -ItemType Directory -Force -Path $checkpoint | Out-Null

$env:SPARK_CHECKPOINT = $checkpoint
Write-Host "SPARK_CHECKPOINT=$env:SPARK_CHECKPOINT"

# Build fat jar
cd spark
sbt clean assembly
cd ..

# --- Windows Hadoop/Spark sanity ---
$env:HADOOP_HOME="D:\hadoop"
$env:Path="$env:HADOOP_HOME\bin;$env:Path"

# Use forward slashes to avoid "D:hadoop not absolute path" issues
$hadoopDir="D:/hadoop"
$tmpDir="D:/spark-tmp"

New-Item -ItemType Directory -Force $tmpDir | Out-Null



$env:CMS_WIDTH="4096"
$env:CMS_DEPTH="5"
$env:CMS_SEED="1337"

# Log everything (so we see the REAL error if it dies)
New-Item -ItemType Directory -Force .\logs | Out-Null
$logFile = ".\logs\spark_outdoor.log"
$HadoopHome = "D:/hadoop"
# Log everything (so we see the REAL error if it dies)
New-Item -ItemType Directory -Force .\logs | Out-Null
$logFile = ".\logs\spark_outdoor.log"

$HadoopHome = "D:/hadoop"

spark-submit `
  --class ps.nnu.smartpath.jobs.OutdoorCongestionJob `
  --master local[*] `
  --conf "spark.ui.port=4040" `
  --conf "spark.sql.streaming.ui.enabled=true" `
  --conf "spark.driver.extraJavaOptions=-Dhadoop.home.dir=$HadoopHome" `
  --conf "spark.executor.extraJavaOptions=-Dhadoop.home.dir=$HadoopHome" `
  --conf "spark.local.dir=D:/spark-tmp" `
  .\spark\target\scala-2.12\smartpath-streaming-assembly-0.1.0.jar `
  2>&1 | Tee-Object -FilePath $logFile
