# Create topics inside the Kafka container (Confluent image)
$rawTopic = "mobility.outdoor.raw.v1"
$outTopic = "congestion.outdoor.1m.v1"

docker exec smartpath-kafka kafka-topics `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic $rawTopic `
  --partitions 12 `
  --replication-factor 1

docker exec smartpath-kafka kafka-topics `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic $outTopic `
  --partitions 6 `
  --replication-factor 1

docker exec smartpath-kafka kafka-topics `
  --bootstrap-server localhost:9092 `
  --list
