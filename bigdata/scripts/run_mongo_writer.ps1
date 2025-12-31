$env:KAFKA_BOOTSTRAP="localhost:9092"
$env:KAFKA_TOPIC="congestion.outdoor.1m.v1"
$env:KAFKA_GROUP_ID="mongo-writer.outdoor.1m.v1"

$env:MONGO_URI="mongodb://root:rootpass@localhost:27018/?authSource=admin"
$env:MONGO_DB="smartpath"
$env:MONGO_COLLECTION="outdoor_congestion_1m"

python -m pip install -r services/mongo-writer/requirements.txt
python services/mongo-writer/writer.py
