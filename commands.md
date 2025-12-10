# Creation of Kafka topics
docker exec -it kafka-kafka-1 kafka-topics \
  --create \
  --topic iot_sensors \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# Go into virtual environment
source .venv/bin/activate

# Running Kafka 
cd kafka
docker compose -f docker-compose-kafka.yml up -d

# Airflow webserver
airflow webserver --port 8080

# Airflow scheduler
airflow scheduler

# Running Producer
python producer/kafka_producer.py --bootstrap-server 192.168.96.1:9092 --topic iot_sensors

# Running Consumer
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 spark/spark_consumer.py --bootstrap-server 192.168.96.1:9092 --topic iot_sensors --output-path ./data/output

