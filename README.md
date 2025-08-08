# Wikimedia Spark Streaming Project

### 1. Start the Infrastructure

docker-compose up -d

### 2. Create Kafka Topics

docker exec -it spark-streaming-kafka-1 \
kafka-topics.sh --create --topic processed --bootstrap-server kafka:9092

### 3. Initialize Cassandra Keyspace and Table

docker exec -it spark-streaming-cassandra-1 cqlsh -f /docker-entrypoint-initdb.d/init.cql

### 4. Run Spark Streaming Jobs

docker exec -it spark-streaming-spark-master-1 spark-submit \
 --master spark://spark-master:7077 \
 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.kafka:kafka-clients:3.4.0 \
 /spark-jobs/process_stream.py

docker exec -it spark-streaming-spark-master-1 spark-submit \
 --master spark://spark-master:7077 \
 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.kafka:kafka-clients:3.4.0,com.datastax.spark:spark-cassandra-connector_2.12:3.3.0 \
 --conf spark.cassandra.connection.host=cassandra \
 /spark-jobs/write_to_cassandra.py

### 5. Verify Results

docker exec -it spark-streaming-kafka-1 \
kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic processed --from-beginning

docker exec -it spark-streaming-cassandra-1 cqlsh

### 6. Stop All Containers

docker-compose down -v
