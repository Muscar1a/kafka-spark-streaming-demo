import pandas as pd
import kagglehub
from confluent_kafka import Producer
from loguru import logger
from tqdm import tqdm

from src.base import HeartDiseaseSchema
from src.kafka.create_topic import KAFKA_TOPIC, create_kafka_topic
from src.kafka.publisher import KafkaPublisher
from src.setting import KAFKA_BROKERS


def streaming_kafka():
    """
    Orchestrates the end-to-end flow:
    1. Re-creates the Kafka topic.
    2. Downloads the Heart Disease dataset.
    3. Validates and pushes each row to the Kafka broker.
    """
    logger.info("Downloading dataset from Kaggle...")
    path = kagglehub.dataset_download("ritwikb3/heart-disease-cleveland")
    
    csv_path = f"{path}/Heart_disease_cleveland_new.csv"
    df = pd.read_csv(csv_path)
    logger.info(f"Loaded {len(df)} records from {csv_path}")
    
    producer_conf = {'bootstrap.servers': KAFKA_BROKERS}
    inner_producer = Producer(producer_conf)
    publisher = KafkaPublisher(producer=inner_producer)
    logger.info(f"Starting ingestion to topic: {KAFKA_TOPIC}")
    
    try:
        for index, row in tqdm(df.iterrows(), desc ="Publishing..."):
            record_dict = row.to_dict()
            try:
                validated_data = HeartDiseaseSchema(**record_dict)
                msg_key = f"patient_{index}"
                publisher.publish(
                    topic=KAFKA_TOPIC,
                    key=msg_key,
                    payload=validated_data.model_dump()
                )
                
            except Exception as ve:
                logger.error(f"Validation failed at row {index}: {ve}")
                continue
    except KeyboardInterrupt:
        logger.warning("Ingestion interrupted by user.")
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Kafka Producer flushed and closed.")


if __name__ == "__main__":
    streaming_kafka()