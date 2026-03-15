from confluent_kafka.admin import AdminClient, NewTopic
from src.setting import KAFKA_BROKERS
from loguru import logger

KAFKA_TOPIC = "heart_disease"

def create_kafka_topic():
    logger.info(f"Initializing AdminClient with brokers: {KAFKA_BROKERS}")
    
    admin_client = AdminClient({
        'bootstrap.servers': KAFKA_BROKERS
    })
    
    try:
        logger.debug("Fetching existing topic list for cleanup...")
        all_topics = admin_client.list_topics(timeout=10).topics
        
        if all_topics:
            admin_client.delete_topics(list(all_topics.keys()), operation_timeout=10)
            logger.success(f"Deleted existing topucs: {list(all_topics.keys())}")
        else:
            logger.info("No existing topics found to delete.")
    except Exception as e:
        logger.warning(f"Could not delete topics: {e}")
        
    logger.info(f"Creating new topic: {KAFKA_TOPIC}")
    new_topics = [
        NewTopic(topic=KAFKA_TOPIC, num_partitions=1, replication_factor=3)
    ]
    
    fs = admin_client.create_topics(new_topics)
    
    for topic, future in fs.items():
        try:
            future.result() 
            logger.success(f"Topic '{topic}' successfully created.")
        except Exception as e:
            logger.error(f"Failed to create topic '{topic}': {e}")

if __name__ == "__main__":
    create_kafka_topic()