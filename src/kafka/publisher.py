from dataclasses import dataclass
from time import time
from typing import Any, Optional
from loguru import logger
import threading
from confluent_kafka import KafkaError
from confluent_kafka import Producer

from src.helper import default_serializer

@dataclass(frozen=True)
class PublishResult:
    topic: str
    partition: int
    offset: int
    
class KafkaPublisher:
    def __init__(self, producer: Producer, delivery_timeout: float = 10.0):
        self._producer = producer
        self.delivery_timeout = delivery_timeout
        
    def publish(self, *, topic: str, key: str, payload: dict, headers: Optional[list[tuple[str, bytes | str]]] = None) -> PublishResult:
        logger.info(f"Preparing to publish message to topic: {topic} | Key: {key}")
        
        prepared_payload: bytes = default_serializer(payload)
        prepared_headers = headers if headers is not None else []
        
        def _send() -> PublishResult:
            deliver_event = threading.Event()
            deliver_error: list[Exception] = []
            deliver_metadata: dict[str, Any] = {}
            
            def _deliver_callback(err: Optional[KafkaError], msg) -> None:
                if err is not None:
                    logger.error(f"Message delivery failed for topic")
                    deliver_error.append(err)
                else:
                    logger.success(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
                    deliver_metadata.update({
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset()
                    })
                deliver_event.set()
                
                
            try: 
                logger.debug(f"Producing message to {topic}")
                self._producer.produce(
                    topic=topic,
                    key=key,
                    value=prepared_payload,
                    headers=prepared_headers,
                    on_delivery=_deliver_callback
                )
            except BufferError:
                logger.warning("Local producer queue full.")
                self._producer.poll(0.1)
                raise
            except Exception as e:
                logger.exception("Unexpected error during produce() call")
                raise ValueError(f"Failed to produce message: {e}")
            
            start_time = time.time()
            while not deliver_event.is_set():
                if time.time() - start_time > self.delivery_timeout:
                    logger.error(f"Timed out waiting for delivery after {self.delivery_timeout} seconds")
                    raise TimeoutError(f"Kafka delivery timeout for topic {topic}")
                self._producer.poll(0.1)
            
            if not deliver_event.wait(self.delivery_timeout):
                logger.error(f"Timed out waiting for delivery event after {self.delivery_timeout} seconds")
                raise TimeoutError(f"Kafka delivery timeout for topic {topic}")
            
            if deliver_error:
                raise deliver_error[0]
            
            return PublishResult(**deliver_metadata)
        
        return _send()
    
    
    def flush(self, timeout: float = 10.0):
        logger.info("Flushing Kafka producer...") 
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.error(f"Flush failed: {remaining} message(s) still in queue.")
            raise ValueError(f"Failed to flush Kafka producer: {remaining} message(s) in queue.")
        logger.success("Producer flushed successfully.")
