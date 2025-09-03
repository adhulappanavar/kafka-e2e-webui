import asyncio
import json
import time
from typing import Dict, List, Optional, Any
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource as ConfluentConfigResource
from confluent_kafka import Producer as ConfluentProducer, Consumer as ConfluentConsumer, KafkaException
import logging

logger = logging.getLogger(__name__)

class KafkaClient:
    def __init__(self):
        self.producer = None
        self.consumer = None
        self.admin_client = None
        self.config = {}
        
    async def initialize(self, config: Dict[str, Any]):
        """Initialize Kafka clients with configuration"""
        self.config = config
        try:
            # Initialize confluent-kafka clients
            confluent_config = {
                'bootstrap.servers': config.get('bootstrap_servers', 'localhost:9092'),
                'security.protocol': config.get('security_protocol', 'PLAINTEXT'),
            }
            
            if config.get('sasl_mechanism'):
                confluent_config.update({
                    'sasl.mechanism': config.get('sasl_mechanism'),
                    'sasl.username': config.get('sasl_username'),
                    'sasl.password': config.get('sasl_password'),
                })
            
            if config.get('ssl_ca_location'):
                confluent_config.update({
                    'ssl.ca.location': config.get('ssl_ca_location'),
                    'ssl.certificate.location': config.get('ssl_certificate_location'),
                    'ssl.key.location': config.get('ssl_key_location'),
                })
            
            self.admin_client = AdminClient(confluent_config)
            self.producer = ConfluentProducer(confluent_config)
            
            # Consumer config
            consumer_config = confluent_config.copy()
            consumer_config.update({
                'group.id': config.get('group_id', 'kafka-e2e-webui'),
                'auto.offset.reset': config.get('auto_offset_reset', 'earliest'),
                'enable.auto.commit': config.get('enable_auto_commit', True),
                'session.timeout.ms': config.get('session_timeout_ms', 30000),
                'request.timeout.ms': config.get('request_timeout_ms', 30000),
                'max.poll.records': config.get('max_poll_records', 500)
            })
            
            self.consumer = ConfluentConsumer(consumer_config)
            
            return True
        except Exception as e:
            logger.error(f"Failed to initialize Kafka clients: {e}")
            return False
    
    async def send_message(self, topic: str, message: str, key: Optional[str] = None, partition: Optional[int] = None) -> Dict[str, Any]:
        """Send a single message to Kafka topic"""
        try:
            if not self.producer:
                raise Exception("Producer not initialized")
            
            # Convert message to bytes
            message_bytes = message.encode('utf-8') if isinstance(message, str) else message
            key_bytes = key.encode('utf-8') if key else None
            
            # Send message
            self.producer.produce(
                topic,
                value=message_bytes,
                key=key_bytes,
                partition=partition,
                callback=self._delivery_callback
            )
            
            # Wait for message to be delivered
            self.producer.flush(timeout=10)
            
            return {
                "success": True,
                "topic": topic,
                "partition": partition or 0,
                "offset": 0,  # Confluent doesn't return offset in callback
                "key": key,
                "message": message,
                "timestamp": time.time()
            }
        except Exception as e:
            logger.error(f"Failed to send message: {e}")
            return {"success": False, "error": str(e)}
    
    def _delivery_callback(self, err, msg):
        """Callback for message delivery"""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
    
    async def send_multiple_messages(self, topic: str, messages: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Send multiple messages to Kafka topic"""
        try:
            if not self.producer:
                raise Exception("Producer not initialized")
            
            results = []
            for msg in messages:
                future = self.producer.send(
                    topic,
                    value=msg.get('message', ''),
                    key=msg.get('key'),
                    partition=msg.get('partition')
                )
                
                record_metadata = future.get(timeout=10)
                results.append({
                    "topic": record_metadata.topic,
                    "partition": record_metadata.partition,
                    "offset": record_metadata.offset,
                    "key": msg.get('key'),
                    "message": msg.get('message', ''),
                    "timestamp": time.time()
                })
            
            return {"success": True, "results": results}
        except Exception as e:
            logger.error(f"Failed to send multiple messages: {e}")
            return {"success": False, "error": str(e)}
    
    async def consume_messages(self, topic: str, max_messages: int = 10, timeout_ms: int = 1000) -> Dict[str, Any]:
        """Consume messages from Kafka topic"""
        try:
            if not self.consumer:
                raise Exception("Consumer not initialized")
            
            self.consumer.subscribe([topic])
            messages = []
            
            for message in self.consumer:
                messages.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "key": message.key,
                    "value": message.value,
                    "timestamp": message.timestamp,
                    "timestamp_type": message.timestamp_type
                })
                
                if len(messages) >= max_messages:
                    break
            
            return {"success": True, "messages": messages}
        except Exception as e:
            logger.error(f"Failed to consume messages: {e}")
            return {"success": False, "error": str(e)}
    
    async def get_topic_info(self, topic: str) -> Dict[str, Any]:
        """Get detailed information about a topic"""
        try:
            if not self.admin_client:
                raise Exception("Admin client not initialized")
            
            metadata = self.admin_client.describe_topics([topic])
            topic_metadata = metadata[topic]
            
            return {
                "success": True,
                "topic": topic,
                "partitions": len(topic_metadata.partitions),
                "partition_details": [
                    {
                        "partition": p.id,
                        "leader": p.leader,
                        "replicas": p.replicas,
                        "isr": p.isr
                    }
                    for p in topic_metadata.partitions.values()
                ]
            }
        except Exception as e:
            logger.error(f"Failed to get topic info: {e}")
            return {"success": False, "error": str(e)}
    
    async def create_topic(self, topic: str, num_partitions: int = 1, replication_factor: int = 1) -> Dict[str, Any]:
        """Create a new Kafka topic"""
        try:
            if not self.confluent_admin:
                raise Exception("Admin client not initialized")
            
            new_topic = NewTopic(
                topic=topic,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )
            
            fs = self.confluent_admin.create_topics([new_topic])
            
            for topic_name, f in fs.items():
                try:
                    f.result()
                    return {"success": True, "topic": topic_name, "message": "Topic created successfully"}
                except Exception as e:
                    return {"success": False, "error": str(e)}
                    
        except Exception as e:
            logger.error(f"Failed to create topic: {e}")
            return {"success": False, "error": str(e)}
    
    async def list_topics(self) -> Dict[str, Any]:
        """List all available topics"""
        try:
            if not self.admin_client:
                raise Exception("Admin client not initialized")
            
            metadata = self.admin_client.list_topics()
            topics = list(metadata.topics.keys())
            
            return {"success": True, "topics": topics}
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            return {"success": False, "error": str(e)}
    
    async def get_queue_length(self, topic: str) -> Dict[str, Any]:
        """Get queue length information for a topic"""
        try:
            if not self.consumer:
                raise Exception("Consumer not initialized")
            
            # Get topic metadata
            metadata = self.admin_client.describe_topics([topic])
            topic_metadata = metadata[topic]
            
            # Get consumer group information
            consumer_groups = self.admin_client.list_consumer_groups()
            
            queue_info = {
                "topic": topic,
                "partitions": len(topic_metadata.partitions),
                "partition_details": []
            }
            
            for partition_id, partition in topic_metadata.partitions.items():
                # Get high water mark (latest offset)
                high_water_mark = self.consumer.get_partition_metadata(topic, partition_id).high_water_mark
                
                # Get consumer group offset (if available)
                consumer_offset = 0
                try:
                    consumer_offset = self.consumer.committed(partition_id)
                except:
                    pass
                
                lag = high_water_mark - consumer_offset if consumer_offset else high_water_mark
                
                queue_info["partition_details"].append({
                    "partition": partition_id,
                    "high_water_mark": high_water_mark,
                    "consumer_offset": consumer_offset,
                    "lag": lag
                })
            
            return {"success": True, "queue_info": queue_info}
        except Exception as e:
            logger.error(f"Failed to get queue length: {e}")
            return {"success": False, "error": str(e)}
    
    async def close(self):
        """Close all Kafka connections"""
        try:
            if self.producer:
                self.producer.close()
            if self.consumer:
                self.consumer.close()
            if self.admin_client:
                self.admin_client.close()
        except Exception as e:
            logger.error(f"Error closing Kafka connections: {e}")
