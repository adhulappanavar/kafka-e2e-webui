import asyncio
import json
import time
from typing import Dict, List, Optional, Any
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer as ConfluentProducer, Consumer as ConfluentConsumer, KafkaException
import logging

logger = logging.getLogger(__name__)

class KafkaClient:
    def __init__(self):
        self.producer = None
        self.consumer = None
        self.admin_client = None
        self.message_counts = {}  # Track message counts per topic
        self.config = {}
        
    async def initialize(self, config: Dict[str, Any]):
        """Initialize Kafka clients with configuration"""
        self.config = config
        try:
            # Initialize confluent-kafka clients
            confluent_config = {
                'bootstrap.servers': config.get('bootstrap_servers', '127.0.0.1:9092'),
                'security.protocol': config.get('security_protocol', 'PLAINTEXT'),
                'client.id': 'kafka-e2e-webui',
                'metadata.broker.list': config.get('bootstrap_servers', '127.0.0.1:9092'),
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
            
            logger.info(f"Initializing Kafka clients with config: {confluent_config}")
            self.admin_client = AdminClient(confluent_config)
            self.producer = ConfluentProducer(confluent_config)
            logger.info("Kafka clients initialized successfully")
            
            # Consumer config
            consumer_config = confluent_config.copy()
            consumer_config.update({
                'group.id': config.get('group_id', 'kafka-e2e-webui'),
                'auto.offset.reset': config.get('auto_offset_reset', 'earliest'),
                'enable.auto.commit': config.get('enable_auto_commit', True),
                'session.timeout.ms': config.get('session_timeout_ms', 30000)
            })
            
            self.consumer = ConfluentConsumer(consumer_config)
            logger.info("Consumer initialized successfully")
            
            return True
        except Exception as e:
            logger.error(f"Failed to initialize Kafka clients: {e}")
            import traceback
            logger.error(f"Traceback: {traceback.format_exc()}")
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
            produce_kwargs = {
                'topic': topic,
                'value': message_bytes,
                'key': key_bytes
            }
            if partition is not None:
                produce_kwargs['partition'] = partition
            
            self.producer.produce(**produce_kwargs)
            
            # Wait for message to be delivered
            self.producer.flush(timeout=10)
            
            # Track message count
            if topic not in self.message_counts:
                self.message_counts[topic] = 0
            self.message_counts[topic] += 1
            
            return {
                "success": True,
                "topic": topic,
                "partition": partition or 0,
                "offset": 0,
                "key": key,
                "message": message,
                "timestamp": time.time()
            }
        except Exception as e:
            logger.error(f"Failed to send message: {e}")
            return {"success": False, "error": str(e)}
    
    async def send_multiple_messages(self, topic: str, messages: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Send multiple messages to Kafka topic"""
        try:
            if not self.producer:
                raise Exception("Producer not initialized")
            
            results = []
            for msg in messages:
                message_bytes = msg.get('message', '').encode('utf-8')
                key_bytes = msg.get('key', '').encode('utf-8') if msg.get('key') else None
                
                produce_kwargs = {
                    'topic': topic,
                    'value': message_bytes,
                    'key': key_bytes
                }
                partition = msg.get('partition')
                if partition is not None:
                    produce_kwargs['partition'] = partition
                
                self.producer.produce(**produce_kwargs)
                
                results.append({
                    "topic": topic,
                    "partition": msg.get('partition', 0),
                    "offset": 0,
                    "key": msg.get('key'),
                    "message": msg.get('message', ''),
                    "timestamp": time.time()
                })
            
            self.producer.flush(timeout=10)
            
            # Track message count
            if topic not in self.message_counts:
                self.message_counts[topic] = 0
            self.message_counts[topic] += len(messages)
            
            return {"success": True, "results": results}
        except Exception as e:
            logger.error(f"Failed to send multiple messages: {e}")
            return {"success": False, "error": str(e)}
    
    async def consume_messages(self, topic: str, max_messages: int = 10, timeout_ms: int = 1000) -> Dict[str, Any]:
        """Consume messages from Kafka topic"""
        try:
            # Create a temporary consumer to avoid interfering with the main consumer
            from confluent_kafka import Consumer
            temp_config = {
                'bootstrap.servers': '127.0.0.1:9092',
                'group.id': 'temp-message-reader',
                'auto.offset.reset': 'earliest',
                'enable.auto.commit': False
            }
            
            temp_consumer = Consumer(temp_config)
            temp_consumer.subscribe([topic])
            messages = []
            
            try:
                for _ in range(max_messages):
                    msg = temp_consumer.poll(timeout=timeout_ms / 1000)
                    if msg is None:
                        break
                    if msg.error():
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                    
                    messages.append({
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "key": msg.key().decode('utf-8') if msg.key() else None,
                        "value": msg.value().decode('utf-8') if msg.value() else None,
                        "timestamp": msg.timestamp()[1] if msg.timestamp() else time.time(),
                        "timestamp_type": msg.timestamp()[0] if msg.timestamp() else None
                    })
            finally:
                temp_consumer.close()
            
            return {"success": True, "messages": messages}
        except Exception as e:
            logger.error(f"Failed to consume messages: {e}")
            return {"success": False, "error": str(e)}
    
    async def list_topics(self) -> Dict[str, Any]:
        """List all available topics"""
        try:
            logger.info(f"Admin client status: {self.admin_client is not None}")
            if self.admin_client is None:
                raise Exception("Admin client not initialized")
            
            logger.info("Attempting to list topics...")
            metadata = self.admin_client.list_topics(timeout=5)
            topics = list(metadata.topics.keys())
            logger.info(f"Found {len(topics)} topics: {topics}")
            
            return {"success": True, "topics": topics}
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            return {"success": False, "error": str(e)}
    
    async def create_topic(self, topic: str, num_partitions: int = 1, replication_factor: int = 1) -> Dict[str, Any]:
        """Create a new Kafka topic"""
        try:
            if self.admin_client is None:
                raise Exception("Admin client not initialized")
            
            new_topic = NewTopic(
                topic=topic,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )
            
            fs = self.admin_client.create_topics([new_topic])
            
            for topic_name, f in fs.items():
                try:
                    f.result()
                    return {"success": True, "topic": topic_name, "message": "Topic created successfully"}
                except Exception as e:
                    return {"success": False, "error": str(e)}
                    
        except Exception as e:
            logger.error(f"Failed to create topic: {e}")
            return {"success": False, "error": str(e)}
    
    async def get_topic_info(self, topic: str) -> Dict[str, Any]:
        """Get detailed information about a topic"""
        try:
            if self.admin_client is None:
                raise Exception("Admin client not initialized")
            
            metadata = self.admin_client.list_topics(timeout=10)
            if topic not in metadata.topics:
                return {"success": False, "error": f"Topic {topic} not found"}
            
            topic_metadata = metadata.topics[topic]
            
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
    
    async def get_queue_length(self, topic: str) -> Dict[str, Any]:
        """Get queue length information for a topic"""
        try:
            if self.admin_client is None:
                raise Exception("Admin client not initialized")
            
            metadata = self.admin_client.list_topics(timeout=10)
            if topic not in metadata.topics:
                return {"success": False, "error": f"Topic {topic} not found"}
            
            topic_metadata = metadata.topics[topic]
            
            queue_info = {
                "topic": topic,
                "partitions": len(topic_metadata.partitions),
                "partition_details": []
            }
            
            # Get high water marks for each partition
            for partition_id, partition in topic_metadata.partitions.items():
                try:
                    # Use the existing consumer to get high water marks
                    if self.consumer:
                        from confluent_kafka import TopicPartition
                        
                        # Get high water mark (latest offset)
                        high_water_mark = self.consumer.get_watermark_offsets(
                            TopicPartition(topic, partition_id)
                        )[1]  # [0] is low water mark, [1] is high water mark
                        
                        # Get consumer group offset
                        consumer_offset = 0
                        try:
                            # Try to get committed offset for the consumer group
                            committed_offsets = self.consumer.committed([
                                TopicPartition(topic, partition_id)
                            ])
                            if committed_offsets and committed_offsets[0].offset >= 0:
                                consumer_offset = committed_offsets[0].offset
                        except Exception:
                            # If no committed offset, assume 0
                            consumer_offset = 0
                        
                        # Calculate lag
                        lag = max(0, high_water_mark - consumer_offset)
                        
                        queue_info["partition_details"].append({
                            "partition": partition_id,
                            "high_water_mark": high_water_mark,
                            "consumer_offset": consumer_offset,
                            "lag": lag
                        })
                    else:
                        # Fallback if consumer not available - use tracked message counts
                        tracked_messages = self.message_counts.get(topic, 0)
                        # Distribute messages across partitions (simple approach)
                        messages_per_partition = tracked_messages // len(topic_metadata.partitions)
                        remaining_messages = tracked_messages % len(topic_metadata.partitions)
                        
                        # Give extra messages to first few partitions
                        partition_messages = messages_per_partition + (1 if partition_id < remaining_messages else 0)
                        
                        queue_info["partition_details"].append({
                            "partition": partition_id,
                            "high_water_mark": partition_messages,
                            "consumer_offset": 0,
                            "lag": partition_messages
                        })
                    
                except Exception as e:
                    logger.warning(f"Failed to get metrics for partition {partition_id}: {e}")
                    # Fallback to basic info
                    queue_info["partition_details"].append({
                        "partition": partition_id,
                        "high_water_mark": 0,
                        "consumer_offset": 0,
                        "lag": 0
                    })
            
            return {"success": True, "queue_info": queue_info}
        except Exception as e:
            logger.error(f"Failed to get queue length: {e}")
            return {"success": False, "error": str(e)}
    
    def get_message_counts(self) -> Dict[str, int]:
        """Get tracked message counts for all topics"""
        return self.message_counts.copy()
    
    async def close(self):
        """Close all Kafka connections"""
        try:
            if self.producer:
                self.producer.flush()
            if self.consumer:
                self.consumer.close()
        except Exception as e:
            logger.error(f"Error closing Kafka connections: {e}")
