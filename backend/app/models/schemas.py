from pydantic import BaseModel
from typing import List, Optional, Dict, Any

class KafkaConfig(BaseModel):
    bootstrap_servers: str = "localhost:9092"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    ssl_ca_location: Optional[str] = None
    ssl_certificate_location: Optional[str] = None
    ssl_key_location: Optional[str] = None
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = True
    group_id: str = "kafka-e2e-webui"
    session_timeout_ms: int = 30000
    request_timeout_ms: int = 30000
    max_poll_records: int = 500
    verbose: bool = False

class MessageRequest(BaseModel):
    topic: str
    message: str
    key: Optional[str] = None
    partition: Optional[int] = None

class MultipleMessageRequest(BaseModel):
    topic: str
    messages: List[Dict[str, Any]]

class ConsumeRequest(BaseModel):
    topic: str
    max_messages: int = 10
    timeout_ms: int = 1000

class TopicRequest(BaseModel):
    topic: str
    num_partitions: int = 1
    replication_factor: int = 1

class QueueLengthRequest(BaseModel):
    topic: str

class ApiResponse(BaseModel):
    success: bool
    message: Optional[str] = None
    data: Optional[Dict[str, Any]] = None
    error: Optional[str] = None

