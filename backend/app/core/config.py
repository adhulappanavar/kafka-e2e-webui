from pydantic_settings import BaseSettings
from typing import List, Optional

class Settings(BaseSettings):
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: Optional[str] = None
    kafka_sasl_username: Optional[str] = None
    kafka_sasl_password: Optional[str] = None
    kafka_ssl_ca_location: Optional[str] = None
    kafka_ssl_certificate_location: Optional[str] = None
    kafka_ssl_key_location: Optional[str] = None
    kafka_auto_offset_reset: str = "earliest"
    kafka_enable_auto_commit: bool = True
    kafka_group_id: str = "kafka-e2e-webui"
    kafka_session_timeout_ms: int = 30000
    kafka_request_timeout_ms: int = 30000
    kafka_max_poll_records: int = 500
    kafka_verbose: bool = False
    
    class Config:
        env_file = ".env"

settings = Settings()

