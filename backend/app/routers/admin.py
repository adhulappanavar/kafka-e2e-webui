from fastapi import APIRouter, HTTPException, Request, Query
from app.models.schemas import KafkaConfig, ApiResponse
from app.core.kafka_client_simple import KafkaClient
import logging

logger = logging.getLogger(__name__)
router = APIRouter()

@router.post("/config", response_model=ApiResponse)
async def update_kafka_config(request: Request, config: KafkaConfig):
    """Update Kafka configuration and test connection"""
    try:
        kafka_client = request.app.state.kafka_client
        
        # Convert Pydantic model to dict
        config_dict = config.dict()
        
        # Initialize Kafka client with new config
        success = await kafka_client.initialize(config_dict)
        
        if success:
            return ApiResponse(
                success=True,
                message="Kafka configuration updated successfully",
                data={"config": config_dict}
            )
        else:
            return ApiResponse(
                success=False,
                error="Failed to connect to Kafka with provided configuration"
            )
    except Exception as e:
        logger.error(f"Error updating Kafka config: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/config", response_model=ApiResponse)
async def get_kafka_config(request: Request):
    """Get current Kafka configuration"""
    try:
        kafka_client = request.app.state.kafka_client
        return ApiResponse(
            success=True,
            data={"config": kafka_client.config}
        )
    except Exception as e:
        logger.error(f"Error getting Kafka config: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/test-connection", response_model=ApiResponse)
async def test_kafka_connection(request: Request):
    """Test Kafka connection"""
    try:
        kafka_client = request.app.state.kafka_client
        
        # Initialize with default config if not already initialized
        if not kafka_client.admin_client:
            default_config = {
                'bootstrap_servers': '127.0.0.1:9092',
                'security_protocol': 'PLAINTEXT',
                'group_id': 'kafka-e2e-webui',
                'auto_offset_reset': 'earliest',
                'enable_auto_commit': True,
                'session_timeout_ms': 30000,
                'request_timeout_ms': 30000,
                'max_poll_records': 500,
                'verbose': False
            }
            success = await kafka_client.initialize(default_config)
            if not success:
                return ApiResponse(
                    success=False,
                    error="Failed to initialize Kafka client with default configuration"
                )
        
        # Try to list topics to test connection
        result = await kafka_client.list_topics()
        
        if result["success"]:
            return ApiResponse(
                success=True,
                message="Kafka connection successful",
                data={"topics_count": len(result["topics"])}
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Connection failed")
            )
    except Exception as e:
        logger.error(f"Error testing Kafka connection: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/topics", response_model=ApiResponse)
async def list_topics(request: Request):
    """List all available topics"""
    try:
        kafka_client = request.app.state.kafka_client
        
        # Initialize with default config if not already initialized
        if kafka_client.admin_client is None:
            default_config = {
                'bootstrap_servers': '127.0.0.1:9092',
                'security_protocol': 'PLAINTEXT',
                'group_id': 'kafka-e2e-webui',
                'auto_offset_reset': 'earliest',
                'enable_auto_commit': True,
                'session_timeout_ms': 30000,
                'request_timeout_ms': 30000,
                'max_poll_records': 500,
                'verbose': False
            }
            success = await kafka_client.initialize(default_config)
            if not success:
                return ApiResponse(
                    success=False,
                    error="Failed to initialize Kafka client"
                )
        
        result = await kafka_client.list_topics()
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data={"topics": result["topics"]}
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to list topics")
            )
    except Exception as e:
        logger.error(f"Error listing topics: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/topics", response_model=ApiResponse)
async def create_topic(
    request: Request, 
    topic_name: str = Query(..., description="Name of the topic to create"),
    num_partitions: int = Query(1, description="Number of partitions"),
    replication_factor: int = Query(1, description="Replication factor")
):
    """Create a new topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.create_topic(topic_name, num_partitions, replication_factor)
        
        if result["success"]:
            return ApiResponse(
                success=True,
                message=f"Topic '{topic_name}' created successfully",
                data={"topic": topic_name, "partitions": num_partitions, "replication_factor": replication_factor}
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to create topic")
            )
    except Exception as e:
        logger.error(f"Error creating topic: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/topics/{topic_name}", response_model=ApiResponse)
async def get_topic_info(request: Request, topic_name: str):
    """Get detailed information about a topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.get_topic_info(topic_name)
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data=result
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to get topic info")
            )
    except Exception as e:
        logger.error(f"Error getting topic info: {e}")
        raise HTTPException(status_code=500, detail=str(e))
