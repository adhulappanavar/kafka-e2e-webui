from fastapi import APIRouter, HTTPException, Request
from app.models.schemas import ConsumeRequest, QueueLengthRequest, ApiResponse
from app.core.kafka_client_simple import KafkaClient
import logging

logger = logging.getLogger(__name__)
router = APIRouter()

@router.post("/consume", response_model=ApiResponse)
async def consume_messages(request: Request, consume_request: ConsumeRequest):
    """Consume messages from a Kafka topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.consume_messages(
            topic=consume_request.topic,
            max_messages=consume_request.max_messages,
            timeout_ms=consume_request.timeout_ms
        )
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data={
                    "topic": consume_request.topic,
                    "message_count": len(result["messages"]),
                    "messages": result["messages"]
                }
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to consume messages")
            )
    except Exception as e:
        logger.error(f"Error consuming messages: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/queue-length", response_model=ApiResponse)
async def get_queue_length(request: Request, queue_request: QueueLengthRequest):
    """Get queue length and lag information for a topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.get_queue_length(queue_request.topic)
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data=result["queue_info"]
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to get queue length")
            )
    except Exception as e:
        logger.error(f"Error getting queue length: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/topics/{topic_name}/messages", response_model=ApiResponse)
async def get_topic_messages(
    request: Request, 
    topic_name: str, 
    max_messages: int = 10,
    timeout_ms: int = 1000
):
    """Get messages from a specific topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.consume_messages(
            topic=topic_name,
            max_messages=max_messages,
            timeout_ms=timeout_ms
        )
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data={
                    "topic": topic_name,
                    "message_count": len(result["messages"]),
                    "messages": result["messages"]
                }
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to get messages")
            )
    except Exception as e:
        logger.error(f"Error getting topic messages: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/topics/{topic_name}/queue-info", response_model=ApiResponse)
async def get_topic_queue_info(request: Request, topic_name: str):
    """Get queue information for a specific topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.get_queue_length(topic_name)
        
        if result["success"]:
            return ApiResponse(
                success=True,
                data=result["queue_info"]
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to get queue info")
            )
    except Exception as e:
        logger.error(f"Error getting topic queue info: {e}")
        raise HTTPException(status_code=500, detail=str(e))
