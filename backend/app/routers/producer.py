from fastapi import APIRouter, HTTPException, Request
from app.models.schemas import MessageRequest, MultipleMessageRequest, ApiResponse
from app.core.kafka_client_simple import KafkaClient
import logging
import time

logger = logging.getLogger(__name__)
router = APIRouter()

@router.post("/send-single", response_model=ApiResponse)
async def send_single_message(request: Request, message_request: MessageRequest):
    """Send a single message to a Kafka topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.send_message(
            topic=message_request.topic,
            message=message_request.message,
            key=message_request.key,
            partition=message_request.partition
        )
        
        if result["success"]:
            return ApiResponse(
                success=True,
                message="Message sent successfully",
                data=result
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to send message")
            )
    except Exception as e:
        logger.error(f"Error sending single message: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/send-multiple", response_model=ApiResponse)
async def send_multiple_messages(request: Request, messages_request: MultipleMessageRequest):
    """Send multiple messages to a Kafka topic"""
    try:
        kafka_client = request.app.state.kafka_client
        result = await kafka_client.send_multiple_messages(
            topic=messages_request.topic,
            messages=messages_request.messages
        )
        
        if result["success"]:
            return ApiResponse(
                success=True,
                message=f"Successfully sent {len(result['results'])} messages",
                data=result
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to send messages")
            )
    except Exception as e:
        logger.error(f"Error sending multiple messages: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/send-bulk", response_model=ApiResponse)
async def send_bulk_messages(
    request: Request,
    topic: str,
    message_count: int = 100,
    message_prefix: str = "bulk_message",
    key_prefix: str = "bulk_key"
):
    """Send a bulk of test messages to a topic"""
    try:
        kafka_client = request.app.state.kafka_client
        
        # Generate bulk messages
        messages = []
        for i in range(message_count):
            # Process template placeholders
            processed_message = message_prefix.replace("{index}", str(i)).replace("{{index}}", str(i))
            processed_message = processed_message.replace("{timestamp}", str(int(time.time() * 1000))).replace("{{timestamp}}", str(int(time.time() * 1000)))
            
            messages.append({
                "message": processed_message,
                "key": f"{key_prefix}_{i}"
            })
        
        result = await kafka_client.send_multiple_messages(
            topic=topic,
            messages=messages
        )
        
        if result["success"]:
            return ApiResponse(
                success=True,
                message=f"Successfully sent {len(result['results'])} bulk messages",
                data=result
            )
        else:
            return ApiResponse(
                success=False,
                error=result.get("error", "Failed to send bulk messages")
            )
    except Exception as e:
        logger.error(f"Error sending bulk messages: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/create-partitions", response_model=ApiResponse)
async def create_partitions(request: Request, topic: str, num_partitions: int):
    """Create additional partitions for a topic"""
    try:
        kafka_client = request.app.state.kafka_client
        
        # Get current topic info
        topic_info = await kafka_client.get_topic_info(topic)
        
        if not topic_info["success"]:
            return ApiResponse(
                success=False,
                error="Failed to get topic information"
            )
        
        current_partitions = topic_info["partitions"]
        
        if num_partitions <= current_partitions:
            return ApiResponse(
                success=False,
                error=f"New partition count ({num_partitions}) must be greater than current count ({current_partitions})"
            )
        
        # Note: This is a simplified implementation
        # In a real scenario, you'd use the admin client to alter topic partitions
        return ApiResponse(
            success=True,
            message=f"Partition creation requested for topic '{topic}' from {current_partitions} to {num_partitions} partitions",
            data={
                "topic": topic,
                "current_partitions": current_partitions,
                "requested_partitions": num_partitions
            }
        )
    except Exception as e:
        logger.error(f"Error creating partitions: {e}")
        raise HTTPException(status_code=500, detail=str(e))
