from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import uvicorn
from app.routers import admin, consumer, producer
from app.core.config import settings
from app.core.kafka_client_simple import KafkaClient

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    app.state.kafka_client = KafkaClient()
    yield
    # Shutdown
    if hasattr(app.state, 'kafka_client'):
        await app.state.kafka_client.close()

app = FastAPI(
    title="Kafka E2E Web UI",
    description="A comprehensive Kafka management interface",
    version="1.0.0",
    lifespan=lifespan
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],  # React dev server
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers
app.include_router(admin.router, prefix="/api/admin", tags=["admin"])
app.include_router(consumer.router, prefix="/api/consumer", tags=["consumer"])
app.include_router(producer.router, prefix="/api/producer", tags=["producer"])

@app.get("/")
async def root():
    return {"message": "Kafka E2E Web UI API"}

@app.get("/health")
async def health_check():
    return {"status": "healthy"}

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True
    )
