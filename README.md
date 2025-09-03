# Kafka E2E Web UI

A comprehensive web-based interface for Kafka end-to-end testing and monitoring, built with Next.js frontend and FastAPI backend.

## Features

- **Admin Panel**: Configure Kafka connection settings and manage topics
- **Producer**: Send single/multiple messages and create partitions
- **Consumer**: Monitor message consumption and queue status
- **Visual Monitor**: Real-time topic visualization with message flow animation
- **Dashboard**: Overview of system status and metrics

## Architecture

- **Frontend**: Next.js with TypeScript and Tailwind CSS
- **Backend**: FastAPI with Python
- **Kafka Client**: Confluent Kafka Python client
- **Infrastructure**: Docker Compose for Kafka, Zookeeper, and Kafka UI

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.8+
- Node.js 18+
- npm or yarn

### 1. Start Kafka Infrastructure

```bash
# Start Kafka, Zookeeper, and Kafka UI
docker-compose up -d
```

### 2. Backend Setup

```bash
cd backend
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
python main.py
```

The backend will be available at `http://localhost:8000`

### 3. Frontend Setup

```bash
cd frontend
npm install
npm run dev
```

The frontend will be available at `http://localhost:3000`

## Usage

1. **Configure Connection**: Go to Admin page and test Kafka connection
2. **Create Topics**: Use Admin page to create topics with desired partitions
3. **Send Messages**: Use Producer page to send single or bulk messages
4. **Monitor Messages**: Use Consumer page to view and consume messages
5. **Visual Monitoring**: Use Visual page to see real-time message flow

## API Endpoints

### Admin API
- `GET /api/admin/topics` - List all topics
- `POST /api/admin/topics` - Create new topic
- `POST /api/admin/test-connection` - Test Kafka connection

### Producer API
- `POST /api/producer/send-single` - Send single message
- `POST /api/producer/send-multiple` - Send multiple messages
- `POST /api/producer/send-bulk` - Send bulk messages

### Consumer API
- `POST /api/consumer/consume` - Consume messages
- `GET /api/consumer/topics/{topic}/messages` - Get topic messages
- `GET /api/consumer/topics/{topic}/queue-info` - Get queue information

## Development

### Project Structure

```
├── backend/
│   ├── app/
│   │   ├── core/          # Kafka client implementation
│   │   ├── models/        # Pydantic models
│   │   └── routers/       # API routes
│   ├── main.py           # FastAPI application
│   └── requirements.txt  # Python dependencies
├── frontend/
│   ├── src/
│   │   ├── app/          # Next.js pages
│   │   ├── components/   # Reusable components
│   │   ├── lib/          # API client and utilities
│   │   └── types/        # TypeScript interfaces
│   └── package.json      # Node.js dependencies
└── docker-compose.yml    # Kafka infrastructure
```

### Adding New Features

1. **Backend**: Add new routes in `backend/app/routers/`
2. **Frontend**: Add new pages in `frontend/src/app/`
3. **API Integration**: Update `frontend/src/lib/api.ts`

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

MIT License - see LICENSE file for details