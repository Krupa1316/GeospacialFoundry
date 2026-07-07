"""
foundry/api/routers/system.py
Health and system state endpoints.
"""
from fastapi import APIRouter
from core.connections import MemgraphConnection, TimescaleConnection, QdrantConnection, RedisConnection, MinioConnection

router = APIRouter()

@router.get("/health")
def health_check():
    """Checks the health of all backing services."""
    services = {
        "memgraph": MemgraphConnection().test_connection(),
        "timescaledb": TimescaleConnection().test_connection(),
        "qdrant": QdrantConnection().test_connection(),
        "redis": RedisConnection().test_connection(),
        "minio": MinioConnection().test_connection(),
    }
    healthy = all(services.values())
    return {
        "status": "healthy" if healthy else "degraded",
        "services": services
    }
