"""
foundry/api/main.py
Stage 8: The FastAPI Application.
Exposes the underlying Memgraph ontology and TimescaleDB state.
"""
from contextlib import asynccontextmanager
from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from core.connections import init_all
from api.routers import ontology, geo, system, live

# Global connection references
_CONNECTIONS = {}

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: ensure connections
    mg, ts, qd, rd, mio = init_all()
    _CONNECTIONS["mg"] = mg
    _CONNECTIONS["ts"] = ts
    _CONNECTIONS["qd"] = qd
    _CONNECTIONS["rd"] = rd
    _CONNECTIONS["mio"] = mio
    yield
    # Shutdown logic (if any specific close ops needed)
    pass

app = FastAPI(
    title="Foundry Ontology Engine API",
    description="API surface for the self-evolving ontology and geospatial tracking layers",
    version="0.1.0",
    lifespan=lifespan,
)

# CORS configuration
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount sub-routers
app.include_router(system.router, prefix="/api/v1/system", tags=["System"])
app.include_router(ontology.router, prefix="/api/v1/ontology", tags=["Ontology Engine"])
app.include_router(geo.router, prefix="/api/v1/geo", tags=["Geospatial Tracking"])
app.include_router(live.router, prefix="/api/v1/live", tags=["Live Sources"])

@app.get("/", tags=["Root"])
def root():
    return {
        "status": "online",
        "service": "Foundry API",
        "endpoints": ["/docs", "/api/v1/system/health"]
    }


@app.get("/favicon.ico", include_in_schema=False)
def favicon() -> Response:
    return Response(status_code=204)

def get_db(service: str):
    """Dependency injection helper"""
    return _CONNECTIONS.get(service)
