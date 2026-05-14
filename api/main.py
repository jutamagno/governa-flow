import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.routes import drift, lineage, quality, schemas

app = FastAPI(
    title="governa-flow",
    description="Semantic drift detection and trust propagation for banking data pipelines",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(schemas.router)
app.include_router(lineage.router)
app.include_router(quality.router)
app.include_router(drift.router)


@app.get("/health")
def health():
    return {"status": "ok", "service": "governa-flow"}


@app.get("/")
def root():
    return {
        "service": "governa-flow",
        "docs": "/docs",
        "endpoints": ["/schemas", "/lineage", "/quality", "/drift"],
    }


# Prometheus metrics — only attached when the package is installed
try:
    from prometheus_fastapi_instrumentator import Instrumentator
    Instrumentator().instrument(app).expose(app)
except ImportError:
    pass
