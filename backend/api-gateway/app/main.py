"""Central FastAPI API Gateway with JWT auth, RBAC, WebSocket fan-out, and observability."""

import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

import jwt
from fastapi import (
    FastAPI,
    HTTPException,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from gridpulse_shared.database import seed_initial_data
from gridpulse_shared.logging import configure_logging, correlation_id_ctx, get_logger
from gridpulse_shared.metrics import (
    api_request_duration_seconds,
    api_requests_total,
    database_connection_status,
    metrics_response,
    redis_connection_status,
)
from gridpulse_shared.models import User
from gridpulse_shared.schemas import DependencyStatus, HealthResponse
from gridpulse_shared.security import decode_access_token
from sqlalchemy import select

from app.deps import gateway_state
from app.routes_auth import router as auth_router
from app.routes_grid import router as grid_router
from app.ws_manager import WebSocketManager

SERVICE_NAME = "api-gateway"
configure_logging(SERVICE_NAME, gateway_state.settings.log_level, gateway_state.settings.log_format)
logger = get_logger(__name__)

ws_manager = WebSocketManager(gateway_state.redis)
MAX_REQUEST_BODY_BYTES = 1_048_576  # 1 MiB


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    try:
        async with gateway_state.db.session_factory() as session:
            await seed_initial_data(session, gateway_state.settings)
        database_connection_status.labels(service=SERVICE_NAME).set(1)
    except Exception as exc:
        database_connection_status.labels(service=SERVICE_NAME).set(0)
        logger.warning("API Gateway initial seed deferred: %s", exc)

    ws_manager.start_listener()
    yield
    await ws_manager.stop_listener()
    await gateway_state.redis.close()
    await gateway_state.db.close()


app = FastAPI(
    title="GridPulse API Gateway",
    version="1.0.0",
    description="Cloud-Native Real-Time Grid Telemetry and Monitoring Platform (Simulation Only)",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=gateway_state.settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-Correlation-ID"],
)


@app.middleware("http")
async def request_guard_and_metrics(
    request: Request,
    call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    content_length = request.headers.get("content-length")
    if content_length and int(content_length) > MAX_REQUEST_BODY_BYTES:
        return JSONResponse(status_code=413, content={"detail": "Request payload too large"})

    corr_id = request.headers.get("X-Correlation-ID") or str(uuid4())
    token = correlation_id_ctx.set(corr_id)
    start = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Correlation-ID"] = corr_id
        return response
    finally:
        duration = time.perf_counter() - start
        path = request.url.path
        api_requests_total.labels(
            service=SERVICE_NAME,
            method=request.method,
            path=path,
            status_code=str(status_code),
        ).inc()
        api_request_duration_seconds.labels(
            service=SERVICE_NAME, method=request.method, path=path
        ).observe(duration)
        correlation_id_ctx.reset(token)


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Unhandled API exception on %s %s",
        request.method,
        request.url.path,
        exc_info=exc,
    )
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )


app.include_router(auth_router)
app.include_router(grid_router)


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", service=SERVICE_NAME)


@app.get("/ready", response_model=HealthResponse)
async def ready() -> HealthResponse:
    db_ok, db_lat, db_err = await gateway_state.db.check_health()
    redis_ok, redis_lat, redis_err = await gateway_state.redis.check_health()
    database_connection_status.labels(service=SERVICE_NAME).set(1 if db_ok else 0)
    redis_connection_status.labels(service=SERVICE_NAME).set(1 if redis_ok else 0)

    deps = [
        DependencyStatus(name="postgresql", healthy=db_ok, latency_ms=db_lat, detail=db_err),
        DependencyStatus(name="redis", healthy=redis_ok, latency_ms=redis_lat, detail=redis_err),
    ]
    if not db_ok:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=HealthResponse(
                status="unready", service=SERVICE_NAME, dependencies=deps
            ).model_dump(mode="json"),
        )
    return HealthResponse(status="ready", service=SERVICE_NAME, dependencies=deps)


@app.get("/metrics")
async def metrics() -> Response:
    return metrics_response()


@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket, token: str | None = None) -> None:
    if not token:
        await websocket.close(code=4401, reason="Missing authentication token")
        return
    try:
        token_payload = decode_access_token(
            token,
            secret_key=gateway_state.settings.jwt_secret_key,
            algorithm=gateway_state.settings.jwt_algorithm,
        )
    except jwt.PyJWTError:
        await websocket.close(code=4401, reason="Invalid authentication token")
        return

    async with gateway_state.db.session_factory() as session:
        user = await session.scalar(select(User).where(User.username == token_payload.username))
        if user is None or not user.is_active:
            await websocket.close(code=4401, reason="User account inactive or not found")
            return

    await ws_manager.connect(websocket)
    try:
        await websocket.send_json(
            {
                "type": "system.connected",
                "data": {"message": "Connected to GridPulse real-time telemetry stream"},
            }
        )
        while True:
            msg = await websocket.receive_text()
            if msg == "ping":
                await websocket.send_json({"type": "system.pong", "data": {}})
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
