"""Core GridPulse REST API routes for grid operations, telemetry, alerts, and simulation."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from gridpulse_shared.models import Alert, Sensor, Substation, TelemetryReading
from gridpulse_shared.schemas import SimulationScenario, UserRole
from gridpulse_shared.security import TokenPayload
from pydantic import BaseModel, Field
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.deps import gateway_state, get_current_user, get_db_session, require_roles, write_audit_log

router = APIRouter(prefix="/api/v1", tags=["Grid Operations"])


class CreateSubstationRequest(BaseModel):
    code: str = Field(..., min_length=3, max_length=64)
    name: str = Field(..., min_length=3, max_length=160)
    region: str = Field(..., min_length=2, max_length=120)
    nominal_voltage_kv: float = Field(default=13.8, gt=0)
    capacity_mva: float = Field(default=120.0, gt=0)
    latitude: float | None = None
    longitude: float | None = None


class AlertActionRequest(BaseModel):
    note: str | None = Field(default=None, max_length=500)


class SimulationControlProxyRequest(BaseModel):
    scenario: SimulationScenario | None = None
    interval_seconds: float | None = Field(default=None, ge=0.2, le=60.0)
    seed: int | None = None
    target_substation: str | None = None


class InjectAnomalyProxyRequest(BaseModel):
    scenario: SimulationScenario = SimulationScenario.VOLTAGE_SAG
    substation_code: str | None = "SUB-NORTH-01"
    burst_count: int = Field(default=1, ge=1, le=10)


@router.get("/overview")
async def get_overview(
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    total_substations = int((await session.scalar(select(func.count(Substation.id)))) or 0)
    active_sensors = int(
        (await session.scalar(select(func.count(Sensor.id)).where(Sensor.status != "OFFLINE"))) or 0
    )
    total_sensors = int((await session.scalar(select(func.count(Sensor.id)))) or 0)
    active_alerts = int(
        (
            await session.scalar(
                select(func.count(Alert.id)).where(Alert.status.in_(["OPEN", "ACKNOWLEDGED"]))
            )
        )
        or 0
    )
    critical_alerts = int(
        (
            await session.scalar(
                select(func.count(Alert.id)).where(
                    Alert.status.in_(["OPEN", "ACKNOWLEDGED"]),
                    Alert.severity == "CRITICAL",
                )
            )
        )
        or 0
    )

    one_min_ago = datetime.now(UTC) - timedelta(minutes=1)
    recent_count = int(
        (
            await session.scalar(
                select(func.count(TelemetryReading.id)).where(
                    TelemetryReading.recorded_at >= one_min_ago
                )
            )
        )
        or 0
    )
    avg_freq = await session.scalar(
        select(func.avg(TelemetryReading.frequency_hz)).where(
            TelemetryReading.recorded_at >= one_min_ago
        )
    )
    if avg_freq is None:
        avg_freq = await session.scalar(select(func.avg(TelemetryReading.frequency_hz)))

    db_ok, _, _ = await gateway_state.db.check_health()
    redis_ok, _, _ = await gateway_state.redis.check_health()

    return {
        "simulated_banner": gateway_state.settings.simulation_mode_banner,
        "total_substations": total_substations,
        "active_sensors": active_sensors,
        "total_sensors": total_sensors,
        "telemetry_rate_per_min": recent_count,
        "telemetry_rate_per_sec": round(recent_count / 60.0, 2),
        "active_alerts": active_alerts,
        "critical_alerts": critical_alerts,
        "average_frequency_hz": round(float(avg_freq), 4) if avg_freq is not None else 60.0,
        "system_health": "HEALTHY" if (db_ok and redis_ok) else "DEGRADED",
        "timestamp": datetime.now(UTC).isoformat(),
    }


@router.get("/substations")
async def list_substations(
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, Any]]:
    substations = (
        await session.scalars(
            select(Substation).options(selectinload(Substation.sensors)).order_by(Substation.code)
        )
    ).all()

    results: list[dict[str, Any]] = []
    for sub in substations:
        latest_reading = await session.scalar(
            select(TelemetryReading)
            .where(TelemetryReading.substation_id == sub.id)
            .order_by(desc(TelemetryReading.recorded_at))
            .limit(1)
        )
        results.append(
            {
                "id": str(sub.id),
                "code": sub.code,
                "name": sub.name,
                "region": sub.region,
                "nominal_voltage_kv": float(sub.nominal_voltage_kv),
                "capacity_mva": float(sub.capacity_mva),
                "latitude": sub.latitude,
                "longitude": sub.longitude,
                "status": sub.status,
                "sensor_count": len(sub.sensors),
                "last_telemetry_at": sub.last_telemetry_at.isoformat()
                if sub.last_telemetry_at
                else None,
                "latest_reading": {
                    "voltage_kv": float(latest_reading.voltage_kv),
                    "current_a": float(latest_reading.current_a),
                    "frequency_hz": float(latest_reading.frequency_hz),
                    "active_power_mw": float(latest_reading.active_power_mw),
                    "reactive_power_mvar": float(latest_reading.reactive_power_mvar),
                    "power_factor": float(latest_reading.power_factor),
                    "temperature_c": float(latest_reading.temperature_c),
                    "severity": latest_reading.severity,
                    "recorded_at": latest_reading.recorded_at.isoformat(),
                }
                if latest_reading
                else None,
            }
        )
    return results


@router.post("/substations", status_code=status.HTTP_201_CREATED)
async def create_substation(
    req: CreateSubstationRequest,
    request: Request,
    admin: TokenPayload = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    existing = await session.scalar(select(Substation).where(Substation.code == req.code))
    if existing is not None:
        raise HTTPException(status_code=409, detail="Substation code already exists")

    sub = Substation(
        code=req.code,
        name=req.name,
        region=req.region,
        nominal_voltage_kv=Decimal(str(req.nominal_voltage_kv)),
        capacity_mva=Decimal(str(req.capacity_mva)),
        latitude=req.latitude,
        longitude=req.longitude,
        status="ONLINE",
    )
    session.add(sub)
    await session.flush()
    await write_audit_log(
        session,
        user=admin,
        action="SUBSTATION_CREATED",
        resource_type="substation",
        resource_id=str(sub.id),
        detail={"code": sub.code, "name": sub.name},
        ip_address=request.client.host if request.client else None,
    )
    return {"id": str(sub.id), "code": sub.code, "name": sub.name, "status": sub.status}


@router.get("/substations/{substation_code}")
async def get_substation_detail(
    substation_code: str,
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    sub = await session.scalar(
        select(Substation)
        .options(selectinload(Substation.sensors))
        .where(Substation.code == substation_code)
    )
    if sub is None:
        raise HTTPException(status_code=404, detail="Substation not found")

    readings = (
        await session.scalars(
            select(TelemetryReading)
            .where(TelemetryReading.substation_id == sub.id)
            .order_by(desc(TelemetryReading.recorded_at))
            .limit(40)
        )
    ).all()
    alerts = (
        await session.scalars(
            select(Alert)
            .where(Alert.substation_id == sub.id)
            .order_by(desc(Alert.triggered_at))
            .limit(20)
        )
    ).all()

    return {
        "id": str(sub.id),
        "code": sub.code,
        "name": sub.name,
        "region": sub.region,
        "nominal_voltage_kv": float(sub.nominal_voltage_kv),
        "capacity_mva": float(sub.capacity_mva),
        "status": sub.status,
        "last_telemetry_at": sub.last_telemetry_at.isoformat() if sub.last_telemetry_at else None,
        "sensors": [
            {
                "id": str(s.id),
                "sensor_code": s.sensor_code,
                "sensor_type": s.sensor_type,
                "bay_name": s.bay_name,
                "status": s.status,
                "last_seen_at": s.last_seen_at.isoformat() if s.last_seen_at else None,
            }
            for s in sub.sensors
        ],
        "recent_readings": [
            {
                "id": str(r.id),
                "voltage_kv": float(r.voltage_kv),
                "current_a": float(r.current_a),
                "frequency_hz": float(r.frequency_hz),
                "active_power_mw": float(r.active_power_mw),
                "reactive_power_mvar": float(r.reactive_power_mvar),
                "power_factor": float(r.power_factor),
                "temperature_c": float(r.temperature_c),
                "anomaly_score": r.anomaly_score,
                "severity": r.severity,
                "recorded_at": r.recorded_at.isoformat(),
            }
            for r in reversed(readings)
        ],
        "alerts": [
            {
                "id": str(a.id),
                "severity": a.severity,
                "category": a.category,
                "status": a.status,
                "title": a.title,
                "triggered_at": a.triggered_at.isoformat(),
            }
            for a in alerts
        ],
    }


@router.get("/sensors")
async def list_sensors(
    substation_code: str | None = None,
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, Any]]:
    stmt = select(Sensor).options(selectinload(Sensor.substation)).order_by(Sensor.sensor_code)
    if substation_code:
        stmt = stmt.join(Substation).where(Substation.code == substation_code)
    sensors = (await session.scalars(stmt)).all()

    items: list[dict[str, Any]] = []
    for s in sensors:
        last_reading = await session.scalar(
            select(TelemetryReading)
            .where(TelemetryReading.sensor_id == s.id)
            .order_by(desc(TelemetryReading.recorded_at))
            .limit(1)
        )
        items.append(
            {
                "id": str(s.id),
                "sensor_code": s.sensor_code,
                "sensor_type": s.sensor_type,
                "bay_name": s.bay_name,
                "status": s.status,
                "substation_code": s.substation.code,
                "substation_name": s.substation.name,
                "last_seen_at": s.last_seen_at.isoformat() if s.last_seen_at else None,
                "last_reading": {
                    "voltage_kv": float(last_reading.voltage_kv),
                    "frequency_hz": float(last_reading.frequency_hz),
                    "temperature_c": float(last_reading.temperature_c),
                    "severity": last_reading.severity,
                    "recorded_at": last_reading.recorded_at.isoformat(),
                }
                if last_reading
                else None,
            }
        )
    return items


@router.get("/telemetry")
async def query_telemetry(
    substation_code: str | None = None,
    sensor_code: str | None = None,
    severity: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, Any]]:
    stmt = (
        select(TelemetryReading, Substation.code, Sensor.sensor_code)
        .join(Substation, TelemetryReading.substation_id == Substation.id)
        .join(Sensor, TelemetryReading.sensor_id == Sensor.id)
        .order_by(desc(TelemetryReading.recorded_at))
        .limit(limit)
    )
    if substation_code:
        stmt = stmt.where(Substation.code == substation_code)
    if sensor_code:
        stmt = stmt.where(Sensor.sensor_code == sensor_code)
    if severity:
        stmt = stmt.where(TelemetryReading.severity == severity)

    rows = (await session.execute(stmt)).all()
    return [
        {
            "id": str(r.id),
            "substation_code": sub_code,
            "sensor_code": sen_code,
            "voltage_kv": float(r.voltage_kv),
            "current_a": float(r.current_a),
            "frequency_hz": float(r.frequency_hz),
            "active_power_mw": float(r.active_power_mw),
            "reactive_power_mvar": float(r.reactive_power_mvar),
            "power_factor": float(r.power_factor),
            "temperature_c": float(r.temperature_c),
            "anomaly_score": r.anomaly_score,
            "severity": r.severity,
            "recorded_at": r.recorded_at.isoformat(),
        }
        for r, sub_code, sen_code in reversed(rows)
    ]


@router.get("/alerts")
async def list_alerts(
    alert_status: str | None = Query(default=None, alias="status"),
    severity: str | None = None,
    substation_code: str | None = None,
    limit: int = Query(default=100, ge=1, le=300),
    _user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, Any]]:
    stmt = (
        select(Alert, Substation.code, Substation.name, Sensor.sensor_code)
        .join(Substation, Alert.substation_id == Substation.id)
        .join(Sensor, Alert.sensor_id == Sensor.id)
        .options(selectinload(Alert.history))
        .order_by(desc(Alert.triggered_at))
        .limit(limit)
    )
    if alert_status:
        stmt = stmt.where(Alert.status == alert_status)
    if severity:
        stmt = stmt.where(Alert.severity == severity)
    if substation_code:
        stmt = stmt.where(Substation.code == substation_code)

    rows = (await session.execute(stmt)).all()
    return [
        {
            "id": str(a.id),
            "event_id": str(a.event_id),
            "substation_code": sub_code,
            "substation_name": sub_name,
            "sensor_code": sen_code,
            "severity": a.severity,
            "category": a.category,
            "status": a.status,
            "title": a.title,
            "description": a.description,
            "metric_name": a.metric_name,
            "observed_value": a.observed_value,
            "threshold_value": a.threshold_value,
            "triggered_at": a.triggered_at.isoformat(),
            "acknowledged_at": a.acknowledged_at.isoformat() if a.acknowledged_at else None,
            "acknowledged_by": a.acknowledged_by,
            "resolved_at": a.resolved_at.isoformat() if a.resolved_at else None,
            "resolved_by": a.resolved_by,
            "history": [
                {
                    "id": str(h.id),
                    "previous_status": h.previous_status,
                    "new_status": h.new_status,
                    "actor": h.actor,
                    "note": h.note,
                    "occurred_at": h.occurred_at.isoformat(),
                }
                for h in sorted(a.history, key=lambda x: x.occurred_at)
            ],
        }
        for a, sub_code, sub_name, sen_code in rows
    ]


async def _proxy_alert_action(
    alert_id: UUID,
    action: str,
    note: str | None,
    user: TokenPayload,
    request: Request,
    session: AsyncSession,
) -> dict[str, Any]:
    url = f"{gateway_state.settings.alert_service_url}/api/v1/alerts/{alert_id}/{action}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(url, json={"actor": user.username, "note": note})
    except httpx.HTTPError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Alert Service unreachable: {exc}",
        ) from exc

    if resp.status_code >= 400:
        detail = resp.json().get("detail", resp.text) if resp.content else "Alert update failed"
        raise HTTPException(status_code=resp.status_code, detail=detail)

    await write_audit_log(
        session,
        user=user,
        action=f"ALERT_{action.upper()}",
        resource_type="alert",
        resource_id=str(alert_id),
        detail={"note": note},
        ip_address=request.client.host if request.client else None,
    )
    return dict(resp.json())


@router.post("/alerts/{alert_id}/acknowledge")
async def acknowledge_alert(
    alert_id: UUID,
    req: AlertActionRequest,
    request: Request,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    return await _proxy_alert_action(alert_id, "acknowledge", req.note, user, request, session)


@router.post("/alerts/{alert_id}/resolve")
async def resolve_alert(
    alert_id: UUID,
    req: AlertActionRequest,
    request: Request,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    return await _proxy_alert_action(alert_id, "resolve", req.note, user, request, session)


async def _probe_service(name: str, base_url: str) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=2.5) as client:
            ready_resp = await client.get(f"{base_url}/ready")
            status_url = (
                f"{base_url}/api/v1/simulation/status"
                if name == "grid-sensor-simulator"
                else f"{base_url}/status"
            )
            status_resp = await client.get(status_url)
            return {
                "service": name,
                "reachable": True,
                "ready": ready_resp.status_code == 200,
                "status_code": ready_resp.status_code,
                "details": status_resp.json() if status_resp.status_code == 200 else {},
            }
    except Exception as exc:
        return {
            "service": name,
            "reachable": False,
            "ready": False,
            "error": str(exc),
            "details": {},
        }


@router.get("/observability")
async def get_observability(
    _user: TokenPayload = Depends(get_current_user),
) -> dict[str, Any]:
    db_ok, db_lat, db_err = await gateway_state.db.check_health()
    redis_ok, redis_lat, redis_err = await gateway_state.redis.check_health()

    services = [
        await _probe_service(
            "grid-connector-service", gateway_state.settings.grid_connector_service_url
        ),
        await _probe_service("telemetry-ingestion", gateway_state.settings.ingestion_service_url),
        await _probe_service("telemetry-processor", gateway_state.settings.processor_service_url),
        await _probe_service("alert-service", gateway_state.settings.alert_service_url),
        await _probe_service("grid-sensor-simulator", gateway_state.settings.simulator_service_url),
    ]
    return {
        "api_gateway": {"healthy": True, "timestamp": datetime.now(UTC).isoformat()},
        "postgresql": {"healthy": db_ok, "latency_ms": db_lat, "detail": db_err},
        "redis": {"healthy": redis_ok, "latency_ms": redis_lat, "detail": redis_err},
        "services": services,
    }


async def _proxy_simulator(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    url = f"{gateway_state.settings.simulator_service_url}{path}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.request(method, url, json=payload)
    except httpx.HTTPError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Simulator service unreachable: {exc}",
        ) from exc

    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail=resp.text)
    return dict(resp.json())


@router.get("/simulation/status")
async def get_simulation_status(
    _user: TokenPayload = Depends(get_current_user),
) -> dict[str, Any]:
    return await _proxy_simulator("GET", "/api/v1/simulation/status")


@router.post("/simulation/start")
async def start_simulation(
    request: Request,
    req: SimulationControlProxyRequest | None = None,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    res = await _proxy_simulator(
        "POST", "/api/v1/simulation/start", req.model_dump(exclude_none=True) if req else {}
    )
    await write_audit_log(
        session,
        user=user,
        action="SIMULATION_START",
        resource_type="simulator",
        detail=req.model_dump(exclude_none=True) if req else {},
        ip_address=request.client.host if request.client else None,
    )
    return res


@router.post("/simulation/stop")
async def stop_simulation(
    request: Request,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    res = await _proxy_simulator("POST", "/api/v1/simulation/stop")
    await write_audit_log(
        session,
        user=user,
        action="SIMULATION_STOP",
        resource_type="simulator",
        ip_address=request.client.host if request.client else None,
    )
    return res


@router.post("/simulation/configure")
async def configure_simulation(
    req: SimulationControlProxyRequest,
    request: Request,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    res = await _proxy_simulator(
        "POST", "/api/v1/simulation/configure", req.model_dump(exclude_none=True)
    )
    await write_audit_log(
        session,
        user=user,
        action="SIMULATION_CONFIGURE",
        resource_type="simulator",
        detail=req.model_dump(exclude_none=True),
        ip_address=request.client.host if request.client else None,
    )
    return res


@router.post("/simulation/inject")
async def inject_anomaly(
    req: InjectAnomalyProxyRequest,
    request: Request,
    user: TokenPayload = Depends(require_roles(UserRole.ADMIN, UserRole.OPERATOR)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    res = await _proxy_simulator("POST", "/api/v1/simulation/inject", req.model_dump())
    await write_audit_log(
        session,
        user=user,
        action="SIMULATION_INJECT_ANOMALY",
        resource_type="simulator",
        detail=req.model_dump(),
        ip_address=request.client.host if request.client else None,
    )
    return res
