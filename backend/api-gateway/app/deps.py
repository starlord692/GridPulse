"""Shared dependencies, JWT auth, RBAC, rate limiting, and audit logging for API Gateway."""

from collections.abc import AsyncGenerator, Callable
from typing import Any

import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from gridpulse_shared.config import Settings, get_settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.models import AuditLog, User
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.schemas import UserRole
from gridpulse_shared.security import TokenPayload, decode_access_token
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

bearer_scheme = HTTPBearer(auto_error=False)


class GatewayState:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.db = DatabaseManager(self.settings)
        self.redis = GridRedisClient(self.settings)


gateway_state = GatewayState()


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    async with gateway_state.db.session_factory() as session:
        yield session


async def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    session: AsyncSession = Depends(get_db_session),
) -> TokenPayload:
    if credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication credentials missing",
        )
    try:
        token_payload = decode_access_token(
            credentials.credentials,
            secret_key=gateway_state.settings.jwt_secret_key,
            algorithm=gateway_state.settings.jwt_algorithm,
        )
    except jwt.PyJWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired access token",
        ) from exc

    # Verify user remains active
    user = await session.scalar(select(User).where(User.username == token_payload.username))
    if user is None or not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User account inactive or not found",
        )

    # Best-effort Redis rate limit
    client_ip = request.client.host if request.client else "unknown"
    rate_count = await gateway_state.redis.increment_rate_limit(
        f"gridpulse:ratelimit:{token_payload.username}:{client_ip}", window_seconds=60
    )
    if (
        rate_count is not None
        and rate_count > gateway_state.settings.rate_limit_requests_per_minute
    ):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded",
        )

    return token_payload


def require_roles(*allowed_roles: UserRole) -> Callable[[TokenPayload], TokenPayload]:
    def _checker(current_user: TokenPayload = Depends(get_current_user)) -> TokenPayload:
        if current_user.role not in allowed_roles:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Requires one of roles: {[r.value for r in allowed_roles]}",
            )
        return current_user

    return _checker


async def write_audit_log(
    session: AsyncSession,
    *,
    user: TokenPayload,
    action: str,
    resource_type: str,
    resource_id: str | None = None,
    detail: dict[str, Any] | None = None,
    ip_address: str | None = None,
) -> None:
    session.add(
        AuditLog(
            actor_username=user.username,
            actor_role=user.role.value,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            detail=detail or {},
            ip_address=ip_address,
        )
    )
    await session.commit()
