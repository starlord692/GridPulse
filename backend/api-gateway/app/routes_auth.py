"""Authentication, user profile, and audit-log API routes."""

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, status
from gridpulse_shared.models import AuditLog, User
from gridpulse_shared.schemas import UserRole
from gridpulse_shared.security import (
    TokenPayload,
    create_access_token,
    hash_password,
    verify_password,
)
from pydantic import BaseModel, Field
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.deps import gateway_state, get_current_user, get_db_session, require_roles, write_audit_log

router = APIRouter(prefix="/api/v1", tags=["Authentication & Security"])


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=120)
    password: str = Field(..., min_length=6, max_length=128)


class RegisterUserRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=120)
    full_name: str = Field(..., min_length=2, max_length=160)
    password: str = Field(..., min_length=8, max_length=128)
    role: UserRole = UserRole.OPERATOR


@router.post("/auth/login")
async def login(
    req: LoginRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    user = await session.scalar(select(User).where(User.username == req.username))
    if (
        user is None
        or not user.is_active
        or not verify_password(req.password, user.hashed_password)
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username or password",
        )

    role = UserRole(user.role)
    token = create_access_token(
        subject=str(user.id),
        username=user.username,
        role=role,
        secret_key=gateway_state.settings.jwt_secret_key,
        algorithm=gateway_state.settings.jwt_algorithm,
        expires_minutes=gateway_state.settings.jwt_access_token_expire_minutes,
    )
    ip = request.client.host if request.client else None
    session.add(
        AuditLog(
            actor_username=user.username,
            actor_role=user.role,
            action="USER_LOGIN",
            resource_type="auth",
            resource_id=str(user.id),
            detail={"method": "password"},
            ip_address=ip,
        )
    )
    await session.commit()

    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in_minutes": gateway_state.settings.jwt_access_token_expire_minutes,
        "user": {
            "id": str(user.id),
            "username": user.username,
            "full_name": user.full_name,
            "role": user.role,
        },
    }


@router.get("/auth/me")
async def get_me(
    current_user: TokenPayload = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    user = await session.scalar(select(User).where(User.username == current_user.username))
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    return {
        "id": str(user.id),
        "username": user.username,
        "full_name": user.full_name,
        "role": user.role,
        "is_active": user.is_active,
    }


@router.post("/auth/users", status_code=status.HTTP_201_CREATED)
async def create_user(
    req: RegisterUserRequest,
    request: Request,
    admin_user: TokenPayload = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    existing = await session.scalar(select(User).where(User.username == req.username))
    if existing is not None:
        raise HTTPException(status_code=409, detail="Username already exists")

    user = User(
        username=req.username,
        full_name=req.full_name,
        hashed_password=hash_password(req.password),
        role=req.role.value,
        is_active=True,
    )
    session.add(user)
    await session.flush()
    await write_audit_log(
        session,
        user=admin_user,
        action="USER_CREATED",
        resource_type="user",
        resource_id=str(user.id),
        detail={"created_username": user.username, "assigned_role": user.role},
        ip_address=request.client.host if request.client else None,
    )
    return {
        "id": str(user.id),
        "username": user.username,
        "full_name": user.full_name,
        "role": user.role,
    }


@router.get("/audit-logs")
async def list_audit_logs(
    limit: int = 50,
    _admin: TokenPayload = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, Any]]:
    rows = (
        await session.scalars(
            select(AuditLog).order_by(desc(AuditLog.created_at)).limit(min(limit, 200))
        )
    ).all()
    return [
        {
            "id": str(r.id),
            "actor_username": r.actor_username,
            "actor_role": r.actor_role,
            "action": r.action,
            "resource_type": r.resource_type,
            "resource_id": r.resource_id,
            "detail": r.detail,
            "ip_address": r.ip_address,
            "created_at": r.created_at.isoformat(),
        }
        for r in rows
    ]
