import jwt
import pytest
from gridpulse_shared.schemas import UserRole
from gridpulse_shared.security import (
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)


@pytest.mark.unit
def test_password_hashing_and_verification() -> None:
    pw = "GridPulseSecret!2026"
    hashed = hash_password(pw)
    assert hashed != pw
    assert verify_password(pw, hashed) is True
    assert verify_password("WrongPassword!", hashed) is False


@pytest.mark.unit
def test_jwt_create_and_decode() -> None:
    secret = "unit-test-secret-key-at-least-32-chars"
    token = create_access_token(
        subject="user-123",
        username="operator@gridpulse.local",
        role=UserRole.OPERATOR,
        secret_key=secret,
        expires_minutes=15,
    )
    decoded = decode_access_token(token, secret_key=secret)
    assert decoded.sub == "user-123"
    assert decoded.username == "operator@gridpulse.local"
    assert decoded.role == UserRole.OPERATOR


@pytest.mark.unit
def test_jwt_invalid_signature_rejected() -> None:
    token = create_access_token(
        subject="user-123",
        username="admin@gridpulse.local",
        role=UserRole.ADMIN,
        secret_key="secret-one-with-at-least-32-bytes",
    )
    with pytest.raises(jwt.PyJWTError):
        decode_access_token(token, secret_key="wrong-secret-key-at-least-32-bytes")
