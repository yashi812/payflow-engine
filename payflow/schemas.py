"""Pydantic DTOs for the HTTP API."""

from decimal import Decimal

from pydantic import BaseModel, Field


class PaymentCreate(BaseModel):
    merchant_ref: str = Field(min_length=1, max_length=255)
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: str = Field(min_length=3, max_length=3, pattern=r"^[A-Za-z]{3}$")


class PaymentOut(BaseModel):
    id: str
    merchant_ref: str
    amount: str
    currency: str
    status: str
    gateway: str | None
    gateway_ref: str | None
    failure_reason: str | None = None


class ChaosUpdate(BaseModel):
    timeout_rate: float | None = Field(default=None, ge=0, le=1)
    refusal_rate: float | None = Field(default=None, ge=0, le=1)
    latency_ms_min: int | None = Field(default=None, ge=0, le=10_000)
    latency_ms_max: int | None = Field(default=None, ge=0, le=10_000)


class AdminAuth(BaseModel):
    pass
