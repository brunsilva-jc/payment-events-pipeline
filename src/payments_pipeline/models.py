from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class PaymentMethod(StrEnum):
    PIX = "pix"
    CREDIT_CARD = "credit_card"
    DEBIT_CARD = "debit_card"
    BOLETO = "boleto"


class PaymentStatus(StrEnum):
    APPROVED = "approved"
    DECLINED = "declined"
    REFUNDED = "refunded"


class PaymentEvent(BaseModel):
    """Contract of a message on the payments topic.

    ``event_id`` is the idempotency key: the producer guarantees it is unique per business
    event, so a redelivered message has the same id and is stored only once.
    """

    model_config = ConfigDict(frozen=True)

    event_id: UUID
    merchant_id: str = Field(min_length=1, max_length=64)
    amount: Decimal = Field(gt=0, max_digits=14, decimal_places=2)
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    method: PaymentMethod
    status: PaymentStatus
    occurred_at: datetime
