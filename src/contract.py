"""Version 1 of the price event. A breaking change gets a new version and a new topic.

exchange_time_ms: when the price last changed.
confirmed_at_ms: when the live feed last showed it was still the price. Age is counted from here, because
the exchange sends nothing while a quiet token does not move, and an unchanged price is not a stale one.
"""
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class PriceEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal[1] = 1
    event_id: str = Field(min_length=1)
    symbol: str = Field(pattern=r"^[A-Z0-9]{2,12}$")
    source: str = Field(min_length=1)
    kind: Literal["quote", "heartbeat", "trade"]
    price: float = Field(gt=0)
    bid: Optional[float] = Field(default=None, gt=0)
    ask: Optional[float] = Field(default=None, gt=0)
    exchange_time_ms: int = Field(gt=0)
    confirmed_at_ms: int = Field(gt=0)
    produced_at_ms: int = Field(gt=0)
    clock_offset_ms: int = 0

    @model_validator(mode="after")
    def quote_is_whole(self):
        if self.kind != "trade":
            if self.bid is None or self.ask is None:
                raise ValueError("a quote needs both bid and ask")
            if self.ask < self.bid:
                raise ValueError("ask is below bid")
        if self.confirmed_at_ms < self.exchange_time_ms:
            raise ValueError("confirmed before it changed")
        return self
