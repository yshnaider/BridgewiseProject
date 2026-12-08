"""Pydantic models of the API responses (analysis document, list, health, errors)."""

from typing import Annotated

from pydantic import UUID4, BaseModel, ConfigDict, Field, field_validator

UUID_STR = Annotated[str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")]

class PostPriceResponse(BaseModel):
    """202 body of POST /v1/prices: exactly {"event_id": "<uuid4>"}."""

    model_config = ConfigDict(extra="forbid")  # any other key fails validation

    event_id: UUID4  # must parse as a UUID, and be version 4

    @field_validator("event_id", mode="before")
    @classmethod
    def canonical_string(cls, value):
        # Runs on the raw JSON value, before UUID4 parsing. UUID4 alone would also
        # accept uppercase, {braces}, "urn:uuid:..." or the 32-digit form without dashes.
        if not isinstance(value, str) or len(value) != 36 or value != value.lower():
            raise ValueError("must be a canonical UUID string: lowercase 8-4-4-4-12")
        return value

class AnalysisDocument(BaseModel):
    """analysis::{TICKER} in Couchbase; also the GET /v1/analysis/{ticker} body and each list item.

    Shape only. Business rules (window length, score range, summary text) are asserted in tests.
    """

    model_config = ConfigDict(extra="forbid")

    ticker: Annotated[str, Field(pattern=r"^[A-Z][A-Z0-9]{0,9}$")]
    window: list[float]
    last_price: float
    last_ts: int
    sma_5: float
    change_pct: float
    score: float
    ticks_count: int
    source_event_ids: list[UUID_STR]
    summary: str
    updated_at: Annotated[str, Field(pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")]
