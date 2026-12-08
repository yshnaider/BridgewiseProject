from typing import Annotated

from pydantic import BaseModel, Field, StrictInt, Strict, field_validator


class PriceTick(BaseModel):
    """Body of POST /v1/prices."""

    # 1-10 letters or digits, starting with a letter. Stored uppercased.
    ticker: Annotated[str, Strict(), Field(pattern=r"^[A-Za-z][A-Za-z0-9]{0,9}$")]
    # A JSON number > 0. Strict: the string "100" is rejected; NaN/Infinity too.
    price: Annotated[float, Strict(), Field(gt=0, allow_inf_nan=False)]
    # Epoch milliseconds. Strict: "123", 1.5 and true are rejected.
    ts: StrictInt

    @field_validator("ticker")
    @classmethod
    def uppercase(cls, value: str) -> str:
        return value.upper()
