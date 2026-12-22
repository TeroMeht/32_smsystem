from __future__ import annotations

from datetime import date

from data_sources._bar import IncomingBar
from indicators.candle_row import CandleRow  # re-exported from shared package
from pydantic import BaseModel



BAR_MINUTES = 2
MonitoredSymbols = dict[str, int]  # symbol -> symbolid


def candle_row_from_incoming(incoming, symbol: str, symbolid: int) -> "CandleRow":

    return CandleRow(
        symbol   = symbol,
        symbolid = symbolid,
        ts       = incoming.date,
        open     = float(incoming.open),
        high     = float(incoming.high),
        low      = float(incoming.low),
        close    = float(incoming.close),
        volume   = float(incoming.volume),
    )


# ---------------------------------------------------------------------------
# Canonical bar -- the ONLY bar shape used past the adapter boundary
# ---------------------------------------------------------------------------


class DailyBar(BaseModel):

    symbol: str
    symbolid: int
    d: date
    open: float
    high: float
    low: float
    close: float
    volume: int

    @classmethod
    def from_incoming(cls, ib: IncomingBar, symbol: str, symbolid: int) -> "DailyBar":

        return cls(
            symbol   = symbol,
            symbolid = symbolid,
            d        = ib.date.date(),
            open     = float(ib.open),
            high     = float(ib.high),
            low      = float(ib.low),
            close    = float(ib.close),
            volume   = int(ib.volume),
        )




