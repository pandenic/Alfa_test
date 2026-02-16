from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from dependencies import get_orderlog_service
from exception import SymbolNotFoundError, SymbolRequiredError
from services.orderlog_service import OrderlogService

router = APIRouter(prefix="/api/v1")


@router.get("/health")
async def health(
    service: Annotated[OrderlogService, Depends(get_orderlog_service)],
) -> dict[str, Any]:
    """Return service health status."""
    return service.get_health_info()


@router.get("/orderlog")
async def orderlog(
    symbol: Annotated[str | None, Query(description="Instrument symbol (e.g. GAZP)")] = None,
    from_pos: Annotated[int | None, Query(alias="from", ge=0)] = None,
    to_pos: Annotated[int | None, Query(alias="to", ge=0)] = None,
    service: OrderlogService = Depends(get_orderlog_service),
) -> JSONResponse:
    """Return a slice of the orderlog as a JSON array."""
    if symbol is None:
        raise SymbolRequiredError

    try:
        records = service.get_records(symbol, from_pos, to_pos)
    except FileNotFoundError as e:
        raise SymbolNotFoundError(symbol) from e

    return JSONResponse(content=records)


@router.get("/online")
async def online(
    request: Request,
    symbol: Annotated[str | None, Query(description="Instrument symbol (e.g. GAZP)")] = None,
    from_pos: Annotated[int | None, Query(alias="from", ge=0)] = None,
    limit: Annotated[
        int | None, Query(description="Max records to send (for testing)", ge=1),
    ] = None,
    service: OrderlogService = Depends(get_orderlog_service),
) -> StreamingResponse:
    """Stream orderlog records as newline-delimited JSON (NDJSON).

    The connection stays open after all records are sent, simulating a
    live data feed.  Pass ``limit`` to cap the number of records and
    close the connection (useful for tests).
    """
    if symbol is None:
        raise SymbolRequiredError

    try:
        service.load_dataset(symbol)
    except FileNotFoundError as e:
        raise SymbolNotFoundError(symbol) from e

    generator = service.stream_records(
        symbol=symbol,
        from_pos=from_pos,
        limit=limit,
        is_disconnected=request.is_disconnected,
    )
    return StreamingResponse(generator, media_type="application/x-ndjson")
