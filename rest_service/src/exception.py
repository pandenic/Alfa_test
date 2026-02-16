from pathlib import Path

from fastapi import HTTPException


class SymbolRequiredError(HTTPException):
    """Raised when the symbol query parameter is missing."""
    def __init__(self) -> None:
        super().__init__(status_code=400, detail="Query parameter 'symbol' is required")

class SymbolNotFoundError(HTTPException):
    """Raised when a symbol is not found."""
    def __init__(self, symbol: str) -> None:
        super().__init__(status_code=404, detail=f"Symbol '{symbol}' not found")

class DatasetNotFoundError(FileNotFoundError):
    """Raised when a dataset is not found."""
    def __init__(self, path: Path) -> None:
        super().__init__(f"Dataset not found on loading: {path}")
