"""CRUD and bulk-import endpoints for item_master reference data."""

from __future__ import annotations

import csv
import io

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, UploadFile
from fastapi.responses import Response
from pydantic import ValidationError

from rfid_middleware.api.dependencies import get_item_master_repo
from rfid_middleware.database.exceptions import DuplicateEpcError
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.schemas import (
    ItemMasterBulkImport,
    ItemMasterCreate,
    ItemMasterResponse,
    ItemMasterUpdate,
)

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/api/v1/items", tags=["item-master"])

# CSV columns that map directly to ItemMasterCreate fields
_KNOWN_COLUMNS = frozenset(
    {"epc", "tid", "sku", "product_name", "category", "description", "location", "owner"}
)


# ---------------------------------------------------------------------------
# Static-path routes must appear before /{epc} to avoid being swallowed by it
# ---------------------------------------------------------------------------


@router.get("/stats")
async def get_stats(
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> dict:
    """Return aggregate statistics: total_active, total_inactive, distinct categories."""
    return await repo.get_stats()


@router.post("/bulk")
async def bulk_upsert(
    body: ItemMasterBulkImport,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> dict:
    """Bulk-upsert items from a JSON payload."""
    count = await repo.bulk_upsert(body.items)
    return {"upserted": count}


@router.post("/import-csv")
async def import_csv(
    file: UploadFile,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> dict:
    """Bulk-import items from a multipart CSV file upload.

    Required column: ``epc``.
    Optional columns: ``tid``, ``sku``, ``product_name``, ``category``,
    ``description``, ``location``, ``owner``.
    Any extra columns are merged into the ``metadata`` JSONB field.
    """
    valid_items: list[ItemMasterCreate] = []
    error_details: list[dict] = []

    text_wrapper: io.TextIOWrapper | None = None
    try:
        text_wrapper = io.TextIOWrapper(file.file, encoding="utf-8")
        reader = csv.DictReader(text_wrapper)

        # Accessing .fieldnames triggers reading the header row
        if not reader.fieldnames or "epc" not in reader.fieldnames:
            raise HTTPException(
                status_code=422,
                detail="CSV must contain an 'epc' column header",
            )

        for row_num, row in enumerate(reader, start=2):
            epc_raw = (row.get("epc") or "").strip()
            if not epc_raw:
                error_details.append(
                    {"row": row_num, "epc": "", "error": "EPC is required"}
                )
                continue

            # Build the create payload from known columns
            item_data: dict = {}
            for col in _KNOWN_COLUMNS:
                val = (row.get(col) or "").strip()
                if val:
                    item_data[col] = val

            # Extra columns become metadata key-value pairs
            extra = {
                k: v.strip()
                for k, v in row.items()
                if k is not None and k not in _KNOWN_COLUMNS and (v or "").strip()
            }
            if extra:
                item_data["metadata"] = extra

            try:
                valid_items.append(ItemMasterCreate(**item_data))
            except ValidationError as exc:
                error_details.append(
                    {
                        "row": row_num,
                        "epc": epc_raw,
                        "error": exc.errors()[0]["msg"],
                    }
                )

    except HTTPException:
        raise
    except UnicodeDecodeError:
        raise HTTPException(status_code=422, detail="CSV file must be UTF-8 encoded")
    except csv.Error as exc:
        raise HTTPException(status_code=422, detail=f"CSV parsing error: {exc}")
    finally:
        if text_wrapper is not None:
            try:
                # Detach so TextIOWrapper doesn't close the UploadFile's underlying stream
                text_wrapper.detach()
            except Exception:  # noqa: BLE001
                pass

    upserted = await repo.bulk_upsert(valid_items)
    return {
        "imported": upserted,
        "errors": len(error_details),
        "error_details": error_details,
    }


# ---------------------------------------------------------------------------
# Collection-level routes
# ---------------------------------------------------------------------------


@router.post("", response_model=ItemMasterResponse, status_code=201)
async def create_item(
    body: ItemMasterCreate,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> ItemMasterResponse:
    """Create a single item_master record."""
    try:
        db_item = await repo.create(body)
    except DuplicateEpcError as exc:
        raise HTTPException(status_code=409, detail=f"EPC already exists: {exc.epc}")
    return ItemMasterResponse.model_validate(db_item)


@router.get("")
async def list_items(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=500),
    category: str | None = Query(default=None),
    sku: str | None = Query(default=None),
    search: str | None = Query(default=None),
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> dict:
    """List active items with pagination and optional filtering.

    ``search`` matches against ``epc``, ``sku``, and ``product_name`` (case-insensitive).
    """
    items, total = await _fetch_page(repo, skip, limit, category, sku, search)
    return {
        "items": [ItemMasterResponse.model_validate(item) for item in items],
        "total": total,
        "skip": skip,
        "limit": limit,
    }


async def _fetch_page(
    repo: ItemMasterRepository,
    skip: int,
    limit: int,
    category: str | None,
    sku: str | None,
    search: str | None,
) -> tuple:
    """Run list and count queries concurrently."""
    import asyncio

    items, total = await asyncio.gather(
        repo.list_filtered(skip=skip, limit=limit, category=category, sku=sku, search=search),
        repo.count_filtered(category=category, sku=sku, search=search),
    )
    return items, total


# ---------------------------------------------------------------------------
# Item-level routes  (must come after static paths above)
# ---------------------------------------------------------------------------


@router.get("/{epc}", response_model=ItemMasterResponse)
async def get_item(
    epc: str,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> ItemMasterResponse:
    """Get a single item_master record by EPC."""
    item = await repo.get_by_epc(epc.upper())
    if item is None:
        raise HTTPException(status_code=404, detail=f"Item not found: {epc}")
    return ItemMasterResponse.model_validate(item)


@router.patch("/{epc}", response_model=ItemMasterResponse)
async def update_item(
    epc: str,
    body: ItemMasterUpdate,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> ItemMasterResponse:
    """Partially update an item_master record."""
    item = await repo.update(epc.upper(), body)
    if item is None:
        raise HTTPException(status_code=404, detail=f"Item not found: {epc}")
    return ItemMasterResponse.model_validate(item)


@router.delete("/{epc}", status_code=204, response_class=Response)
async def delete_item(
    epc: str,
    repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> Response:
    """Soft-delete an item_master record (sets is_active=False)."""
    found = await repo.delete(epc.upper())
    if not found:
        raise HTTPException(status_code=404, detail=f"Item not found: {epc}")
    return Response(status_code=204)
