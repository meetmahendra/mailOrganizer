# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Deterministic Attachment Hygiene, `Decimal` Math (`sum == total`), Visual Crop & OCR (`STEP_03A` § 5).

Implements `DocumentScannerPort`:
1. Blocks `BlockedArchiveExtensions` + archive containers (`.zip`, `.rar`, `.7z`, etc.) with
   `0` parser execution.
2. Detects password-protected PDFs via `pypdf.PdfReader.is_encrypted` (`is_password_protected=True`).
3. Parses PDF (`pypdf`), Excel (`openpyxl` `data_only=True` + formula cross-check `data_only=False`),
   CSV/TSV, JSON, safe XML, and scanned images (`LLMGateway.generate_multimodal(task="vision_processing", ...)`).
4. Enforces deterministic `Decimal` arithmetic check:
   `computed_total = sum(line_items) + tax - discount` vs `stated_total` (`<= rounding_tolerance`),
   producing `AMOUNT_MISMATCH_HOLD` discrepancy metadata on mismatch.
5. Extracts bounded PNG `visual_crop_png_bytes` (`<= 128 KB`) via Pillow whenever
   `(not arithmetic_verified)` or `min(ocr_confidence, alignment_confidence) < 0.90`, and renders
   bounded Page-1 PDF preview thumbnails (`render_pdf_page1_thumbnail`, `<= 128 KB`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
import csv
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
from pathlib import PurePath
import re
from typing import Any, Final
import uuid
import xml.etree.ElementTree as ET

import openpyxl
from PIL import Image, ImageDraw
from pydantic import BaseModel, ConfigDict
import pypdf

from core_platform.app.llm.gateway import LLMGateway, get_platform_llm_gateway

from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    InvoiceAlignMinConfidence,
    OcrMinConfidence,
    StaffChaseStatus,
)
from mail_organizer_v1.contracts.envelopes import AttachmentMetaDto
from mail_organizer_v1.contracts.ports import DocumentScannerPort
from mail_organizer_v1.contracts.privacy import is_blocked_archive_filename

MAX_THUMBNAIL_BYTES: Final[int] = 131_072  # 128 KB strict cap per STEP_03A § 5.4
DEFAULT_ROUNDING_TOLERANCE: Final[Decimal] = Decimal("1.0")

BLOCKED_CONTAINER_EXTENSIONS: Final[frozenset[str]] = frozenset(
    {".zip", ".rar", ".7z", ".tar", ".gz", ".bz2", ".xz", ".cab", ".iso", ".dmg"}
)
BLOCKED_CONTAINER_MIMES: Final[frozenset[str]] = frozenset(
    {
        "application/zip",
        "application/x-zip-compressed",
        "application/vnd.rar",
        "application/x-rar-compressed",
        "application/x-7z-compressed",
        "application/x-msdownload",
        "application/x-executable",
    }
)

_CURRENCY_CLEAN_RE: Final[re.Pattern[str]] = re.compile(r"[₹$€£,\s]|(?:\b(?:INR|USD|EUR|GBP|RS\.?)\b)", re.IGNORECASE)
_TRAILING_AMOUNT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<label>[A-Za-z][A-Za-z0-9 /\-_()#&.,]{1,80}?)\s+"
    r"(?:(?:INR|USD|EUR|GBP|Rs\.?|₹|\$|€|£)\s*)?"
    r"(?P<amt>-?\d[\d,]*(?:\.\d{1,4})?)\s*$",
    re.IGNORECASE,
)
_SUM_FORMULA_RE: Final[re.Pattern[str]] = re.compile(
    r"^=\s*SUM\(\s*(?P<col1>[A-Za-z]+)(?P<row1>\d+)\s*:\s*(?P<col2>[A-Za-z]+)(?P<row2>\d+)\s*\)\s*$",
    re.IGNORECASE,
)


class InvoiceMathCheckResult(BaseModel):
    """Deterministic `Decimal` arithmetic audit record for an inspected attachment."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    line_item_amounts: tuple[Decimal, ...] = ()
    tax_amount: Decimal = Decimal("0")
    discount_amount: Decimal = Decimal("0")
    computed_total: Decimal | None = None
    stated_total: Decimal | None = None
    discrepancy_amount: Decimal = Decimal("0")
    formula_mismatch_detected: bool = False
    arithmetic_verified: bool = True
    hold_status: StaffChaseStatus | None = None
    table_bbox: tuple[float, float, float, float] | None = None


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, Decimal):
        return val
    if isinstance(val, int):
        return Decimal(val)
    if isinstance(val, float):
        if val != val:  # NaN check
            return None
        return Decimal(str(val))
    if isinstance(val, str):
        cleaned = _CURRENCY_CLEAN_RE.sub("", val.strip())
        if not cleaned or cleaned in {"-", ".", "+"}:
            return None
        if cleaned.startswith("(") and cleaned.endswith(")"):
            cleaned = f"-{cleaned[1:-1]}"
        try:
            return Decimal(cleaned)
        except InvalidOperation:
            return None
    return None


def _classify_financial_row_label(label: str) -> str:
    low = " ".join(label.strip().lower().split())
    if not low:
        return "ITEM"
    if any(
        k in low
        for k in ("grand total", "total amount", "net payable", "amount due", "balance due", "invoice total")
    ) or low in {"total", "grand_total", "stated_total", "net total"}:
        return "TOTAL"
    if "subtotal" in low or "sub-total" in low or "sub total" in low:
        return "SUBTOTAL"
    if any(k in low for k in ("cgst", "sgst", "igst", "gst", "vat", "sales tax", "service tax")) or low in {
        "tax",
        "tax_amount",
        "taxes",
    }:
        return "TAX"
    if any(k in low for k in ("discount", "rebate", "less:", "credit note")):
        return "DISCOUNT"
    if any(k in low for k in ("description", "item", "particulars", "qty", "quantity", "unit price", "hsn")):
        return "HEADER"
    return "ITEM"


def evaluate_invoice_math(
    *,
    line_items: Sequence[Decimal],
    tax_amount: Decimal = Decimal("0"),
    discount_amount: Decimal = Decimal("0"),
    stated_total: Decimal | None = None,
    formula_mismatch_detected: bool = False,
    rounding_tolerance: Decimal = DEFAULT_ROUNDING_TOLERANCE,
    table_bbox: tuple[float, float, float, float] | None = None,
) -> InvoiceMathCheckResult:
    """Verify `abs((sum(line_items) + tax - discount) - stated_total) <= rounding_tolerance`."""
    items_tuple = tuple(line_items)
    if formula_mismatch_detected:
        comp = sum(items_tuple, Decimal("0")) + tax_amount - discount_amount
        disc = abs(comp - stated_total) if stated_total is not None else Decimal("0")
        return InvoiceMathCheckResult(
            line_item_amounts=items_tuple,
            tax_amount=tax_amount,
            discount_amount=discount_amount,
            computed_total=comp,
            stated_total=stated_total,
            discrepancy_amount=disc,
            formula_mismatch_detected=True,
            arithmetic_verified=False,
            hold_status=StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
            table_bbox=table_bbox,
        )

    if items_tuple and stated_total is not None:
        computed = sum(items_tuple, Decimal("0")) + tax_amount - discount_amount
        discrepancy = abs(computed - stated_total)
        verified = discrepancy <= rounding_tolerance
        return InvoiceMathCheckResult(
            line_item_amounts=items_tuple,
            tax_amount=tax_amount,
            discount_amount=discount_amount,
            computed_total=computed,
            stated_total=stated_total,
            discrepancy_amount=discrepancy,
            formula_mismatch_detected=False,
            arithmetic_verified=verified,
            hold_status=None if verified else StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
            table_bbox=table_bbox,
        )

    if stated_total is not None and not items_tuple:
        return InvoiceMathCheckResult(
            line_item_amounts=(),
            tax_amount=tax_amount,
            discount_amount=discount_amount,
            computed_total=None,
            stated_total=stated_total,
            discrepancy_amount=Decimal("0"),
            formula_mismatch_detected=False,
            arithmetic_verified=True,
            hold_status=None,
            table_bbox=table_bbox,
        )

    computed_only = sum(items_tuple, Decimal("0")) + tax_amount - discount_amount if items_tuple else None
    return InvoiceMathCheckResult(
        line_item_amounts=items_tuple,
        tax_amount=tax_amount,
        discount_amount=discount_amount,
        computed_total=computed_only,
        stated_total=None,
        discrepancy_amount=Decimal("0"),
        formula_mismatch_detected=False,
        arithmetic_verified=True,
        hold_status=None,
        table_bbox=table_bbox,
    )


def _encode_bounded_png(img: Image.Image, max_bytes: int = MAX_THUMBNAIL_BYTES) -> bytes:
    """Encode a `PIL.Image` into PNG bytes strictly `<= max_bytes` (`0` disk writes)."""
    work = img.convert("RGB")
    for scale in (1.0, 0.8, 0.6, 0.45, 0.3):
        if scale < 1.0:
            new_w = max(80, int(work.width * scale))
            new_h = max(60, int(work.height * scale))
            candidate = work.resize((new_w, new_h))
        else:
            candidate = work

        buf = io.BytesIO()
        candidate.save(buf, format="PNG", optimize=True)
        raw_png = buf.getvalue()
        if len(raw_png) <= max_bytes:
            return raw_png

        # Quantize palette to shrink PNG further if dense scan noise exceeds budget
        quantized = candidate.quantize(colors=64)
        q_buf = io.BytesIO()
        quantized.save(q_buf, format="PNG", optimize=True)
        q_png = q_buf.getvalue()
        if len(q_png) <= max_bytes:
            return q_png

    tiny = work.resize((120, 90)).quantize(colors=16)
    out = io.BytesIO()
    tiny.save(out, format="PNG", optimize=True)
    return out.getvalue()


def _crop_or_render_evidence_png(
    *,
    filename: str,
    raw_image_bytes: bytes | None,
    math_res: InvoiceMathCheckResult,
    ocr_confidence: float,
    alignment_confidence: float,
) -> bytes:
    """Crop `table_bbox` from source image or synthesize visual discrepancy evidence PNG."""
    if raw_image_bytes:
        try:
            with Image.open(io.BytesIO(raw_image_bytes)) as src_img:
                rgb = src_img.convert("RGB")
                w, h = rgb.size
                bbox = math_res.table_bbox
                if bbox is not None and w > 4 and h > 4:
                    x0, y0, x1, y1 = bbox
                    if max(abs(x0), abs(y0), abs(x1), abs(y1)) <= 1.0:
                        px0 = int(max(0.0, min(1.0, x0)) * w)
                        py0 = int(max(0.0, min(1.0, y0)) * h)
                        px1 = int(max(0.0, min(1.0, x1)) * w)
                        py1 = int(max(0.0, min(1.0, y1)) * h)
                    else:
                        px0 = int(max(0, min(w - 1, x0)))
                        py0 = int(max(0, min(h - 1, y0)))
                        px1 = int(max(0, min(w, x1)))
                        py1 = int(max(0, min(h, y1)))
                    if px1 > px0 + 2 and py1 > py0 + 2:
                        cropped = rgb.crop((px0, py0, px1, py1))
                    else:
                        cropped = rgb.copy()
                else:
                    cropped = rgb.copy()

                draw = ImageDraw.Draw(cropped)
                draw.rectangle(
                    [(0, 0), (max(1, cropped.width - 1), max(1, cropped.height - 1))],
                    outline=(220, 38, 38),
                    width=2,
                )
                return _encode_bounded_png(cropped)
        except Exception:
            pass

    canvas = Image.new("RGB", (560, 260), color=(255, 251, 235))
    draw = ImageDraw.Draw(canvas)
    draw.rectangle([(0, 0), (559, 42)], fill=(185, 28, 28))
    status_tag = (
        "AMOUNT_MISMATCH_HOLD"
        if not math_res.arithmetic_verified
        else "LOW_OCR_ALIGNMENT_REVIEW"
    )
    draw.text((14, 13), f"{status_tag} — {filename[:44]}", fill=(255, 255, 255))
    lines = [
        f"Line items count : {len(math_res.line_item_amounts)}",
        f"Tax / Discount   : +{math_res.tax_amount} / -{math_res.discount_amount}",
        f"Computed Total   : {math_res.computed_total}",
        f"Stated Total     : {math_res.stated_total}",
        f"Discrepancy      : {math_res.discrepancy_amount} (formula_tamper={math_res.formula_mismatch_detected})",
        f"OCR / Align Conf : {ocr_confidence:.2f} / {alignment_confidence:.2f}",
    ]
    y_pos = 58
    for ln in lines:
        draw.text((16, y_pos), ln, fill=(30, 41, 59))
        y_pos += 30
    return _encode_bounded_png(canvas)


def _col_letters_to_index(col_str: str) -> int:
    idx = 0
    for ch in col_str.upper():
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _parse_xlsx_bytes(
    raw_bytes: bytes,
    rounding_tolerance: Decimal,
) -> tuple[int, InvoiceMathCheckResult, str]:
    wb_val = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=True)
    wb_fml = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=False)
    try:
        sheet_val = wb_val.active
        sheet_fml = wb_fml.active
        if sheet_val is None or sheet_fml is None:
            return 0, InvoiceMathCheckResult(), "EMPTY_WORKBOOK"

        val_grid = [list(r) for r in sheet_val.iter_rows(values_only=True)]
        fml_grid = [list(r) for r in sheet_fml.iter_rows(values_only=True)]

        formula_mismatch = False
        max_rows = max(len(val_grid), len(fml_grid))
        for r_idx in range(max_rows):
            f_row = fml_grid[r_idx] if r_idx < len(fml_grid) else []
            v_row = val_grid[r_idx] if r_idx < len(val_grid) else []
            for c_idx, f_cell in enumerate(f_row):
                if not isinstance(f_cell, str) or not f_cell.strip().startswith("="):
                    continue
                m = _SUM_FORMULA_RE.match(f_cell.strip())
                if m is None:
                    continue
                c1 = _col_letters_to_index(m.group("col1"))
                c2 = _col_letters_to_index(m.group("col2"))
                r1 = int(m.group("row1")) - 1
                r2 = int(m.group("row2")) - 1
                if c1 != c2 or r2 < r1:
                    continue
                eval_sum = Decimal("0")
                for rr in range(max(0, r1), min(len(val_grid), r2 + 1)):
                    cell_v = val_grid[rr][c1] if c1 < len(val_grid[rr]) else None
                    dec_v = _to_decimal(cell_v)
                    if dec_v is not None:
                        eval_sum += dec_v
                cached_raw = v_row[c_idx] if c_idx < len(v_row) else None
                cached_dec = _to_decimal(cached_raw)
                if cached_dec is None:
                    # Populate unevaluated openpyxl formula cell from deterministic sum
                    while len(v_row) <= c_idx:
                        v_row.append(None)
                    v_row[c_idx] = eval_sum
                elif abs(cached_dec - eval_sum) > Decimal("0.01"):
                    formula_mismatch = True

        line_items: list[Decimal] = []
        tax_total = Decimal("0")
        discount_total = Decimal("0")
        stated_total: Decimal | None = None
        data_row_count = 0

        for row in val_grid:
            non_empty = [cell for cell in row if cell is not None and str(cell).strip() != ""]
            if not non_empty:
                continue
            label_parts = [
                str(cell).strip()
                for cell in row
                if isinstance(cell, str) and _to_decimal(cell) is None
            ]
            label_str = " ".join(label_parts)
            row_kind = _classify_financial_row_label(label_str)
            if row_kind == "HEADER":
                continue

            # Extract rightmost numeric cell in row as row amount
            row_decimals = [_to_decimal(cell) for cell in row]
            numeric_vals = [d for d in row_decimals if d is not None]
            if not numeric_vals:
                continue
            amt = numeric_vals[-1]

            if row_kind == "TOTAL":
                stated_total = amt
            elif row_kind == "SUBTOTAL":
                continue
            elif row_kind == "TAX":
                tax_total += amt
            elif row_kind == "DISCOUNT":
                discount_total += abs(amt)
            else:
                data_row_count += 1
                line_items.append(amt)

        math_res = evaluate_invoice_math(
            line_items=line_items,
            tax_amount=tax_total,
            discount_amount=discount_total,
            stated_total=stated_total,
            formula_mismatch_detected=formula_mismatch,
            rounding_tolerance=rounding_tolerance,
        )
        summary = _format_math_summary("XLSX", data_row_count, math_res)
        return data_row_count, math_res, summary
    finally:
        wb_val.close()
        wb_fml.close()


def _parse_csv_bytes(
    raw_bytes: bytes,
    rounding_tolerance: Decimal,
) -> tuple[int, InvoiceMathCheckResult, str]:
    text = raw_bytes.decode("utf-8", errors="replace")
    delimiter = "\t" if "\t" in text.splitlines()[0] and "," not in text.splitlines()[0] else ","
    reader = csv.reader(io.StringIO(text), delimiter=delimiter)

    line_items: list[Decimal] = []
    tax_total = Decimal("0")
    discount_total = Decimal("0")
    stated_total: Decimal | None = None
    data_rows = 0

    for row in reader:
        cleaned = [c.strip() for c in row if c.strip()]
        if not cleaned:
            continue
        label_str = " ".join(c for c in cleaned if _to_decimal(c) is None)
        kind = _classify_financial_row_label(label_str)
        if kind == "HEADER":
            continue
        nums = [d for d in (_to_decimal(c) for c in cleaned) if d is not None]
        if not nums:
            continue
        amt = nums[-1]
        if kind == "TOTAL":
            stated_total = amt
        elif kind == "SUBTOTAL":
            continue
        elif kind == "TAX":
            tax_total += amt
        elif kind == "DISCOUNT":
            discount_total += abs(amt)
        else:
            data_rows += 1
            line_items.append(amt)

    math_res = evaluate_invoice_math(
        line_items=line_items,
        tax_amount=tax_total,
        discount_amount=discount_total,
        stated_total=stated_total,
        rounding_tolerance=rounding_tolerance,
    )
    return data_rows, math_res, _format_math_summary("CSV", data_rows, math_res)


def _parse_json_bytes(
    raw_bytes: bytes,
    rounding_tolerance: Decimal,
) -> tuple[int, InvoiceMathCheckResult, str]:
    data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    if not isinstance(data, dict):
        return 0, InvoiceMathCheckResult(), "JSON_NON_OBJECT"

    raw_items = data.get("line_items") or data.get("items") or data.get("line_item_amounts") or []
    line_items: list[Decimal] = []
    if isinstance(raw_items, list):
        for item in raw_items:
            if isinstance(item, dict):
                d = _to_decimal(
                    item.get("amount")
                    if "amount" in item
                    else item.get("total", item.get("line_total", item.get("value")))
                )
                if d is not None:
                    line_items.append(d)
            else:
                d2 = _to_decimal(item)
                if d2 is not None:
                    line_items.append(d2)

    tax_dec = _to_decimal(data.get("tax_amount", data.get("tax", data.get("gst", 0)))) or Decimal("0")
    disc_dec = _to_decimal(data.get("discount_amount", data.get("discount", 0))) or Decimal("0")
    stated_dec = _to_decimal(
        data.get("grand_total", data.get("stated_total", data.get("total")))
    )
    math_res = evaluate_invoice_math(
        line_items=line_items,
        tax_amount=tax_dec,
        discount_amount=abs(disc_dec),
        stated_total=stated_dec,
        rounding_tolerance=rounding_tolerance,
    )
    return len(line_items), math_res, _format_math_summary("JSON", len(line_items), math_res)


def _parse_xml_bytes(
    raw_bytes: bytes,
    rounding_tolerance: Decimal,
) -> tuple[int, InvoiceMathCheckResult, str]:
    xml_text = raw_bytes.decode("utf-8", errors="replace")
    upper_head = xml_text[:2048].upper()
    if "<!DOCTYPE" in upper_head or "<!ENTITY" in upper_head:
        raise ValueError("Unsafe XML DTD / XXE construct rejected.")

    root = ET.fromstring(xml_text)
    line_items: list[Decimal] = []
    tax_dec = Decimal("0")
    disc_dec = Decimal("0")
    stated_dec: Decimal | None = None

    for elem in root.iter():
        tag = elem.tag.rsplit("}", 1)[-1].strip().lower()
        val_dec = _to_decimal(elem.text or elem.attrib.get("amount"))
        if val_dec is None:
            continue
        if tag in {"item", "lineitem", "line_item", "amount", "line_amount"}:
            line_items.append(val_dec)
        elif tag in {"tax", "tax_amount", "gst"}:
            tax_dec += val_dec
        elif tag in {"discount", "discount_amount"}:
            disc_dec += abs(val_dec)
        elif tag in {"total", "grand_total", "grandtotal", "stated_total"}:
            stated_dec = val_dec

    math_res = evaluate_invoice_math(
        line_items=line_items,
        tax_amount=tax_dec,
        discount_amount=disc_dec,
        stated_total=stated_dec,
        rounding_tolerance=rounding_tolerance,
    )
    return len(line_items), math_res, _format_math_summary("XML", len(line_items), math_res)


def _parse_text_invoice_lines(
    text: str,
    rounding_tolerance: Decimal,
) -> tuple[int, InvoiceMathCheckResult]:
    line_items: list[Decimal] = []
    tax_total = Decimal("0")
    discount_total = Decimal("0")
    stated_total: Decimal | None = None

    for raw_line in text.splitlines():
        line = " ".join(raw_line.strip().split())
        if not line:
            continue
        m = _TRAILING_AMOUNT_RE.match(line)
        if m is None:
            continue
        label = m.group("label")
        amt = _to_decimal(m.group("amt"))
        if amt is None:
            continue
        kind = _classify_financial_row_label(label)
        if kind == "HEADER" or kind == "SUBTOTAL":
            continue
        if kind == "TOTAL":
            stated_total = amt
        elif kind == "TAX":
            tax_total += amt
        elif kind == "DISCOUNT":
            discount_total += abs(amt)
        else:
            line_items.append(amt)

    math_res = evaluate_invoice_math(
        line_items=line_items,
        tax_amount=tax_total,
        discount_amount=discount_total,
        stated_total=stated_total,
        rounding_tolerance=rounding_tolerance,
    )
    return len(line_items), math_res


def _format_math_summary(fmt_label: str, row_count: int, math_res: InvoiceMathCheckResult) -> str:
    if not math_res.arithmetic_verified:
        return (
            f"AMOUNT_MISMATCH_HOLD [{fmt_label}]: rows={row_count} "
            f"computed={math_res.computed_total} stated={math_res.stated_total} "
            f"discrepancy={math_res.discrepancy_amount} "
            f"formula_mismatch={math_res.formula_mismatch_detected}"
        )
    if math_res.stated_total is not None:
        return (
            f"VERIFIED [{fmt_label}]: rows={row_count} "
            f"computed={math_res.computed_total} stated={math_res.stated_total}"
        )
    return f"PARSED [{fmt_label}]: rows={row_count}"


class AttachmentMathOcrAdapter:
    """Deterministic attachment parser, `Decimal` math verifier & multimodal OCR scanner."""

    def __init__(
        self,
        *,
        llm_gateway: LLMGateway | None = None,
        rounding_tolerance: Decimal = DEFAULT_ROUNDING_TOLERANCE,
        min_align_confidence: float = InvoiceAlignMinConfidence,
        min_ocr_confidence: float = OcrMinConfidence,
    ) -> None:
        self._gateway = llm_gateway
        self._rounding_tolerance = rounding_tolerance
        self._min_align_confidence = min_align_confidence
        self._min_ocr_confidence = min_ocr_confidence
        self._math_reports: dict[str, InvoiceMathCheckResult] = {}

    def _llm_gateway(self) -> LLMGateway:
        return self._gateway if self._gateway is not None else get_platform_llm_gateway()

    def get_last_math_report(self, sha256_hash: str) -> InvoiceMathCheckResult | None:
        return self._math_reports.get(sha256_hash.strip().lower())

    def _is_blocked_attachment(self, filename: str, mime_type: str) -> bool:
        if is_blocked_archive_filename(filename):
            return True
        suffixes = [s.lower() for s in PurePath(filename.strip()).suffixes]
        if any(ext in BLOCKED_CONTAINER_EXTENSIONS for ext in suffixes):
            return True
        return mime_type.strip().lower() in BLOCKED_CONTAINER_MIMES

    async def _run_vision_ocr(
        self,
        image_bytes: bytes,
        filename: str,
        tenant_id: str | None = None,
    ) -> tuple[float, float, int, InvoiceMathCheckResult, str]:
        prompt = (
            "Extract invoice/table data from this document scan. Return strict JSON with keys: "
            "ocr_confidence (float 0..1), alignment_confidence (float 0..1), "
            "table_row_count (int), line_item_amounts (list of numbers/strings), "
            "tax_amount (number/string, default 0), discount_amount (number/string, default 0), "
            "stated_total (number/string or null), table_bbox ([x0, y0, x1, y1] or null), "
            "extracted_summary (str)."
        )
        vision_json = await self._llm_gateway().generate_multimodal(
            task="vision_processing",
            prompt=prompt,
            image_bytes=image_bytes,
            temperature=0.0,
            tenant_id=tenant_id,
            cartridge_id="mail_organizer",
        )
        if not isinstance(vision_json, dict):
            return (
                0.0,
                0.0,
                0,
                InvoiceMathCheckResult(arithmetic_verified=True),
                f"VISION_OCR_UNAVAILABLE: {filename}",
            )

        ocr_conf = max(0.0, min(1.0, float(vision_json.get("ocr_confidence", 0.92))))
        align_conf = max(0.0, min(1.0, float(vision_json.get("alignment_confidence", 0.92))))

        raw_items = vision_json.get("line_item_amounts") or []
        line_items: list[Decimal] = []
        if isinstance(raw_items, list):
            for x in raw_items:
                d = _to_decimal(x)
                if d is not None:
                    line_items.append(d)

        tax_dec = _to_decimal(vision_json.get("tax_amount", 0)) or Decimal("0")
        disc_dec = _to_decimal(vision_json.get("discount_amount", 0)) or Decimal("0")
        stated_dec = _to_decimal(vision_json.get("stated_total"))

        raw_bbox = vision_json.get("table_bbox")
        bbox: tuple[float, float, float, float] | None = None
        if isinstance(raw_bbox, (list, tuple)) and len(raw_bbox) == 4:
            try:
                bbox = (
                    float(raw_bbox[0]),
                    float(raw_bbox[1]),
                    float(raw_bbox[2]),
                    float(raw_bbox[3]),
                )
            except (TypeError, ValueError):
                bbox = None

        row_count = int(vision_json.get("table_row_count") or len(line_items))
        math_res = evaluate_invoice_math(
            line_items=line_items,
            tax_amount=tax_dec,
            discount_amount=abs(disc_dec),
            stated_total=stated_dec,
            rounding_tolerance=self._rounding_tolerance,
            table_bbox=bbox,
        )
        summary_base = str(vision_json.get("extracted_summary") or "").strip()
        math_summary = _format_math_summary("VISION_OCR", row_count, math_res)
        combined_summary = f"{math_summary} | {summary_base}" if summary_base else math_summary
        return ocr_conf, align_conf, row_count, math_res, combined_summary

    async def inspect_and_verify_attachment_async(
        self,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
        *,
        source_kind: AttachmentSourceKind = AttachmentSourceKind.MIME,
        cloud_url: str | None = None,
        tenant_id: str | None = None,
    ) -> AttachmentMetaDto:
        """Async attachment inspection supporting live `LLMGateway.generate_multimodal` OCR."""
        clean_name = filename.strip() or "attachment.bin"
        clean_mime = mime_type.strip().lower() or "application/octet-stream"
        sha_hex = hashlib.sha256(raw_bytes).hexdigest()
        vault_id = f"att-{uuid.uuid5(uuid.NAMESPACE_OID, f'{clean_name}:{sha_hex}')}"

        # 1. Blocked archive / script gate — ZERO parser execution
        if self._is_blocked_attachment(clean_name, clean_mime):
            return AttachmentMetaDto(
                vault_file_id=vault_id,
                sha256_hash=sha_hex,
                source_kind=source_kind,
                filename=clean_name,
                mime_type=clean_mime,
                byte_size=len(raw_bytes),
                cloud_url=cloud_url,
                ocr_confidence=0.0,
                alignment_confidence=0.0,
                arithmetic_verified=False,
                is_password_protected=False,
                is_blocked_extension=True,
                table_row_count=0,
                extracted_summary="BLOCKED_EXTENSION: parser execution skipped.",
                visual_crop_png_bytes=None,
            )

        lower_name = clean_name.lower()
        ocr_conf = 1.0
        align_conf = 1.0
        row_count = 0
        math_res = InvoiceMathCheckResult()
        summary = ""
        source_image_for_crop: bytes | None = None

        # 2. PDF inspection (`pypdf.PdfReader.is_encrypted` + text / embedded scan OCR)
        if clean_mime == "application/pdf" or lower_name.endswith(".pdf"):
            reader = pypdf.PdfReader(io.BytesIO(raw_bytes))
            if reader.is_encrypted:
                return AttachmentMetaDto(
                    vault_file_id=vault_id,
                    sha256_hash=sha_hex,
                    source_kind=source_kind,
                    filename=clean_name,
                    mime_type="application/pdf",
                    byte_size=len(raw_bytes),
                    cloud_url=cloud_url,
                    ocr_confidence=0.0,
                    alignment_confidence=0.0,
                    arithmetic_verified=False,
                    is_password_protected=True,
                    is_blocked_extension=False,
                    table_row_count=0,
                    extracted_summary="PASSWORD_PROTECTED_PDF",
                    visual_crop_png_bytes=None,
                )

            page_texts = [(page.extract_text() or "") for page in reader.pages]
            full_text = "\n".join(page_texts).strip()
            if len(full_text) >= 10:
                row_count, math_res = _parse_text_invoice_lines(
                    full_text, self._rounding_tolerance
                )
                summary = f"{_format_math_summary('PDF', row_count, math_res)} | {full_text[:200]}"
            else:
                # Scanned PDF with no embedded text layer -> extract Page-1 image or thumbnail for OCR
                scan_bytes: bytes | None = None
                if reader.pages:
                    try:
                        imgs = list(reader.pages[0].images)
                        if imgs:
                            scan_bytes = bytes(imgs[0].data)
                    except Exception:
                        scan_bytes = None
                if scan_bytes is None:
                    scan_bytes = self.render_pdf_page1_thumbnail(raw_bytes)
                if scan_bytes is not None:
                    source_image_for_crop = scan_bytes
                    ocr_conf, align_conf, row_count, math_res, summary = await self._run_vision_ocr(
                        scan_bytes, clean_name, tenant_id=tenant_id
                    )
                else:
                    ocr_conf = 0.5
                    align_conf = 0.5
                    summary = "SCANNED_PDF_NO_TEXT"

        # 3. Excel Workbook (`openpyxl` cached values + raw formula cross-check)
        elif lower_name.endswith((".xlsx", ".xlsm")) or "spreadsheetml" in clean_mime:
            row_count, math_res, summary = _parse_xlsx_bytes(raw_bytes, self._rounding_tolerance)

        # 4. CSV / TSV
        elif lower_name.endswith((".csv", ".tsv")) or clean_mime in {"text/csv", "text/tab-separated-values"}:
            row_count, math_res, summary = _parse_csv_bytes(raw_bytes, self._rounding_tolerance)

        # 5. JSON
        elif lower_name.endswith(".json") or clean_mime == "application/json":
            row_count, math_res, summary = _parse_json_bytes(raw_bytes, self._rounding_tolerance)

        # 6. XML
        elif lower_name.endswith(".xml") or clean_mime in {"application/xml", "text/xml"}:
            row_count, math_res, summary = _parse_xml_bytes(raw_bytes, self._rounding_tolerance)

        # 7. Scanned Images (`image/*`) via `LLMGateway.generate_multimodal`
        elif clean_mime.startswith("image/") or lower_name.endswith((".png", ".jpg", ".jpeg", ".webp", ".tiff")):
            source_image_for_crop = raw_bytes
            ocr_conf, align_conf, row_count, math_res, summary = await self._run_vision_ocr(
                raw_bytes, clean_name, tenant_id=tenant_id
            )

        # 8. Plain text fallback
        else:
            txt_fallback = raw_bytes.decode("utf-8", errors="replace").strip()
            row_count, math_res = _parse_text_invoice_lines(txt_fallback, self._rounding_tolerance)
            summary = f"{_format_math_summary('TEXT', row_count, math_res)} | {txt_fallback[:160]}"

        self._math_reports[sha_hex] = math_res

        needs_visual_crop = (not math_res.arithmetic_verified) or (
            min(ocr_conf, align_conf) < max(self._min_align_confidence, self._min_ocr_confidence)
        )
        crop_bytes: bytes | None = None
        if needs_visual_crop:
            crop_bytes = _crop_or_render_evidence_png(
                filename=clean_name,
                raw_image_bytes=source_image_for_crop,
                math_res=math_res,
                ocr_confidence=ocr_conf,
                alignment_confidence=align_conf,
            )

        return AttachmentMetaDto(
            vault_file_id=vault_id,
            sha256_hash=sha_hex,
            source_kind=source_kind,
            filename=clean_name,
            mime_type=clean_mime,
            byte_size=len(raw_bytes),
            cloud_url=cloud_url,
            ocr_confidence=ocr_conf,
            alignment_confidence=align_conf,
            arithmetic_verified=math_res.arithmetic_verified,
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=row_count,
            extracted_summary=summary[:1000],
            visual_crop_png_bytes=crop_bytes,
        )

    def inspect_and_verify_attachment(
        self,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
    ) -> AttachmentMetaDto:
        """Synchronous `DocumentScannerPort` entry point."""
        try:
            asyncio.get_running_loop()
            in_running_loop = True
        except RuntimeError:
            in_running_loop = False

        if not in_running_loop:
            return asyncio.run(
                self.inspect_and_verify_attachment_async(filename, mime_type, raw_bytes)
            )

        # Running inside an active asyncio loop via sync protocol call:
        # execute deterministic parsers synchronously (for live async image OCR, await inspect_and_verify_attachment_async)
        clean_name = filename.strip() or "attachment.bin"
        clean_mime = mime_type.strip().lower() or "application/octet-stream"
        sha_hex = hashlib.sha256(raw_bytes).hexdigest()
        vault_id = f"att-{uuid.uuid5(uuid.NAMESPACE_OID, f'{clean_name}:{sha_hex}')}"

        if self._is_blocked_attachment(clean_name, clean_mime):
            return AttachmentMetaDto(
                vault_file_id=vault_id,
                sha256_hash=sha_hex,
                source_kind=AttachmentSourceKind.MIME,
                filename=clean_name,
                mime_type=clean_mime,
                byte_size=len(raw_bytes),
                cloud_url=None,
                ocr_confidence=0.0,
                alignment_confidence=0.0,
                arithmetic_verified=False,
                is_password_protected=False,
                is_blocked_extension=True,
                table_row_count=0,
                extracted_summary="BLOCKED_EXTENSION: parser execution skipped.",
                visual_crop_png_bytes=None,
            )

        lower_name = clean_name.lower()
        ocr_conf = 1.0
        align_conf = 1.0
        row_count = 0
        math_res = InvoiceMathCheckResult()
        summary = ""
        img_bytes: bytes | None = None

        if clean_mime == "application/pdf" or lower_name.endswith(".pdf"):
            reader = pypdf.PdfReader(io.BytesIO(raw_bytes))
            if reader.is_encrypted:
                return AttachmentMetaDto(
                    vault_file_id=vault_id,
                    sha256_hash=sha_hex,
                    source_kind=AttachmentSourceKind.MIME,
                    filename=clean_name,
                    mime_type="application/pdf",
                    byte_size=len(raw_bytes),
                    cloud_url=None,
                    ocr_confidence=0.0,
                    alignment_confidence=0.0,
                    arithmetic_verified=False,
                    is_password_protected=True,
                    is_blocked_extension=False,
                    table_row_count=0,
                    extracted_summary="PASSWORD_PROTECTED_PDF",
                )
            full_text = "\n".join((p.extract_text() or "") for p in reader.pages).strip()
            row_count, math_res = _parse_text_invoice_lines(full_text, self._rounding_tolerance)
            summary = f"{_format_math_summary('PDF', row_count, math_res)} | {full_text[:200]}"
        elif lower_name.endswith((".xlsx", ".xlsm")) or "spreadsheetml" in clean_mime:
            row_count, math_res, summary = _parse_xlsx_bytes(raw_bytes, self._rounding_tolerance)
        elif lower_name.endswith((".csv", ".tsv")) or clean_mime in {"text/csv", "text/tab-separated-values"}:
            row_count, math_res, summary = _parse_csv_bytes(raw_bytes, self._rounding_tolerance)
        elif lower_name.endswith(".json") or clean_mime == "application/json":
            row_count, math_res, summary = _parse_json_bytes(raw_bytes, self._rounding_tolerance)
        elif lower_name.endswith(".xml") or clean_mime in {"application/xml", "text/xml"}:
            row_count, math_res, summary = _parse_xml_bytes(raw_bytes, self._rounding_tolerance)
        elif clean_mime.startswith("image/") or lower_name.endswith((".png", ".jpg", ".jpeg", ".webp")):
            img_bytes = raw_bytes
            ocr_conf = 0.0
            align_conf = 0.0
            summary = "SYNC_LOOP_DEFERRED_VISION_OCR"
        else:
            txt = raw_bytes.decode("utf-8", errors="replace").strip()
            row_count, math_res = _parse_text_invoice_lines(txt, self._rounding_tolerance)
            summary = f"{_format_math_summary('TEXT', row_count, math_res)} | {txt[:160]}"

        self._math_reports[sha_hex] = math_res
        needs_crop = (not math_res.arithmetic_verified) or (
            min(ocr_conf, align_conf) < max(self._min_align_confidence, self._min_ocr_confidence)
        )
        crop = (
            _crop_or_render_evidence_png(
                filename=clean_name,
                raw_image_bytes=img_bytes,
                math_res=math_res,
                ocr_confidence=ocr_conf,
                alignment_confidence=align_conf,
            )
            if needs_crop
            else None
        )
        return AttachmentMetaDto(
            vault_file_id=vault_id,
            sha256_hash=sha_hex,
            source_kind=AttachmentSourceKind.MIME,
            filename=clean_name,
            mime_type=clean_mime,
            byte_size=len(raw_bytes),
            cloud_url=None,
            ocr_confidence=ocr_conf,
            alignment_confidence=align_conf,
            arithmetic_verified=math_res.arithmetic_verified,
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=row_count,
            extracted_summary=summary[:1000],
            visual_crop_png_bytes=crop,
        )

    def render_pdf_page1_thumbnail(self, raw_bytes: bytes) -> bytes | None:
        """Render bounded Page-1 PDF preview PNG (`<= 128 KB`, `None` if invalid/encrypted)."""
        if not raw_bytes:
            return None
        try:
            reader = pypdf.PdfReader(io.BytesIO(raw_bytes))
            if reader.is_encrypted or len(reader.pages) == 0:
                return None
            page1 = reader.pages[0]
        except Exception:
            return None

        # Prefer embedded raster scan image on Page 1 if available
        try:
            embedded_imgs = list(page1.images)
            if embedded_imgs:
                with Image.open(io.BytesIO(bytes(embedded_imgs[0].data))) as emb:
                    preview = emb.convert("RGB")
                    preview.thumbnail((600, 800))
                    return _encode_bounded_png(preview, max_bytes=MAX_THUMBNAIL_BYTES)
        except Exception:
            pass

        # Render crisp Page-1 text preview card via Pillow
        try:
            text_p1 = (page1.extract_text() or "").strip()
            canvas = Image.new("RGB", (480, 640), color=(255, 255, 255))
            draw = ImageDraw.Draw(canvas)
            draw.rectangle([(0, 0), (479, 639)], outline=(203, 213, 225), width=2)
            draw.rectangle([(0, 0), (479, 36)], fill=(241, 245, 249))
            draw.text((14, 11), f"PDF Page 1 Preview ({len(reader.pages)}p)", fill=(15, 23, 42))

            y_cursor = 52
            for raw_ln in (text_p1.splitlines() or ["[Blank / Vector PDF Page 1]"])[:26]:
                draw.text((16, y_cursor), raw_ln[:64], fill=(51, 65, 85))
                y_cursor += 21
            return _encode_bounded_png(canvas, max_bytes=MAX_THUMBNAIL_BYTES)
        except Exception:
            return None


DocumentMathOcrScanner = AttachmentMathOcrAdapter

__all__ = [
    "MAX_THUMBNAIL_BYTES",
    "DEFAULT_ROUNDING_TOLERANCE",
    "DocumentScannerPort",
    "InvoiceMathCheckResult",
    "AttachmentMathOcrAdapter",
    "DocumentMathOcrScanner",
    "evaluate_invoice_math",
]
