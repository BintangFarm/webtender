"""Streaming ETL pipeline for OpenTender datasets (CSV, CSV.GZ, ZIP, TAR.GZ)."""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import shutil
import tarfile
import tempfile
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd

from app.core.config import settings
from app.core.database import DatabaseManager, db_manager
from app.core.security import detect_archive_format
from app.services.normalization import (
    clean_text,
    normalize_buyer,
    normalize_category,
    normalize_currency,
    normalize_status,
    normalize_supplier,
    parse_date_safe,
    parse_decimal_safe,
)
from app.services.quality_anomaly import (
    compute_and_store_quality_report,
    run_statistical_anomaly_detection,
)

try:
    import polars as pl  # type: ignore

    HAS_POLARS = True
except ImportError:
    pl = None
    HAS_POLARS = False

try:
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    HAS_PYARROW = True
except ImportError:
    pa = None
    pq = None
    HAS_PYARROW = False

_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="opentender-etl")

# Canonical field -> candidate column names (case-insensitive)
FIELD_CANDIDATES: Dict[str, List[str]] = {
    "ocid": ["ocid", "open_contracting_id", "contract_id", "tender_ocid"],
    "tender_id": ["tender_id", "tender.id", "id_tender", "kode_rup", "kode_tender", "id"],
    "title": [
        "tender_title",
        "tender.title",
        "title",
        "nama_paket",
        "paket",
        "tender_name",
        "description",
    ],
    "buyer_name": [
        "buyer_name",
        "buyer.name",
        "buyer",
        "nama_satker",
        "satker",
        "nama_klpd",
        "klpd",
        "instansi",
        "procuring_entity",
    ],
    "buyer_id": ["buyer_id", "buyer.id", "kode_satker", "id_satker"],
    "supplier_name": [
        "supplier_name",
        "suppliers.name",
        "supplier",
        "nama_pemenang",
        "pemenang",
        "vendor_name",
        "penyedia",
    ],
    "supplier_id": ["supplier_id", "suppliers.id", "npwp", "kode_penyedia"],
    "award_id": ["award_id", "awards.id", "id_award", "kode_award"],
    "award_value": [
        "award_value",
        "awards.value.amount",
        "award_amount",
        "nilai_kontrak",
        "nilai_penawaran",
        "harga_terkoreksi",
        "amount",
    ],
    "estimated_value": [
        "estimated_value",
        "tender.value.amount",
        "tender_value",
        "hps",
        "nilai_hps",
        "estimated_amount",
    ],
    "budget_amount": ["budget_amount", "budget", "pagu", "nilai_pagu", "tender.budget.amount"],
    "currency": ["currency", "tender.value.currency", "awards.value.currency", "mata_uang"],
    "status": ["status", "tender_status", "tender.status", "status_tender"],
    "category": [
        "category",
        "procurement_category",
        "mainprocurementcategory",
        "tender.mainprocurementcategory",
        "jenis_pengadaan",
    ],
    "publication_date": [
        "publication_date",
        "published_date",
        "tender_date",
        "date",
        "tanggal_buat",
        "tgl_pembuatan",
    ],
    "award_date": ["award_date", "awards.date", "tanggal_penetapan", "tgl_kontrak"],
    "procurement_method": [
        "procurement_method",
        "tender.procurementmethod",
        "metode_pengadaan",
        "method",
    ],
}


def detect_column_mapping(columns: List[str]) -> Dict[str, Optional[str]]:
    """Auto-detect OpenTender/OCDS columns from actual CSV header without hardcoding assumptions."""
    lower_map = {col.strip().lower(): col for col in columns}
    mapping: Dict[str, Optional[str]] = {}
    for canonical, candidates in FIELD_CANDIDATES.items():
        matched: Optional[str] = None
        for cand in candidates:
            if cand in lower_map:
                matched = lower_map[cand]
                break
        if matched is None:
            for col in columns:
                col_l = col.strip().lower()
                if any(cand in col_l for cand in candidates[:3]):
                    matched = col
                    break
        mapping[canonical] = matched
    return mapping


def _safe_extract_archive(file_path: Path, fmt: str, work_dir: Path) -> List[Path]:
    """Extract CSV files safely from supported archives preventing path traversal."""
    csv_files: List[Path] = []
    if fmt == "csv":
        return [file_path]

    if fmt == "csv.gz":
        out_path = work_dir / (file_path.stem if file_path.stem.endswith(".csv") else f"{file_path.stem}.csv")
        with gzip.open(file_path, "rb") as src, open(out_path, "wb") as dst:
            shutil.copyfileobj(src, dst)
        return [out_path]

    if fmt == "zip":
        with zipfile.ZipFile(file_path, "r") as zf:
            for info in zf.infolist():
                if info.is_dir():
                    continue
                target = (work_dir / Path(info.filename).name).resolve()
                if not str(target).startswith(str(work_dir.resolve())):
                    raise ValueError(f"Unsafe zip entry detected: {info.filename}")
                if info.filename.lower().endswith(".csv"):
                    with zf.open(info, "r") as src, open(target, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                    csv_files.append(target)
                elif info.filename.lower().endswith(".csv.gz") or info.filename.lower().endswith(".gz"):
                    gz_tmp = target
                    with zf.open(info, "r") as src, open(gz_tmp, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                    csv_files.extend(_safe_extract_archive(gz_tmp, "csv.gz", work_dir))
        if not csv_files:
            raise ValueError("No CSV files found inside ZIP archive.")
        return csv_files

    if fmt == "tar.gz":
        with tarfile.open(file_path, "r:gz") as tf:
            for member in tf.getmembers():
                if not member.isfile():
                    continue
                target = (work_dir / Path(member.name).name).resolve()
                if not str(target).startswith(str(work_dir.resolve())):
                    raise ValueError(f"Unsafe tar entry detected: {member.name}")
                if member.name.lower().endswith(".csv"):
                    f_obj = tf.extractfile(member)
                    if f_obj:
                        with f_obj, open(target, "wb") as dst:
                            shutil.copyfileobj(f_obj, dst)
                        csv_files.append(target)
        if not csv_files:
            raise ValueError("No CSV files found inside TAR.GZ archive.")
        return csv_files

    raise ValueError(f"Unsupported archive format: {fmt}")


def inspect_dataset_preview(
    file_path: Path,
    preview_rows: int = 20
) -> Dict[str, Any]:
    """Read a small CSV sample without extracting every TAR.GZ member."""

    fmt = detect_archive_format(file_path.name)
    archive_csv_files: List[str] = []

    if fmt == "tar.gz":
        df = None

        # Read only the first CSV directly from the TAR.GZ archive.
        # Do not extract every CSV to temporary storage.
        with tarfile.open(file_path, mode="r:gz") as tf:
            for member in tf:
                if not member.isfile():
                    continue

                if not member.name.lower().endswith(".csv"):
                    continue

                csv_stream = tf.extractfile(member)

                if csv_stream is None:
                    continue

                with csv_stream:
                    df = pd.read_csv(
                        csv_stream,
                        nrows=preview_rows,
                        dtype=str,
                        keep_default_na=False,
                    )

                archive_csv_files.append(Path(member.name).name)
                break

        if df is None:
            raise ValueError(
                "No readable CSV file found inside TAR.GZ archive."
            )

    else:
        with tempfile.TemporaryDirectory(
            prefix="ot_preview_"
        ) as tmpdir:

            csv_paths = _safe_extract_archive(
                file_path,
                fmt,
                Path(tmpdir)
            )

            if not csv_paths:
                raise ValueError("No CSV files found in archive.")

            archive_csv_files = [p.name for p in csv_paths]

            df = pd.read_csv(
                csv_paths[0],
                nrows=preview_rows,
                dtype=str,
                keep_default_na=False,
            )

    columns = list(df.columns)
    mapping = detect_column_mapping(columns)

    inferred_types = {}

    for col in columns:
        sample_vals = [
            v for v in df[col].tolist()
            if clean_text(v)
        ]

        if not sample_vals:
            inferred_types[col] = "empty/string"

        elif all(
            parse_decimal_safe(v)[1]
            and parse_decimal_safe(v)[0] is not None
            for v in sample_vals[:5]
        ):
            inferred_types[col] = "numeric"

        elif all(
            parse_date_safe(v)[2]
            and parse_date_safe(v)[0] is not None
            for v in sample_vals[:5]
        ):
            inferred_types[col] = "date"

        else:
            inferred_types[col] = "string"

    return {
        "filename": file_path.name,
        "file_format": fmt,
        "archive_csv_files": archive_csv_files,
        "columns": columns,
        "inferred_types": inferred_types,
        "suggested_mapping": mapping,
        "sample_rows": df.to_dict(orient="records"),
        "engine_note": (
            "Polars" if HAS_POLARS
            else "Pandas chunked reader (Polars optional)"
        ),
    }


def _iter_csv_chunks(
    csv_path: Path,
    chunk_size: int
) -> Iterable[pd.DataFrame]:
    """Stream CSV in bounded-memory chunks using Pandas."""

    for chunk in pd.read_csv(
        csv_path,
        chunksize=chunk_size,
        dtype=str,
        keep_default_na=False,
        on_bad_lines="skip",
    ):
        yield chunk

def _update_job(
    db_mgr: DatabaseManager,
    job_uuid: str,
    **fields: Any,
) -> None:
    if not fields:
        return
    cols = ", ".join(f"{k} = ?" for k in fields.keys())
    vals = list(fields.values()) + [job_uuid]
    with db_mgr.transaction() as db:
        db.execute(f"UPDATE import_jobs SET {cols} WHERE job_uuid = ?", vals)


def create_import_job(
    db_mgr: DatabaseManager,
    filename: str,
    file_size_bytes: int,
    file_format: str,
    detected_columns: List[str],
    column_mapping: Dict[str, Optional[str]],
) -> Dict[str, Any]:
    job_uuid = str(uuid.uuid4())
    with db_mgr.transaction() as db:
        db.execute(
            """
            INSERT INTO import_jobs (
                job_uuid, filename, file_format, file_size_bytes,
                status, progress_pct, stage, detected_columns, column_mapping,
                started_at
            ) VALUES (?, ?, ?, ?, 'queued', 0, 'queued', ?, ?, CURRENT_TIMESTAMP)
            """,
            (
                job_uuid,
                filename,
                file_format,
                file_size_bytes,
                json.dumps(detected_columns),
                json.dumps(column_mapping),
            ),
        )
        row = db.fetchone("SELECT * FROM import_jobs WHERE job_uuid = ?", (job_uuid,))
    return row or {"job_uuid": job_uuid}


def run_etl_pipeline(
    job_uuid: str,
    file_path: Path,
    column_mapping: Optional[Dict[str, Optional[str]]] = None,
    db_mgr: Optional[DatabaseManager] = None,
) -> Dict[str, Any]:
    """
    Execute full staged ETL pipeline:
    RAW -> SCHEMA INSPECTION -> VALIDATION -> CLEANING -> NORMALIZATION ->
    TRANSFORMATION -> PARQUET STORAGE -> DB BULK IMPORT -> QUALITY & ANOMALY AGGREGATION.
    """
    mgr = db_mgr or db_manager
    fmt = detect_archive_format(file_path.name)

    with mgr.connection() as db:
        job_row = db.fetchone("SELECT id, column_mapping FROM import_jobs WHERE job_uuid = ?", (job_uuid,))
    if not job_row:
        raise ValueError(f"Import job {job_uuid} not found")
    job_id = int(job_row["id"])
    if column_mapping is None and job_row.get("column_mapping"):
        column_mapping = json.loads(job_row["column_mapping"])

    stats: Dict[str, Any] = {
        "total_rows": 0,
        "valid_rows": 0,
        "invalid_rows": 0,
        "duplicate_rows": 0,
        "missing_cells": 0,
        "total_checked_cells": 0,
        "missing_by_field": {
            "title": 0,
            "buyer_name": 0,
            "supplier_name": 0,
            "category": 0,
            "publication_date": 0,
            "estimated_value": 0,
            "award_value": 0,
        },
        "invalid_dates": 0,
        "invalid_numeric": 0,
        "inconsistent_categories": 0,
        "empty_buyer": 0,
        "empty_supplier": 0,
        "invalid_currency": 0,
        "duplicate_identifiers": 0,
        "broken_relationships": 0,
        "inserted_tenders": 0,
        "inserted_awards": 0,
    }
    error_messages: List[str] = []
    parquet_target = settings.processed_dir / f"{job_uuid}.parquet"
    fallback_processed = settings.processed_dir / f"{job_uuid}.csv.gz"
    parquet_writer = None
    parquet_schema = None
    gz_out = None   
    gz_csv_writer = None

    try:
        _update_job(mgr, job_uuid, status="inspecting", stage="schema_inspection", progress_pct=10)

        with tempfile.TemporaryDirectory(prefix="ot_etl_") as tmpdir:
            csv_paths = _safe_extract_archive(file_path, fmt, Path(tmpdir))

            # Pre-load category & existing caches cleanly
            with mgr.connection() as db:
                cat_rows = db.fetchall("SELECT id, code FROM procurement_categories")
                cat_id_map = {r["code"]: int(r["id"]) for r in cat_rows}
                buyer_cache = {
                    r["buyer_key"]: int(r["id"])
                    for r in db.fetchall("SELECT id, buyer_key FROM buyers")
                }
                supplier_cache = {
                    r["supplier_key"]: int(r["id"])
                    for r in db.fetchall("SELECT id, supplier_key FROM suppliers")
                }

            seen_ocids_in_job: set[str] = set()
            seen_awards_in_job: set[str] = set()

            _update_job(mgr, job_uuid, status="processing", stage="validation_cleaning_normalization", progress_pct=25)

            for csv_path in csv_paths:
                for chunk_idx, df in enumerate(_iter_csv_chunks(csv_path, settings.etl_chunk_size)):
                    if df.empty:
                        continue
                    active_map = column_mapping or detect_column_mapping(list(df.columns))

                    def get_col(row_dict: Dict[str, Any], key: str) -> str:
                        col_name = active_map.get(key)
                        if not col_name:
                            return ""
                        return clean_text(row_dict.get(col_name, ""))

                    cleaned_records: List[Dict[str, Any]] = []
                    new_buyers: List[Tuple[str, Optional[str], str, str]] = []
                    new_suppliers: List[Tuple[str, Optional[str], str, str, str]] = []

                    # Pass 1: Normalize & validate rows in chunk
                    records = df.to_dict(orient="records")
                    for idx_in_chunk, raw_row in enumerate(records):
                        stats["total_rows"] += 1
                        row_flags: List[str] = []

                        ocid = get_col(raw_row, "ocid")
                        tender_id = get_col(raw_row, "tender_id")
                        if not ocid:
                            if tender_id:
                                ocid = f"ocds-id-{tender_id}"
                                row_flags.append("generated_ocid_from_tender_id")
                            else:
                                ocid = f"ocds-missing-{job_uuid[:8]}-{stats['total_rows']}"
                                row_flags.append("missing_ocid")

                        title = get_col(raw_row, "title")
                        if not title:
                            title = "(Untitled Tender)"
                            stats["missing_by_field"]["title"] += 1
                            stats["missing_cells"] += 1
                            row_flags.append("missing_title")

                        buyer_raw = get_col(raw_row, "buyer_name")
                        buyer_ext = get_col(raw_row, "buyer_id")
                        if not buyer_raw:
                            stats["empty_buyer"] += 1
                            stats["missing_by_field"]["buyer_name"] += 1
                            stats["missing_cells"] += 1
                            row_flags.append("empty_buyer")
                        b_key, b_norm = normalize_buyer(buyer_raw, buyer_ext)
                        if b_key != "UNKNOWN_BUYER" and b_key not in buyer_cache:
                            buyer_cache[b_key] = -1  # placeholder before insert
                            new_buyers.append((b_key, buyer_ext or None, buyer_raw or b_norm, b_norm))

                        supplier_raw = get_col(raw_row, "supplier_name")
                        supplier_ext = get_col(raw_row, "supplier_id")
                        if not supplier_raw:
                            stats["empty_supplier"] += 1
                            stats["missing_by_field"]["supplier_name"] += 1
                            stats["missing_cells"] += 1
                        s_key, s_norm, s_legal = normalize_supplier(supplier_raw, supplier_ext)
                        if s_key != "UNKNOWN_SUPPLIER" and s_key not in supplier_cache:
                            supplier_cache[s_key] = -1
                            new_suppliers.append(
                                (s_key, supplier_ext or None, supplier_raw or s_norm, s_norm, s_legal)
                            )

                        cat_raw = get_col(raw_row, "category")
                        cat_code, cat_known = normalize_category(cat_raw)
                        if not cat_raw:
                            stats["missing_by_field"]["category"] += 1
                            stats["missing_cells"] += 1
                        elif not cat_known:
                            stats["inconsistent_categories"] += 1
                            row_flags.append("inconsistent_category")

                        status_val = normalize_status(get_col(raw_row, "status"))
                        method_val = get_col(raw_row, "procurement_method") or None

                        pub_raw = get_col(raw_row, "publication_date")
                        if not pub_raw:
                            stats["missing_by_field"]["publication_date"] += 1
                            stats["missing_cells"] += 1
                        pub_date, pub_year, pub_ok = parse_date_safe(pub_raw)
                        if not pub_ok:
                            stats["invalid_dates"] += 1
                            row_flags.append("invalid_publication_date")

                        awd_date_raw = get_col(raw_row, "award_date")
                        awd_date, awd_year, awd_date_ok = parse_date_safe(awd_date_raw)
                        if not awd_date_ok:
                            stats["invalid_dates"] += 1
                            row_flags.append("invalid_award_date")

                        est_raw = get_col(raw_row, "estimated_value")
                        if not est_raw:
                            stats["missing_by_field"]["estimated_value"] += 1
                            stats["missing_cells"] += 1
                        est_dec, est_ok = parse_decimal_safe(est_raw)
                        if not est_ok:
                            stats["invalid_numeric"] += 1
                            row_flags.append("invalid_estimated_value")

                        bgt_dec, bgt_ok = parse_decimal_safe(get_col(raw_row, "budget_amount"))
                        if not bgt_ok:
                            stats["invalid_numeric"] += 1
                            row_flags.append("invalid_budget_amount")

                        awd_val_raw = get_col(raw_row, "award_value")
                        if not awd_val_raw:
                            stats["missing_by_field"]["award_value"] += 1
                            stats["missing_cells"] += 1
                        awd_dec, awd_ok = parse_decimal_safe(awd_val_raw)
                        if not awd_ok:
                            stats["invalid_numeric"] += 1
                            row_flags.append("invalid_award_value")

                        curr_code, curr_ok = normalize_currency(get_col(raw_row, "currency"))
                        if not curr_ok:
                            stats["invalid_currency"] += 1
                            row_flags.append("invalid_currency")

                        stats["total_checked_cells"] += 7

                        award_id_val = get_col(raw_row, "award_id")
                        has_award = bool(award_id_val or awd_dec is not None or supplier_raw)
                        award_uid = ""
                        if has_award:
                            if award_id_val:
                                award_uid = f"{ocid}::AWD::{award_id_val}"
                            else:
                                sig = f"{ocid}|{awd_date or ''}|{awd_dec or ''}|{title}"
                                award_uid = f"{ocid}::AWD::{hashlib.sha1(sig.encode()).hexdigest()[:12]}"

                        # Track duplicates carefully without deleting rows silently
                        is_dup_row = False
                        if has_award and award_uid in seen_awards_in_job and not supplier_raw:
                            is_dup_row = True
                        elif not has_award and ocid in seen_ocids_in_job:
                            is_dup_row = True
                        if is_dup_row:
                            stats["duplicate_rows"] += 1
                            stats["duplicate_identifiers"] += 1
                            row_flags.append("duplicate_record")

                        seen_ocids_in_job.add(ocid)
                        if award_uid:
                            seen_awards_in_job.add(award_uid)

                        is_valid = len(
                            [
                                f
                                for f in row_flags
                                if f
                                in {
                                    "missing_ocid",
                                    "missing_title",
                                    "invalid_publication_date",
                                    "invalid_award_date",
                                    "invalid_estimated_value",
                                    "invalid_budget_amount",
                                    "invalid_award_value",
                                    "invalid_currency",
                                    "empty_buyer",
                                }
                            ]
                        ) == 0

                        if is_valid:
                            stats["valid_rows"] += 1
                        else:
                            stats["invalid_rows"] += 1

                        cleaned_records.append(
                            {
                                "ocid": ocid,
                                "tender_id": tender_id or None,
                                "title": title,
                                "buyer_key": b_key,
                                "category_id": cat_id_map.get(cat_code, cat_id_map["unspecified"]),
                                "status": status_val,
                                "procurement_method": method_val,
                                "publication_date": pub_date,
                                "fiscal_year": pub_year or awd_year,
                                "estimated_value": float(est_dec) if est_dec is not None else None,
                                "budget_amount": float(bgt_dec) if bgt_dec is not None else None,
                                "currency": curr_code,
                                "is_valid": 1 if is_valid else 0,
                                "quality_flags": json.dumps(row_flags) if row_flags else None,
                                "has_award": has_award,
                                "award_uid": award_uid,
                                "award_id": award_id_val or None,
                                "award_date": awd_date or pub_date,
                                "award_fiscal_year": awd_year or pub_year,
                                "award_value": float(awd_dec) if awd_dec is not None else None,
                                "supplier_key": s_key,
                            }
                        )

                    # Write Parquet (when pyarrow available) or gzipped normalized CSV
                                        # Write Parquet (when pyarrow available) or gzipped normalized CSV
                    clean_df = pd.DataFrame(cleaned_records)

                    if HAS_PYARROW and pa is not None and pq is not None:

                        # Normalize string columns across all chunks
                        string_columns = [
                            "ocid",
                            "tender_id",
                            "title",
                            "buyer_key",
                            "status",
                            "procurement_method",
                            "publication_date",
                            "currency",
                            "quality_flags",
                            "award_uid",
                            "award_id",
                            "award_date",
                            "supplier_key",
                        ]

                        for col in string_columns:
                            if col in clean_df.columns:
                                clean_df[col] = clean_df[col].astype("string")

                        # Normalize nullable integer columns
                        integer_columns = [
                            "category_id",
                            "fiscal_year",
                            "is_valid",
                            "award_fiscal_year",
                        ]

                        for col in integer_columns:
                            if col in clean_df.columns:
                                clean_df[col] = (
                                    pd.to_numeric(
                                        clean_df[col],
                                        errors="coerce"
                                    ).astype("Int64")
                                )

                        # Normalize floating-point columns
                        float_columns = [
                            "estimated_value",
                            "budget_amount",
                            "award_value",
                        ]

                        for col in float_columns:
                            if col in clean_df.columns:
                                clean_df[col] = (
                                    pd.to_numeric(
                                        clean_df[col],
                                        errors="coerce"
                                    ).astype("float64")
                                )

                        # Normalize boolean column
                        if "has_award" in clean_df.columns:
                            clean_df["has_award"] = (
                                clean_df["has_award"]
                                .fillna(False)
                                .astype(bool)
                            )

                        # Create the Parquet schema from the first chunk
                        if parquet_schema is None:

                            table = pa.Table.from_pandas(
                                clean_df,
                                preserve_index=False
                            )

                            parquet_schema = table.schema

                            parquet_writer = pq.ParquetWriter(
                                str(parquet_target),
                                parquet_schema
                            )

                        else:

                            # Force every subsequent chunk to use
                            # exactly the same Parquet schema
                            table = pa.Table.from_pandas(
                                clean_df,
                                schema=parquet_schema,
                                preserve_index=False
                            )

                        parquet_writer.write_table(table)

                    else:

                        if gz_out is None:
                            gz_out = gzip.open(
                                fallback_processed,
                                "wt",
                                encoding="utf-8",
                                newline=""
                            )

                            gz_csv_writer = csv.DictWriter(
                                gz_out,
                                fieldnames=list(clean_df.columns)
                            )

                            gz_csv_writer.writeheader()

                        gz_csv_writer.writerows(cleaned_records)
                    # Transactional staging + upsert into target tables
                    _update_job(mgr, job_uuid, stage="bulk_loading", progress_pct=65)
                    with mgr.transaction() as db:
                        if new_buyers:
                            if mgr.engine == "postgresql":
                                db.executemany(
                                    """
                                    INSERT INTO buyers (buyer_key, external_id, name, normalized_name)
                                    VALUES (?, ?, ?, ?)
                                    ON CONFLICT (buyer_key) DO NOTHING
                                    """,
                                    new_buyers,
                                )
                            else:
                                db.executemany(
                                    """
                                    INSERT OR IGNORE INTO buyers (buyer_key, external_id, name, normalized_name)
                                    VALUES (?, ?, ?, ?)
                                    """,
                                    new_buyers,
                                )
                            for r in db.fetchall("SELECT id, buyer_key FROM buyers"):
                                buyer_cache[r["buyer_key"]] = int(r["id"])

                        if new_suppliers:
                            if mgr.engine == "postgresql":
                                db.executemany(
                                    """
                                    INSERT INTO suppliers (supplier_key, external_id, name, normalized_name, legal_form)
                                    VALUES (?, ?, ?, ?, ?)
                                    ON CONFLICT (supplier_key) DO NOTHING
                                    """,
                                    new_suppliers,
                                )
                            else:
                                db.executemany(
                                    """
                                    INSERT OR IGNORE INTO suppliers (supplier_key, external_id, name, normalized_name, legal_form)
                                    VALUES (?, ?, ?, ?, ?)
                                    """,
                                    new_suppliers,
                                )
                            for r in db.fetchall("SELECT id, supplier_key FROM suppliers"):
                                supplier_cache[r["supplier_key"]] = int(r["id"])

                        # Deduplicate tenders within chunk by ocid
                        tender_rows_map: Dict[str, tuple] = {}
                        for rec in cleaned_records:
                            if rec["ocid"] not in tender_rows_map:
                                b_id = buyer_cache.get(rec["buyer_key"])
                                if b_id is not None and b_id < 0:
                                    b_id = None
                                tender_rows_map[rec["ocid"]] = (
                                    rec["ocid"],
                                    rec["tender_id"],
                                    rec["title"],
                                    b_id,
                                    rec["category_id"],
                                    rec["status"],
                                    rec["procurement_method"],
                                    rec["publication_date"],
                                    rec["fiscal_year"],
                                    rec["estimated_value"],
                                    rec["budget_amount"],
                                    rec["currency"],
                                    job_id,
                                    bool(rec["is_valid"]) if mgr.engine == "postgresql" else rec["is_valid"],
                                    rec["quality_flags"],
                                )

                        tender_vals = list(tender_rows_map.values())
                        if tender_vals:
                            if mgr.engine == "postgresql":
                                db.executemany(
                                    """
                                    INSERT INTO tenders (
                                        ocid, tender_id, title, buyer_id, category_id, status,
                                        procurement_method, publication_date, fiscal_year,
                                        estimated_value, budget_amount, currency,
                                        source_import_id, is_valid, quality_flags
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    ON CONFLICT (ocid) DO NOTHING
                                    """,
                                    tender_vals,
                                )
                            else:
                                db.executemany(
                                    """
                                    INSERT OR IGNORE INTO tenders (
                                        ocid, tender_id, title, buyer_id, category_id, status,
                                        procurement_method, publication_date, fiscal_year,
                                        estimated_value, budget_amount, currency,
                                        source_import_id, is_valid, quality_flags
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    tender_vals,
                                )
                            stats["inserted_tenders"] += len(tender_vals)

                        # Fetch tender IDs for ocids in this chunk
                        chunk_ocids = list(tender_rows_map.keys())
                        tender_pk_map: Dict[str, int] = {}
                        for i in range(0, len(chunk_ocids), 500):
                            sub = chunk_ocids[i : i + 500]
                            ph = ", ".join("?" for _ in sub)
                            for tr in db.fetchall(f"SELECT id, ocid FROM tenders WHERE ocid IN ({ph})", sub):
                                tender_pk_map[tr["ocid"]] = int(tr["id"])

                        # Deduplicate awards within chunk by award_uid
                        award_rows_map: Dict[str, tuple] = {}
                        award_supplier_pairs: set[Tuple[str, int]] = set()
                        for rec in cleaned_records:
                            if not rec["has_award"]:
                                continue
                            t_pk = tender_pk_map.get(rec["ocid"])
                            if t_pk is None:
                                stats["broken_relationships"] += 1
                                continue
                            auid = rec["award_uid"]
                            if auid not in award_rows_map:
                                award_rows_map[auid] = (
                                    auid,
                                    rec["award_id"],
                                    t_pk,
                                    rec["title"],
                                    rec["status"],
                                    rec["award_date"],
                                    rec["award_fiscal_year"],
                                    rec["award_value"],
                                    rec["currency"],
                                    job_id,
                                    bool(rec["is_valid"]) if mgr.engine == "postgresql" else rec["is_valid"],
                                    rec["quality_flags"],
                                )
                            s_id = supplier_cache.get(rec["supplier_key"])
                            if s_id is not None and s_id > 0:
                                award_supplier_pairs.add((auid, s_id))

                        award_vals = list(award_rows_map.values())
                        if award_vals:
                            if mgr.engine == "postgresql":
                                db.executemany(
                                    """
                                    INSERT INTO awards (
                                        award_uid, award_id, tender_pk, title, status,
                                        award_date, fiscal_year, award_value, currency,
                                        source_import_id, is_valid, quality_flags
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    ON CONFLICT (award_uid) DO NOTHING
                                    """,
                                    award_vals,
                                )
                            else:
                                db.executemany(
                                    """
                                    INSERT OR IGNORE INTO awards (
                                        award_uid, award_id, tender_pk, title, status,
                                        award_date, fiscal_year, award_value, currency,
                                        source_import_id, is_valid, quality_flags
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    award_vals,
                                )
                            stats["inserted_awards"] += len(award_vals)

                        # Map award_uid -> award_pk and link award_suppliers
                        if award_supplier_pairs:
                            auids = list({pair[0] for pair in award_supplier_pairs})
                            award_pk_map: Dict[str, int] = {}
                            for i in range(0, len(auids), 500):
                                sub = auids[i : i + 500]
                                ph = ", ".join("?" for _ in sub)
                                for ar in db.fetchall(
                                    f"SELECT id, award_uid FROM awards WHERE award_uid IN ({ph})", sub
                                ):
                                    award_pk_map[ar["award_uid"]] = int(ar["id"])

                            # Count suppliers per award for allocated_share
                            sup_counts: Dict[int, int] = {}
                            resolved_pairs: List[Tuple[int, int]] = []
                            for auid, s_id in award_supplier_pairs:
                                apk = award_pk_map.get(auid)
                                if apk is not None:
                                    resolved_pairs.append((apk, s_id))
                                    sup_counts[apk] = sup_counts.get(apk, 0) + 1

                            junction_vals = [
                                (apk, s_id, round(1.0 / sup_counts[apk], 4))
                                for apk, s_id in resolved_pairs
                            ]
                            if junction_vals:
                                if mgr.engine == "postgresql":
                                    db.executemany(
                                        """
                                        INSERT INTO award_suppliers (award_pk, supplier_id, allocated_share)
                                        VALUES (?, ?, ?)
                                        ON CONFLICT (award_pk, supplier_id) DO NOTHING
                                        """,
                                        junction_vals,
                                    )
                                else:
                                    db.executemany(
                                        """
                                        INSERT OR IGNORE INTO award_suppliers (award_pk, supplier_id, allocated_share)
                                        VALUES (?, ?, ?)
                                        """,
                                        junction_vals,
                                    )
                                for apk, cnt in sup_counts.items():
                                    db.execute(
                                        """
                                        UPDATE awards
                                        SET supplier_count = (
                                            SELECT COUNT(*) FROM award_suppliers WHERE award_pk = ?
                                        )
                                        WHERE id = ?
                                        """,
                                        (apk, apk),
                                    )

                    _update_job(
                        mgr,
                        job_uuid,
                        total_rows=stats["total_rows"],
                        valid_rows=stats["valid_rows"],
                        invalid_rows=stats["invalid_rows"],
                        duplicate_rows=stats["duplicate_rows"],
                        inserted_tenders=stats["inserted_tenders"],
                        inserted_awards=stats["inserted_awards"],
                        progress_pct=min(85, 65 + (chunk_idx + 1) * 2),
                    )

        if parquet_writer is not None:
            parquet_writer.close()
            stored_artifact = str(parquet_target)
        else:
            if gz_out is not None:
                gz_out.close()
            stored_artifact = str(fallback_processed) if fallback_processed.exists() else None

        _update_job(
            mgr,
            job_uuid,
            stage="aggregating_quality_anomalies",
            progress_pct=92,
            parquet_path=stored_artifact,
        )

        compute_and_store_quality_report(mgr, job_id, stats)
        run_statistical_anomaly_detection(mgr, job_id)

        if mgr.engine == "postgresql":
            try:
                with mgr.transaction() as db:
                    db.execute("REFRESH MATERIALIZED VIEW mv_annual_summary")
            except Exception as mv_exc:
                error_messages.append(f"Materialized view refresh warning: {mv_exc}")

        _update_job(
            mgr,
            job_uuid,
            status="completed",
            stage="dashboard_ready",
            progress_pct=100,
            total_rows=stats["total_rows"],
            valid_rows=stats["valid_rows"],
            invalid_rows=stats["invalid_rows"],
            duplicate_rows=stats["duplicate_rows"],
            inserted_tenders=stats["inserted_tenders"],
            inserted_awards=stats["inserted_awards"],
            error_log="\n".join(error_messages) if error_messages else None,
        )
        return stats

    except Exception as exc:
        if parquet_writer is not None:
            parquet_writer.close()
        if gz_out is not None:
            gz_out.close()
        _update_job(
            mgr,
            job_uuid,
            status="failed",
            stage="rolled_back",
            error_log=f"{type(exc).__name__}: {exc}",
        )
        raise


def submit_etl_job(
    job_uuid: str,
    file_path: Path,
    column_mapping: Optional[Dict[str, Optional[str]]] = None,
) -> None:
    """Queue ETL job in background thread pool so HTTP request returns immediately."""
    _executor.submit(run_etl_pipeline, job_uuid, file_path, column_mapping, db_manager)
