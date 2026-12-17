"""
Gestión de metadata en SQLite (DATA_DIR/meta.db).

Mantiene el catálogo de archivos particionados F1..FN (ruta, escuela, periodo,
lote, tamaño, cantidad de registros, cantidad de borrados, estado del índice
y fecha de la última operación), además de snapshots de reportes e historial
de operaciones INDEX / PACK / INDEXPACK.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from core.config import Settings


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(slots=True)
class FileMeta:
    file_id: int
    file_name: str
    rel_path: str
    escuela: str
    periodo: str
    lote: int
    size_bytes: int
    record_count: int
    deleted_count: int
    active_debt_count: int
    deleted_debt_count: int
    pending_amount: float
    index_state: str
    last_operation: str
    updated_at: str


SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=15000;

CREATE TABLE IF NOT EXISTS files (
    file_id INTEGER PRIMARY KEY,
    file_name TEXT NOT NULL,
    rel_path TEXT NOT NULL UNIQUE,
    escuela TEXT NOT NULL,
    periodo TEXT NOT NULL,
    lote INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    record_count INTEGER NOT NULL DEFAULT 0,
    deleted_count INTEGER NOT NULL DEFAULT 0,
    active_debt_count INTEGER NOT NULL DEFAULT 0,
    deleted_debt_count INTEGER NOT NULL DEFAULT 0,
    pending_amount REAL NOT NULL DEFAULT 0.0,
    index_state TEXT NOT NULL DEFAULT 'DESACTUALIZADO',
    last_operation TEXT NOT NULL DEFAULT 'INIT',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_type TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pendiente',
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    result_json TEXT,
    error TEXT
);

CREATE TABLE IF NOT EXISTS operation_reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    operation TEXT NOT NULL,
    created_at TEXT NOT NULL,
    before_json TEXT NOT NULL,
    after_json TEXT NOT NULL,
    recovered_mb REAL NOT NULL,
    archived_debts INTEGER NOT NULL,
    duration_sec REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS system_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def init_db(db_path: Path) -> None:
    """Inicializa el esquema SQLite de metadata y cola."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path, timeout=15.0) as conn:
        conn.executescript(SCHEMA_SQL)
        conn.commit()


@contextmanager
def get_conn(db_path: Path) -> Iterator[sqlite3.Connection]:
    """Abre una conexión SQLite configurada con Row factory y timeout."""
    conn = sqlite3.connect(db_path, timeout=15.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def upsert_files_bulk(db_path: Path, rows: list[tuple]) -> None:
    """
    Inserta o actualiza en lote registros de la tabla `files`.
    Cada tupla: (file_id, file_name, rel_path, escuela, periodo, lote,
                 size_bytes, record_count, deleted_count, active_debt_count,
                 deleted_debt_count, pending_amount, index_state, last_operation, updated_at)
    """
    with get_conn(db_path) as conn:
        conn.executemany(
            """
            INSERT INTO files (
                file_id, file_name, rel_path, escuela, periodo, lote,
                size_bytes, record_count, deleted_count,
                active_debt_count, deleted_debt_count, pending_amount,
                index_state, last_operation, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_id) DO UPDATE SET
                file_name=excluded.file_name,
                rel_path=excluded.rel_path,
                escuela=excluded.escuela,
                periodo=excluded.periodo,
                lote=excluded.lote,
                size_bytes=excluded.size_bytes,
                record_count=excluded.record_count,
                deleted_count=excluded.deleted_count,
                active_debt_count=excluded.active_debt_count,
                deleted_debt_count=excluded.deleted_debt_count,
                pending_amount=excluded.pending_amount,
                index_state=excluded.index_state,
                last_operation=excluded.last_operation,
                updated_at=excluded.updated_at
            """,
            rows,
        )


def clear_files_table(db_path: Path) -> None:
    with get_conn(db_path) as conn:
        conn.execute("DELETE FROM files")


def list_files(db_path: Path, limit: int | None = None, offset: int = 0) -> list[FileMeta]:
    with get_conn(db_path) as conn:
        if limit is None:
            cur = conn.execute("SELECT * FROM files ORDER BY file_id ASC")
        else:
            cur = conn.execute("SELECT * FROM files ORDER BY file_id ASC LIMIT ? OFFSET ?", (limit, offset))
        return [
            FileMeta(
                file_id=r["file_id"],
                file_name=r["file_name"],
                rel_path=r["rel_path"],
                escuela=r["escuela"],
                periodo=r["periodo"],
                lote=r["lote"],
                size_bytes=r["size_bytes"],
                record_count=r["record_count"],
                deleted_count=r["deleted_count"],
                active_debt_count=r["active_debt_count"],
                deleted_debt_count=r["deleted_debt_count"],
                pending_amount=r["pending_amount"],
                index_state=r["index_state"],
                last_operation=r["last_operation"],
                updated_at=r["updated_at"],
            )
            for r in cur.fetchall()
        ]


def get_file_by_id(db_path: Path, file_id: int) -> FileMeta | None:
    with get_conn(db_path) as conn:
        r = conn.execute("SELECT * FROM files WHERE file_id = ?", (file_id,)).fetchone()
        if not r:
            return None
        return FileMeta(
            file_id=r["file_id"],
            file_name=r["file_name"],
            rel_path=r["rel_path"],
            escuela=r["escuela"],
            periodo=r["periodo"],
            lote=r["lote"],
            size_bytes=r["size_bytes"],
            record_count=r["record_count"],
            deleted_count=r["deleted_count"],
            active_debt_count=r["active_debt_count"],
            deleted_debt_count=r["deleted_debt_count"],
            pending_amount=r["pending_amount"],
            index_state=r["index_state"],
            last_operation=r["last_operation"],
            updated_at=r["updated_at"],
        )


def get_repo_summary(settings: Settings) -> dict:
    """Devuelve estadísticas agregadas actuales del repositorio y del histórico."""
    init_db(settings.meta_db_path)
    with get_conn(settings.meta_db_path) as conn:
        row = conn.execute(
            """
            SELECT
                COUNT(*) AS num_files,
                COALESCE(SUM(size_bytes), 0) AS total_bytes,
                COALESCE(SUM(record_count), 0) AS total_records,
                COALESCE(SUM(deleted_count), 0) AS total_deleted_records,
                COALESCE(SUM(active_debt_count), 0) AS active_debts,
                COALESCE(SUM(deleted_debt_count), 0) AS deleted_debts,
                COALESCE(SUM(pending_amount), 0.0) AS pending_amount,
                SUM(CASE WHEN index_state = 'ACTUALIZADO' THEN 1 ELSE 0 END) AS indexed_files
            FROM files
            """
        ).fetchone()
        hist_row = conn.execute("SELECT value FROM system_state WHERE key = 'historico_archived_count'").fetchone()
        archived_total = int(hist_row["value"]) if hist_row else 0

    hist_file = settings.historico_dir / "historico_deudas.bin"
    hist_bytes = hist_file.stat().st_size if hist_file.exists() else 0

    return {
        "num_files": int(row["num_files"] or 0),
        "total_bytes": int(row["total_bytes"] or 0),
        "total_mb": round((row["total_bytes"] or 0) / (1024 * 1024), 4),
        "total_records": int(row["total_records"] or 0),
        "total_deleted_records": int(row["total_deleted_records"] or 0),
        "active_debts": int(row["active_debts"] or 0),
        "deleted_debts": int(row["deleted_debts"] or 0),
        "total_debts": int((row["active_debts"] or 0) + (row["deleted_debts"] or 0)),
        "pending_amount": round(float(row["pending_amount"] or 0.0), 2),
        "indexed_files": int(row["indexed_files"] or 0),
        "historico_archived_debts": archived_total,
        "historico_bytes": hist_bytes,
        "historico_mb": round(hist_bytes / (1024 * 1024), 4),
    }


def increment_historico_count(db_path: Path, delta: int) -> int:
    with get_conn(db_path) as conn:
        row = conn.execute("SELECT value FROM system_state WHERE key = 'historico_archived_count'").fetchone()
        current = int(row["value"]) if row else 0
        new_val = current + delta
        conn.execute(
            "INSERT INTO system_state(key, value) VALUES('historico_archived_count', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(new_val),),
        )
        return new_val


def set_historico_count(db_path: Path, count: int) -> None:
    with get_conn(db_path) as conn:
        conn.execute(
            "INSERT INTO system_state(key, value) VALUES('historico_archived_count', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(count),),
        )


def save_operation_report(
    db_path: Path,
    operation: str,
    before: dict,
    after: dict,
    recovered_mb: float,
    archived_debts: int,
    duration_sec: float,
) -> int:
    with get_conn(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO operation_reports (
                operation, created_at, before_json, after_json,
                recovered_mb, archived_debts, duration_sec
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                operation,
                utc_now_iso(),
                json.dumps(before),
                json.dumps(after),
                recovered_mb,
                archived_debts,
                duration_sec,
            ),
        )
        return int(cur.lastrowid)


def list_operation_reports(db_path: Path, limit: int = 20) -> list[dict]:
    init_db(db_path)
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM operation_reports ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        out = []
        for r in rows:
            out.append(
                {
                    "id": r["id"],
                    "operation": r["operation"],
                    "created_at": r["created_at"],
                    "before": json.loads(r["before_json"]),
                    "after": json.loads(r["after_json"]),
                    "recovered_mb": r["recovered_mb"],
                    "archived_debts": r["archived_debts"],
                    "duration_sec": r["duration_sec"],
                }
            )
        return out
