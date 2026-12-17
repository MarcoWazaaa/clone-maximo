"""
Cola de sincronización persistente en SQLite y bloqueo por archivo.

Garantías:
- Los trabajos (INDEX, PACK, INDEXPACK, BENCHMARK, GENERATE) se persisten
  en DATA_DIR/meta.db con estados: pendiente, en proceso, terminado, error.
- Al reiniciar, cualquier trabajo que quedó "en proceso" vuelve a "pendiente"
  y se limpian temporales huérfanos.
- Bloqueo por archivo: impide compactar e indexar el mismo archivo a la vez,
  manteniendo disponibles las lecturas hasta el reemplazo atómico.
"""

from __future__ import annotations

import json
import threading
import traceback
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterable, Iterator

from core.config import Settings, ensure_directories
from core.index import run_index
from core.indexpack import run_indexpack
from core.lsdfms import cleanup_orphan_temps
from core.metadata import get_conn, init_db, list_files, utc_now_iso
from core.pack import run_pack
from scripts.generate_data import generate_dataset


class FileLockManager:
    """
    Coordinador de bloqueos por file_id en memoria.
    Impide que dos operaciones escriban/compacten/indexen el mismo archivo
    concurrentemente sin bloquear archivos distintos.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._locked_files: set[int] = set()

    @contextmanager
    def lock_files(self, file_ids: Iterable[int]) -> Iterator[None]:
        targets = set(file_ids)
        if not targets:
            yield
            return
        with self._cond:
            while self._locked_files & targets:
                self._cond.wait()
            self._locked_files.update(targets)
        try:
            yield
        finally:
            with self._cond:
                self._locked_files.difference_update(targets)
                self._cond.notify_all()


class JobQueueManager:
    """Gestor de cola persistente en SQLite con worker en segundo plano."""

    def __init__(self, settings: Settings, lock_manager: FileLockManager | None = None) -> None:
        self.settings = settings
        self.lock_manager = lock_manager or FileLockManager()
        self._wake_event = threading.Event()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._run_lock = threading.Lock()

    def initialize_and_recover(self) -> dict:
        """Inicializa DB, reencola trabajos interrumpidos y limpia temporales huérfanos."""
        ensure_directories(self.settings)
        init_db(self.settings.meta_db_path)
        removed_temps = cleanup_orphan_temps(self.settings)
        with get_conn(self.settings.meta_db_path) as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'pendiente', started_at = NULL
                WHERE status = 'en proceso'
                """
            )
            recovered_jobs = cur.rowcount
        return {"recovered_jobs": recovered_jobs, "removed_temps": removed_temps}

    def start(self) -> None:
        self.initialize_and_recover()
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._worker_loop, name="lsdfms-queue", daemon=True)
        self._thread.start()
        self._wake_event.set()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        self._wake_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def enqueue(self, job_type: str, params: dict | None = None) -> int:
        init_db(self.settings.meta_db_path)
        job_type_norm = job_type.strip().upper()
        if job_type_norm not in {"GENERATE", "INDEX", "PACK", "INDEXPACK", "BENCHMARK"}:
            raise ValueError(f"Tipo de trabajo no soportado: {job_type}")
        with get_conn(self.settings.meta_db_path) as conn:
            cur = conn.execute(
                """
                INSERT INTO jobs (job_type, params_json, status, created_at)
                VALUES (?, ?, 'pendiente', ?)
                """,
                (job_type_norm, json.dumps(params or {}), utc_now_iso()),
            )
            job_id = int(cur.lastrowid)
        self._wake_event.set()
        return job_id

    def get_job(self, job_id: int) -> dict | None:
        init_db(self.settings.meta_db_path)
        with get_conn(self.settings.meta_db_path) as conn:
            r = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row_to_dict(r) if r else None

    def list_jobs(self, limit: int = 50) -> list[dict]:
        init_db(self.settings.meta_db_path)
        with get_conn(self.settings.meta_db_path) as conn:
            rows = conn.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def _row_to_dict(self, r) -> dict:
        return {
            "id": r["id"],
            "job_type": r["job_type"],
            "params": json.loads(r["params_json"]) if r["params_json"] else {},
            "status": r["status"],
            "created_at": r["created_at"],
            "started_at": r["started_at"],
            "finished_at": r["finished_at"],
            "result": json.loads(r["result_json"]) if r["result_json"] else None,
            "error": r["error"],
        }

    def run_next_sync(self) -> dict | None:
        """Toma y ejecuta sincrónicamente el siguiente trabajo pendiente (útil en pruebas)."""
        with self._run_lock:
            with get_conn(self.settings.meta_db_path) as conn:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE status = 'pendiente' ORDER BY id ASC LIMIT 1"
                ).fetchone()
                if not row:
                    return None
                job_id = int(row["id"])
                job_type = str(row["job_type"])
                params = json.loads(row["params_json"]) if row["params_json"] else {}
                conn.execute(
                    "UPDATE jobs SET status = 'en proceso', started_at = ? WHERE id = ?",
                    (utc_now_iso(), job_id),
                )

            try:
                result = self._execute_job(job_type, params)
                with get_conn(self.settings.meta_db_path) as conn:
                    conn.execute(
                        """
                        UPDATE jobs
                        SET status = 'terminado', finished_at = ?, result_json = ?, error = NULL
                        WHERE id = ?
                        """,
                        (utc_now_iso(), json.dumps(result), job_id),
                    )
            except Exception as exc:
                err_msg = f"{exc}\n{traceback.format_exc()}"
                with get_conn(self.settings.meta_db_path) as conn:
                    conn.execute(
                        """
                        UPDATE jobs
                        SET status = 'error', finished_at = ?, error = ?
                        WHERE id = ?
                        """,
                        (utc_now_iso(), err_msg, job_id),
                    )
            return self.get_job(job_id)

    def _execute_job(self, job_type: str, params: dict) -> dict:
        all_ids = [fm.file_id for fm in list_files(self.settings.meta_db_path)]
        workers = params.get("workers")

        if job_type == "INDEX":
            with self.lock_manager.lock_files(all_ids):
                return run_index(self.settings, workers=workers)

        if job_type == "PACK":
            with self.lock_manager.lock_files(all_ids):
                return run_pack(self.settings, workers=workers)

        if job_type == "INDEXPACK":
            with self.lock_manager.lock_files(all_ids):
                return run_indexpack(self.settings, workers=workers)

        if job_type == "GENERATE":
            with self.lock_manager.lock_files(all_ids):
                gen_res = generate_dataset(
                    settings=self.settings,
                    num_files=params.get("num_files"),
                    num_students=int(params.get("num_students", 12000)),
                    debts_per_student=int(params.get("debts_per_student", 3)),
                    cancelled_ratio=float(params.get("cancelled_ratio", 0.35)),
                    seed=int(params.get("seed", 42)),
                    clean=True,
                )
                if params.get("build_index", True):
                    idx_res = run_index(self.settings, workers=workers)
                    gen_res["index"] = idx_res
                return gen_res

        if job_type == "BENCHMARK":
            from core.benchmark import run_benchmark_suite

            return run_benchmark_suite(
                settings=self.settings,
                num_files=int(params.get("num_files", 300)),
                num_students=int(params.get("num_students", 6000)),
                debts_per_student=int(params.get("debts_per_student", 3)),
                cancelled_ratio=float(params.get("cancelled_ratio", 0.35)),
                repeats=int(params.get("repeats", 3)),
                seed=int(params.get("seed", 42)),
            )

        raise ValueError(f"Tipo de trabajo desconocido: {job_type}")

    def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            ran = self.run_next_sync()
            if ran is None:
                self._wake_event.wait(timeout=0.5)
                self._wake_event.clear()
