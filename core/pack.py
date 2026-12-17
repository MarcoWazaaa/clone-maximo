"""
Módulo de compactación paralela PACK().

Por cada archivo F_i del repositorio:
1. Lee por bloques (buffered I/O) sin cargar el archivo completo en RAM.
2. Copia a un archivo temporal (*.tmp) únicamente los registros no marcados como borrados.
3. Aplica flush() + os.fsync() y reemplaza el archivo original atómicamente con os.replace().
4. Actualiza la metadata en SQLite marcando el índice como DESACTUALIZADO (porque los
   offsets cambiaron tras compactar y requieren INDEX() posterior).
"""

from __future__ import annotations

import os
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from core.config import Settings, ensure_directories
from core.lsdfms import (
    FLAG_DELETED,
    REC_DEUDA,
    atomic_replace,
    iter_records_buffered,
)
from core.metadata import get_conn, get_repo_summary, init_db, list_files, save_operation_report, utc_now_iso


def _pack_batch_worker(args: tuple) -> list[tuple]:
    """Worker multiproceso que compacta un lote de archivos F_i de forma segura ante fallos."""
    tasks, block_size = args
    updates: list[tuple] = []

    for file_id, abs_path_str in tasks:
        fpath = Path(abs_path_str)
        if not fpath.exists():
            continue

        old_size = fpath.stat().st_size
        tmp_path = fpath.with_name(f"{fpath.name}.pack.{os.getpid()}.tmp")

        kept_records = 0
        dropped_records = 0
        active_debts = 0
        pending_amount = 0.0

        try:
            with open(tmp_path, "wb") as out_f:
                out_buf = bytearray()
                for _, rec_type, flags, raw_bytes, fields in iter_records_buffered(
                    fpath, block_size=block_size
                ):
                    if flags & FLAG_DELETED:
                        dropped_records += 1
                        continue
                    out_buf.extend(raw_bytes)
                    kept_records += 1
                    if rec_type == REC_DEUDA:
                        active_debts += 1
                        monto = float(fields[3]) if len(fields) > 3 and fields[3] else 0.0
                        pending_amount += monto
                    if len(out_buf) >= block_size:
                        out_f.write(out_buf)
                        out_buf.clear()
                if out_buf:
                    out_f.write(out_buf)
                out_f.flush()
                os.fsync(out_f.fileno())

            atomic_replace(tmp_path, fpath)
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

        new_size = fpath.stat().st_size
        updates.append(
            (
                file_id,
                old_size,
                new_size,
                kept_records,
                dropped_records,
                active_debts,
                round(pending_amount, 2),
            )
        )

    return updates


def run_pack(settings: Settings, workers: int | None = None, record_report: bool = True) -> dict:
    """Ejecuta PACK() en paralelo sobre todos los archivos del repositorio."""
    t0 = time.perf_counter()
    ensure_directories(settings)
    init_db(settings.meta_db_path)

    before_summary = get_repo_summary(settings) if record_report else {}
    files = list_files(settings.meta_db_path)
    if not files:
        return {"files_processed": 0, "duration_sec": 0.0, "bytes_reclaimed": 0}

    n_workers = max(1, workers if workers is not None else (os.cpu_count() or 1))
    num_batches = min(len(files), max(n_workers * 2, 1))
    batches: list[list[tuple[int, str]]] = [[] for _ in range(num_batches)]
    for i, fm in enumerate(files):
        batches[i % num_batches].append((fm.file_id, str(settings.repo_dir / fm.rel_path)))

    worker_args = [(batch, settings.io_block_size) for batch in batches if batch]

    if n_workers == 1:
        batch_results = [_pack_batch_worker(a) for a in worker_args]
    else:
        with ProcessPoolExecutor(max_workers=n_workers) as pool:
            batch_results = list(pool.map(_pack_batch_worker, worker_args))

    all_updates = [item for sub in batch_results for item in sub]
    bytes_reclaimed = sum(max(0, old_s - new_s) for _, old_s, new_s, *_ in all_updates)
    dropped_total = sum(dropped for *_, dropped, _, _ in all_updates)

    now_iso = utc_now_iso()
    with get_conn(settings.meta_db_path) as conn:
        conn.executemany(
            """
            UPDATE files SET
                size_bytes = ?,
                record_count = ?,
                deleted_count = 0,
                active_debt_count = ?,
                deleted_debt_count = 0,
                pending_amount = ?,
                index_state = 'DESACTUALIZADO',
                last_operation = 'PACK',
                updated_at = ?
            WHERE file_id = ?
            """,
            [(new_s, kept, ad, pa, now_iso, fid) for (fid, _, new_s, kept, _, ad, pa) in all_updates],
        )

    elapsed = time.perf_counter() - t0
    recovered_mb = round(bytes_reclaimed / (1024 * 1024), 4)

    if record_report:
        after_summary = get_repo_summary(settings)
        save_operation_report(
            settings.meta_db_path,
            operation="PACK",
            before=before_summary,
            after=after_summary,
            recovered_mb=recovered_mb,
            archived_debts=0,
            duration_sec=round(elapsed, 4),
        )

    return {
        "files_processed": len(files),
        "workers": n_workers,
        "dropped_records": dropped_total,
        "bytes_reclaimed": bytes_reclaimed,
        "recovered_mb": recovered_mb,
        "duration_sec": round(elapsed, 4),
    }
