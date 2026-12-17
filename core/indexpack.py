"""
Operación fusionada INDEXPACK() en una sola pasada de lectura por archivo.

En UNA sola pasada de lectura por bloques sobre cada archivo F_i:
1. Descarta los registros marcados como borrados (FLAG_DELETED).
2. Separa las deudas canceladas no reemplazadas (auditoría) para archivarlas
   en el histórico append-only (DATA_DIR/historico/historico_deudas.bin).
3. Escribe los registros vigentes al archivo temporal, calculando sus offsets
   NUEVOS en el mismo recorrido.
4. Genera y ordena en memoria las entradas de índice locales con los offsets
   nuevos y produce los runs ordenados para el k-way merge global.
5. Publica de forma consistente: primero os.replace() de los archivos de datos
   compactados, luego escritura de los índices y actualización atómica del
   manifiesto versionado (manifest.json), evitando que una consulta vea índices
   desfasados respecto al archivo físico.

Referencias a Himanshu Sharma (IJCET, 10(5), 2019):
- Sec. 3.1, 3.2 y 3.4: Reduce a la mitad los accesos I/O al disco frente a
  PACK() + INDEX(), elevando el I/O throughput y el speedup en cloud block storage.
- Sec. 4.4 y 7.2: Procesamiento paralelo particionado con localidad de datos.
"""

from __future__ import annotations

import os
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from core.config import Settings, ensure_directories
from core.index import (
    GLOBAL_ENTRY_STRUCT,
    INDEXED_FIELDS,
    cleanup_old_generations,
    extract_index_keys,
    kway_merge_global_files,
    load_manifest,
    normalize_key,
    rebuild_historico_index,
    save_manifest,
    write_global_index_header,
    write_local_index_file,
)
from core.lsdfms import (
    FLAG_DELETED,
    FLAG_SUPERSEDED,
    REC_DEUDA,
    atomic_replace,
    historico_data_path,
    iter_records_buffered,
)
from core.metadata import (
    get_conn,
    get_repo_summary,
    increment_historico_count,
    init_db,
    list_files,
    save_operation_report,
    utc_now_iso,
)


def _indexpack_batch_worker(args: tuple) -> dict:
    """
    Worker multiproceso para INDEXPACK():
    Ejecuta lectura en UNA pasada por archivo -> compacta a .tmp -> reemplaza con os.replace()
    -> escribe índice local + staging de histórico + runs ordenados para k-way merge.
    """
    (
        batch_id,
        tasks,  # list[(file_id, abs_path_str)]
        local_dir_str,
        runs_dir_str,
        hist_stage_dir_str,
        block_size,
    ) = args

    local_dir = Path(local_dir_str)
    runs_dir = Path(runs_dir_str)
    hist_stage_path = Path(hist_stage_dir_str) / f"hist_batch_{batch_id:04d}.tmp"
    hist_stage_path.parent.mkdir(parents=True, exist_ok=True)

    batch_entries: dict[str, list[tuple[bytes, int, int]]] = {f: [] for f in INDEXED_FIELDS}
    meta_updates: list[tuple] = []

    archived_count = 0
    dropped_records = 0
    bytes_reclaimed = 0
    total_active_records = 0

    with open(hist_stage_path, "wb") as hist_f:
        hist_buf = bytearray()

        for file_id, abs_path_str in tasks:
            fpath = Path(abs_path_str)
            if not fpath.exists():
                continue

            old_size = fpath.stat().st_size
            tmp_path = fpath.with_name(f"{fpath.name}.ipack.{os.getpid()}.tmp")
            local_entries: dict[str, list[tuple[bytes, int]]] = {f: [] for f in INDEXED_FIELDS}

            kept_records = 0
            active_debts = 0
            pending_amount = 0.0
            new_offset = 0

            try:
                with open(tmp_path, "wb") as out_f:
                    out_buf = bytearray()

                    # UNA SOLA PASADA DE LECTURA POR ARCHIVO
                    for _, rec_type, flags, raw_bytes, fields in iter_records_buffered(
                        fpath, block_size=block_size
                    ):
                        if flags & FLAG_DELETED:
                            dropped_records += 1
                            # Archivar en histórico solo deudas canceladas no superseded
                            if rec_type == REC_DEUDA and not (flags & FLAG_SUPERSEDED):
                                hist_buf.extend(raw_bytes)
                                archived_count += 1
                                if len(hist_buf) >= block_size:
                                    hist_f.write(hist_buf)
                                    hist_buf.clear()
                            continue

                        # Registro vigente: asignar offset NUEVO y construir índice en memoria
                        keys = extract_index_keys(rec_type, fields)
                        for idx_name, val in keys:
                            if val:
                                kbytes = normalize_key(val)
                                local_entries[idx_name].append((kbytes, new_offset))
                                batch_entries[idx_name].append((kbytes, file_id, new_offset))

                        out_buf.extend(raw_bytes)
                        new_offset += len(raw_bytes)
                        kept_records += 1
                        total_active_records += 1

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

                # 1) Publicar primero los datos compactados atómicamente
                atomic_replace(tmp_path, fpath)
            finally:
                if tmp_path.exists():
                    try:
                        tmp_path.unlink()
                    except OSError:
                        pass

            new_size = fpath.stat().st_size
            bytes_reclaimed += max(0, old_size - new_size)

            # 2) Escribir índice local con los offsets nuevos
            write_local_index_file(local_dir / f"F{file_id:04d}.idx", local_entries)
            meta_updates.append(
                (file_id, new_size, kept_records, active_debts, round(pending_amount, 2))
            )

        if hist_buf:
            hist_f.write(hist_buf)
        hist_f.flush()

    run_paths_by_field: dict[str, str] = {}
    for field in INDEXED_FIELDS:
        items = batch_entries[field]
        items.sort(key=lambda x: (x[0], x[1], x[2]))
        run_path = runs_dir / f"run_{field}_b{batch_id:04d}.idx"
        run_path.parent.mkdir(parents=True, exist_ok=True)
        with open(run_path, "wb") as f:
            write_global_index_header(f, len(items))
            buf = bytearray()
            for kbytes, fid, off in items:
                buf.extend(GLOBAL_ENTRY_STRUCT.pack(kbytes, fid, off))
                if len(buf) >= 65536:
                    f.write(buf)
                    buf.clear()
            if buf:
                f.write(buf)
            f.flush()
        run_paths_by_field[field] = str(run_path)

    return {
        "run_paths": run_paths_by_field,
        "meta_updates": meta_updates,
        "hist_stage_path": str(hist_stage_path),
        "archived_count": archived_count,
        "dropped_records": dropped_records,
        "bytes_reclaimed": bytes_reclaimed,
        "total_active_records": total_active_records,
    }


def run_indexpack(
    settings: Settings,
    workers: int | None = None,
    record_report: bool = True,
) -> dict:
    """
    Ejecuta INDEXPACK() en una sola pasada de lectura por archivo:
    - Archiva deudas canceladas en DATA_DIR/historico/
    - Compacta los archivos activos
    - Construye índices locales y globales (vía k-way merge) con los offsets nuevos
    - Publica datos e índices de manera consistente con manifiesto versionado.
    """
    t0 = time.perf_counter()
    ensure_directories(settings)
    init_db(settings.meta_db_path)

    before_summary = get_repo_summary(settings) if record_report else {}
    files = list_files(settings.meta_db_path)
    if not files:
        return {"files_processed": 0, "duration_sec": 0.0, "archived_debts": 0, "recovered_mb": 0.0}

    n_workers = max(1, workers if workers is not None else (os.cpu_count() or 1))
    manifest = load_manifest(settings)
    next_gen = int(manifest.get("generation", 0)) + 1
    gen_name = f"gen_{next_gen:06d}"
    gen_dir = settings.index_dir / gen_name
    local_dir = gen_dir / "local"
    global_dir = gen_dir / "global"
    runs_dir = gen_dir / "runs"
    hist_stage_dir = settings.historico_dir / f".stage_{next_gen:06d}"

    for d in (local_dir, global_dir, runs_dir, hist_stage_dir):
        d.mkdir(parents=True, exist_ok=True)

    num_batches = min(len(files), max(n_workers * 2, 1))
    batches: list[list[tuple[int, str]]] = [[] for _ in range(num_batches)]
    for i, fm in enumerate(files):
        batches[i % num_batches].append((fm.file_id, str(settings.repo_dir / fm.rel_path)))

    worker_args = [
        (
            b_idx,
            batch,
            str(local_dir),
            str(runs_dir),
            str(hist_stage_dir),
            settings.io_block_size,
        )
        for b_idx, batch in enumerate(batches)
        if batch
    ]

    if n_workers == 1:
        results = [_indexpack_batch_worker(a) for a in worker_args]
    else:
        with ProcessPoolExecutor(max_workers=n_workers) as pool:
            results = list(pool.map(_indexpack_batch_worker, worker_args))

    # Anexar deudas canceladas al archivo histórico append-only de forma secuencial y segura
    total_archived = 0
    total_dropped = 0
    total_reclaimed = 0
    total_active_records = 0
    all_meta_updates: list[tuple] = []
    runs_by_field: dict[str, list[Path]] = {f: [] for f in INDEXED_FIELDS}

    hist_bin = historico_data_path(settings)
    with open(hist_bin, "ab") as hist_out:
        for res in results:
            total_archived += res["archived_count"]
            total_dropped += res["dropped_records"]
            total_reclaimed += res["bytes_reclaimed"]
            total_active_records += res["total_active_records"]
            all_meta_updates.extend(res["meta_updates"])
            for field, rpath in res["run_paths"].items():
                runs_by_field[field].append(Path(rpath))

            stage_p = Path(res["hist_stage_path"])
            if stage_p.exists() and stage_p.stat().st_size > 0:
                with open(stage_p, "rb") as sf:
                    while True:
                        chunk = sf.read(settings.io_block_size)
                        if not chunk:
                            break
                        hist_out.write(chunk)
        hist_out.flush()
        os.fsync(hist_out.fileno())

    if hist_stage_dir.exists():
        shutil.rmtree(hist_stage_dir, ignore_errors=True)

    # K-way merge externo para índices globales
    entries_by_field: dict[str, int] = {}
    for field in INDEXED_FIELDS:
        entries_by_field[field] = kway_merge_global_files(
            runs_by_field[field], global_dir / f"{field}.idx"
        )

    if runs_dir.exists():
        shutil.rmtree(runs_dir, ignore_errors=True)

    # Actualizar metadata en SQLite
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
                index_state = 'ACTUALIZADO',
                last_operation = 'INDEXPACK',
                updated_at = ?
            WHERE file_id = ?
            """,
            [(ns, kr, ad, pa, now_iso, fid) for (fid, ns, kr, ad, pa) in all_meta_updates],
        )

    h_gen = manifest.get("historico_gen", 0)
    h_dir = manifest.get("historico_dir", "")
    if total_archived > 0:
        increment_historico_count(settings.meta_db_path, total_archived)
        h_info = rebuild_historico_index(settings, update_manifest=False)
        h_gen = h_info["historico_gen"]
        h_dir = h_info["historico_dir"]

    # Publicar manifiesto versionado consistente después de datos + índices
    new_manifest = {
        "generation": next_gen,
        "global_dir": f"{gen_name}/global",
        "local_dir": f"{gen_name}/local",
        "historico_gen": h_gen,
        "historico_dir": h_dir,
        "updated_at": now_iso,
    }
    save_manifest(settings, new_manifest)

    prev_gen_name = f"gen_{next_gen - 1:06d}" if next_gen > 1 else ""
    cleanup_old_generations(settings.index_dir, {gen_name, prev_gen_name})

    elapsed = time.perf_counter() - t0
    recovered_mb = round(total_reclaimed / (1024 * 1024), 4)

    if record_report:
        after_summary = get_repo_summary(settings)
        save_operation_report(
            settings.meta_db_path,
            operation="INDEXPACK",
            before=before_summary,
            after=after_summary,
            recovered_mb=recovered_mb,
            archived_debts=total_archived,
            duration_sec=round(elapsed, 4),
        )

    return {
        "files_processed": len(files),
        "workers": n_workers,
        "generation": next_gen,
        "archived_debts": total_archived,
        "dropped_records": total_dropped,
        "active_records": total_active_records,
        "bytes_reclaimed": total_reclaimed,
        "recovered_mb": recovered_mb,
        "entries_by_field": entries_by_field,
        "duration_sec": round(elapsed, 4),
    }
