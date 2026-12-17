"""
Módulo de indexación paralela INDEX() y búsqueda binaria O(log n) por seek.

Implementación:
- Índices con entradas de ancho fijo (clave_normalizada[56B], file_id[4B], offset[8B])
  ordenadas lexicográficamente por clave.
- Índices locales por archivo (local/F<id>.idx) e índices globales por campo
  (global/<field>.idx) construidos mediante ordenamiento paralelo de particiones
  y k-way merge en disco (heapq.merge con fan-in acotado para no saturar descriptores).
- Búsqueda binaria directa sobre disco mediante seek() sin cargar el índice en RAM.

Referencias a Himanshu Sharma (IJCET, 10(5), 2019):
- Sec. 4.4 y 7.2: Procesamiento paralelo por particiones y localidad de datos.
- Sec. 6.1 y 6.4: Minimización de contención de I/O evitando cargas completas en RAM.
"""

from __future__ import annotations

import heapq
import json
import os
import shutil
import struct
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Iterator

from core.config import Settings, ensure_directories
from core.lsdfms import (
    FLAG_SUPERSEDED,
    REC_ALUMNO,
    REC_DEUDA,
    atomic_replace,
    historico_data_path,
    iter_records_buffered,
    read_record_at,
)
from core.metadata import get_conn, init_db, list_files, utc_now_iso

KEY_SIZE = 56
IDX_HEADER_STRUCT = struct.Struct("<2sBBQ")  # magic(2), version(1), key_size(1), count(8) = 12B
IDX_HEADER_SIZE = IDX_HEADER_STRUCT.size
GLOBAL_ENTRY_STRUCT = struct.Struct(f"<{KEY_SIZE}sIQ")  # key(56), file_id(4), offset(8) = 68B
GLOBAL_ENTRY_SIZE = GLOBAL_ENTRY_STRUCT.size

LOCAL_ENTRY_STRUCT = struct.Struct(f"<{KEY_SIZE}sQ")  # key(56), offset(8) = 64B
LOCAL_ENTRY_SIZE = LOCAL_ENTRY_STRUCT.size

INDEXED_FIELDS: tuple[str, ...] = (
    "alumno_codigo",
    "alumno_dni",
    "deuda_id",
    "deuda_alumno",
    "deuda_concepto",
    "deuda_estado",
    "deuda_fecha",
)

HISTORICO_FIELDS: tuple[str, ...] = (
    "deuda_id",
    "deuda_alumno",
    "deuda_concepto",
    "deuda_estado",
    "deuda_fecha",
)

# Cabecera de archivo de índice local multi-campo: 7 campos * (offset_start: uint64, count: uint64)
LOCAL_HEADER_STRUCT = struct.Struct("<" + "QQ" * len(INDEXED_FIELDS))
LOCAL_HEADER_SIZE = LOCAL_HEADER_STRUCT.size


def normalize_key(value: str) -> bytes:
    """Normaliza una clave a ancho fijo de KEY_SIZE bytes UTF-8."""
    raw = value.strip().lower().encode("utf-8")[:KEY_SIZE]
    return raw.ljust(KEY_SIZE, b"\x00")


def extract_index_keys(rec_type: str, fields: list[str]) -> list[tuple[str, str]]:
    """Extrae pares (nombre_indice, valor_clave) para un registro."""
    if rec_type == REC_ALUMNO:
        codigo = fields[0] if len(fields) > 0 else ""
        dni = fields[1] if len(fields) > 1 else ""
        return [("alumno_codigo", codigo), ("alumno_dni", dni)]
    if rec_type == REC_DEUDA:
        deuda_id = fields[0] if len(fields) > 0 else ""
        alumno_codigo = fields[1] if len(fields) > 1 else ""
        concepto = fields[2] if len(fields) > 2 else ""
        fecha_emision = fields[4] if len(fields) > 4 else ""
        estado = fields[6] if len(fields) > 6 else ""
        return [
            ("deuda_id", deuda_id),
            ("deuda_alumno", alumno_codigo),
            ("deuda_concepto", concepto),
            ("deuda_estado", estado),
            ("deuda_fecha", fecha_emision),
        ]
    return []


def write_local_index_file(
    out_path: Path,
    entries_by_field: dict[str, list[tuple[bytes, int]]],
) -> None:
    """Escribe un archivo de índice local F<id>.idx con entradas ordenadas (key, offset)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(".idx.tmp")
    sections: list[bytes] = []
    header_vals: list[int] = []
    cursor = LOCAL_HEADER_SIZE

    for field in INDEXED_FIELDS:
        items = entries_by_field.get(field, [])
        items.sort(key=lambda x: (x[0], x[1]))
        header_vals.append(cursor)
        header_vals.append(len(items))
        chunk = b"".join(LOCAL_ENTRY_STRUCT.pack(k, off) for k, off in items)
        sections.append(chunk)
        cursor += len(chunk)

    with open(tmp_path, "wb") as f:
        f.write(LOCAL_HEADER_STRUCT.pack(*header_vals))
        for sec in sections:
            if sec:
                f.write(sec)
        f.flush()
        os.fsync(f.fileno())
    atomic_replace(tmp_path, out_path)


def write_global_index_header(f, count: int) -> None:
    f.seek(0)
    f.write(IDX_HEADER_STRUCT.pack(b"IX", 1, KEY_SIZE, count))


def _iter_global_run(path: Path, chunk_entries: int = 4096) -> Iterator[tuple[bytes, int, int, bytes]]:
    """Itera entradas ordenadas de un archivo run/global .idx por bloques sin cargarlo en RAM."""
    with open(path, "rb") as f:
        header = f.read(IDX_HEADER_SIZE)
        if len(header) < IDX_HEADER_SIZE:
            return
        magic, _, _, count = IDX_HEADER_STRUCT.unpack(header)
        if magic != b"IX":
            raise ValueError(f"Índice inválido: {path}")
        remaining = count
        while remaining > 0:
            to_read = min(chunk_entries, remaining)
            buf = f.read(to_read * GLOBAL_ENTRY_SIZE)
            if not buf:
                break
            n = len(buf) // GLOBAL_ENTRY_SIZE
            for i in range(n):
                raw = buf[i * GLOBAL_ENTRY_SIZE : (i + 1) * GLOBAL_ENTRY_SIZE]
                key, file_id, offset = GLOBAL_ENTRY_STRUCT.unpack(raw)
                yield key, file_id, offset, raw
            remaining -= n


def kway_merge_global_files(run_paths: list[Path], out_path: Path, fan_in: int = 48) -> int:
    """
    Combina N archivos de runs ordenados mediante k-way merge en disco.
    Usa fan-in acotado para no exceder límites de descriptores de archivo del SO.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if not run_paths:
        tmp = out_path.with_suffix(".idx.tmp")
        with open(tmp, "wb") as f:
            write_global_index_header(f, 0)
            f.flush()
            os.fsync(f.fileno())
        atomic_replace(tmp, out_path)
        return 0

    current_runs = list(run_paths)
    temp_intermediates: list[Path] = []
    pass_idx = 0

    try:
        while len(current_runs) > fan_in:
            next_runs: list[Path] = []
            for group_idx in range(0, len(current_runs), fan_in):
                group = current_runs[group_idx : group_idx + fan_in]
                inter_path = out_path.parent / f".merge_{out_path.stem}_p{pass_idx}_{group_idx}.idx.tmp"
                _merge_batch_to_file(group, inter_path)
                temp_intermediates.append(inter_path)
                next_runs.append(inter_path)
            current_runs = next_runs
            pass_idx += 1

        tmp_final = out_path.with_suffix(".idx.tmp")
        total_count = _merge_batch_to_file(current_runs, tmp_final)
        atomic_replace(tmp_final, out_path)
        return total_count
    finally:
        for p in temp_intermediates:
            if p.exists():
                try:
                    p.unlink()
                except OSError:
                    pass


def _merge_batch_to_file(paths: list[Path], target_path: Path) -> int:
    """Ejecuta heapq.merge sobre un lote de streams de índice y escribe el resultado ordenado."""
    iters = [_iter_global_run(p) for p in paths]
    merged = heapq.merge(*iters, key=lambda item: (item[0], item[1], item[2]))
    count = 0
    with open(target_path, "wb") as f:
        write_global_index_header(f, 0)  # placeholder
        buf = bytearray()
        for _, _, _, raw in merged:
            buf.extend(raw)
            count += 1
            if len(buf) >= 65536:
                f.write(buf)
                buf.clear()
        if buf:
            f.write(buf)
        write_global_index_header(f, count)
        f.flush()
        os.fsync(f.fileno())
    return count


def _index_batch_worker(args: tuple) -> dict:
    """
    Worker multiproceso para INDEX():
    Lee un subconjunto de particiones por bloques, construye índices locales
    y genera un run ordenado por campo para el k-way merge global.
    """
    (
        batch_id,
        tasks,  # list[(file_id, abs_path_str)]
        local_dir_str,
        runs_dir_str,
        block_size,
    ) = args

    local_dir = Path(local_dir_str)
    runs_dir = Path(runs_dir_str)
    batch_entries: dict[str, list[tuple[bytes, int, int]]] = {f: [] for f in INDEXED_FIELDS}
    meta_updates: list[tuple[int, int, int, int, int, float]] = []
    records_indexed = 0

    for file_id, abs_path_str in tasks:
        fpath = Path(abs_path_str)
        local_entries: dict[str, list[tuple[bytes, int]]] = {f: [] for f in INDEXED_FIELDS}

        total_records = 0
        deleted_records = 0
        active_debts = 0
        deleted_debts = 0
        pending_amount = 0.0

        for offset, rec_type, flags, _, fields in iter_records_buffered(fpath, block_size=block_size):
            total_records += 1
            if flags & 0x01:
                deleted_records += 1
            if flags & FLAG_SUPERSEDED:
                continue

            if rec_type == REC_DEUDA:
                monto = float(fields[3]) if len(fields) > 3 and fields[3] else 0.0
                if flags & 0x01:
                    deleted_debts += 1
                else:
                    active_debts += 1
                    pending_amount += monto

            keys = extract_index_keys(rec_type, fields)
            for idx_name, val in keys:
                if val:
                    kbytes = normalize_key(val)
                    local_entries[idx_name].append((kbytes, offset))
                    batch_entries[idx_name].append((kbytes, file_id, offset))
                    records_indexed += 1

        write_local_index_file(local_dir / f"F{file_id:04d}.idx", local_entries)
        fsize = fpath.stat().st_size if fpath.exists() else 0
        meta_updates.append(
            (file_id, fsize, total_records, deleted_records, active_debts, deleted_debts, round(pending_amount, 2))
        )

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
        "records_indexed": records_indexed,
    }


def load_manifest(settings: Settings) -> dict:
    """Lee el manifiesto versionado actual de índices."""
    if not settings.manifest_path.exists():
        return {
            "generation": 0,
            "global_dir": "",
            "local_dir": "",
            "historico_gen": 0,
            "historico_dir": "",
            "updated_at": "",
        }
    with open(settings.manifest_path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_manifest(settings: Settings, manifest: dict) -> None:
    """Publica atómicamente el manifiesto versionado."""
    settings.manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = settings.manifest_path.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    atomic_replace(tmp, settings.manifest_path)


def cleanup_old_generations(base_dir: Path, keep_gens: set[str]) -> None:
    """Elimina generaciones antiguas de índices tras publicar una nueva."""
    if not base_dir.exists():
        return
    for p in base_dir.iterdir():
        if p.is_dir() and p.name.startswith("gen_") and p.name not in keep_gens:
            try:
                shutil.rmtree(p)
            except OSError:
                pass


def run_index(settings: Settings, workers: int | None = None) -> dict:
    """
    Ejecuta INDEX() sobre todo el repositorio activo usando `workers` procesos.
    workers=1 ejecuta secuencialmente sin overhead de pool (útil como línea base).
    """
    t0 = time.perf_counter()
    ensure_directories(settings)
    init_db(settings.meta_db_path)

    files = list_files(settings.meta_db_path)
    if not files:
        return {"files_processed": 0, "duration_sec": 0.0, "entries_by_field": {}}

    n_workers = max(1, workers if workers is not None else (os.cpu_count() or 1))
    manifest = load_manifest(settings)
    next_gen = int(manifest.get("generation", 0)) + 1
    gen_name = f"gen_{next_gen:06d}"
    gen_dir = settings.index_dir / gen_name
    local_dir = gen_dir / "local"
    global_dir = gen_dir / "global"
    runs_dir = gen_dir / "runs"
    local_dir.mkdir(parents=True, exist_ok=True)
    global_dir.mkdir(parents=True, exist_ok=True)
    runs_dir.mkdir(parents=True, exist_ok=True)

    # Particionar en lotes equilibrados para workers y k-way merge
    num_batches = min(len(files), max(n_workers * 2, 1))
    batches: list[list[tuple[int, str]]] = [[] for _ in range(num_batches)]
    for i, fm in enumerate(files):
        batches[i % num_batches].append((fm.file_id, str(settings.repo_dir / fm.rel_path)))

    worker_args = [
        (b_idx, batch, str(local_dir), str(runs_dir), settings.io_block_size)
        for b_idx, batch in enumerate(batches)
        if batch
    ]

    if n_workers == 1:
        results = [_index_batch_worker(a) for a in worker_args]
    else:
        with ProcessPoolExecutor(max_workers=n_workers) as pool:
            results = list(pool.map(_index_batch_worker, worker_args))

    # K-way merge externo por campo indexado
    runs_by_field: dict[str, list[Path]] = {f: [] for f in INDEXED_FIELDS}
    all_meta_updates: list[tuple] = []
    for res in results:
        for field, rpath in res["run_paths"].items():
            runs_by_field[field].append(Path(rpath))
        all_meta_updates.extend(res["meta_updates"])

    entries_by_field: dict[str, int] = {}
    for field in INDEXED_FIELDS:
        entries_by_field[field] = kway_merge_global_files(
            runs_by_field[field], global_dir / f"{field}.idx"
        )

    # Eliminar directorio temporal de runs
    if runs_dir.exists():
        shutil.rmtree(runs_dir, ignore_errors=True)

    now_iso = utc_now_iso()
    with get_conn(settings.meta_db_path) as conn:
        conn.executemany(
            """
            UPDATE files SET
                size_bytes = ?,
                record_count = ?,
                deleted_count = ?,
                active_debt_count = ?,
                deleted_debt_count = ?,
                pending_amount = ?,
                index_state = 'ACTUALIZADO',
                last_operation = 'INDEX',
                updated_at = ?
            WHERE file_id = ?
            """,
            [(s, rc, dc, ad, dd, pa, now_iso, fid) for (fid, s, rc, dc, ad, dd, pa) in all_meta_updates],
        )

    new_manifest = {
        "generation": next_gen,
        "global_dir": f"{gen_name}/global",
        "local_dir": f"{gen_name}/local",
        "historico_gen": manifest.get("historico_gen", 0),
        "historico_dir": manifest.get("historico_dir", ""),
        "updated_at": now_iso,
    }
    save_manifest(settings, new_manifest)

    prev_gen_name = f"gen_{next_gen - 1:06d}" if next_gen > 1 else ""
    cleanup_old_generations(settings.index_dir, {gen_name, prev_gen_name})

    elapsed = time.perf_counter() - t0
    return {
        "files_processed": len(files),
        "workers": n_workers,
        "generation": next_gen,
        "entries_by_field": entries_by_field,
        "duration_sec": round(elapsed, 4),
    }


def rebuild_historico_index(settings: Settings, update_manifest: bool = True) -> dict:
    """Construye o actualiza los índices consultables en O(log n) sobre DATA_DIR/historico/."""
    hist_bin = historico_data_path(settings)
    manifest = load_manifest(settings)
    next_hgen = int(manifest.get("historico_gen", 0)) + 1
    gen_name = f"gen_{next_hgen:06d}"
    h_idx_dir = settings.historico_index_dir / gen_name
    h_idx_dir.mkdir(parents=True, exist_ok=True)

    entries: dict[str, list[tuple[bytes, int, int]]] = {f: [] for f in HISTORICO_FIELDS}
    archived_count = 0

    if hist_bin.exists():
        for offset, rec_type, _, _, fields in iter_records_buffered(
            hist_bin, block_size=settings.io_block_size
        ):
            if rec_type != REC_DEUDA:
                continue
            archived_count += 1
            for idx_name, val in extract_index_keys(rec_type, fields):
                if idx_name in entries and val:
                    entries[idx_name].append((normalize_key(val), 0, offset))

    counts: dict[str, int] = {}
    for field, items in entries.items():
        items.sort(key=lambda x: (x[0], x[1], x[2]))
        out_path = h_idx_dir / f"{field}.idx"
        tmp = out_path.with_suffix(".idx.tmp")
        with open(tmp, "wb") as f:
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
            os.fsync(f.fileno())
        atomic_replace(tmp, out_path)
        counts[field] = len(items)

    if update_manifest:
        manifest["historico_gen"] = next_hgen
        manifest["historico_dir"] = gen_name
        manifest["updated_at"] = utc_now_iso()
        save_manifest(settings, manifest)

    prev_hgen = f"gen_{next_hgen - 1:06d}" if next_hgen > 1 else ""
    cleanup_old_generations(settings.historico_index_dir, {gen_name, prev_hgen})
    return {
        "historico_gen": next_hgen,
        "historico_dir": gen_name,
        "archived_records": archived_count,
        "counts": counts,
    }


# ---------------------------------------------------------------------------
# Búsqueda binaria directa en disco O(log n) mediante seek()
# ---------------------------------------------------------------------------


def binary_search_exact(index_path: Path, key: str) -> list[tuple[int, int]]:
    """
    Búsqueda binaria directa sobre el archivo de índices .idx usando seek().
    Complejidad temporal: O(log n + k) donde k es la cantidad de coincidencias.
    """
    if not index_path.exists():
        return []
    target = normalize_key(key)
    results: list[tuple[int, int]] = []

    with open(index_path, "rb") as f:
        header = f.read(IDX_HEADER_SIZE)
        if len(header) < IDX_HEADER_SIZE:
            return []
        magic, _, _, count = IDX_HEADER_STRUCT.unpack(header)
        if magic != b"IX" or count == 0:
            return []

        lo, hi = 0, count
        while lo < hi:
            mid = (lo + hi) // 2
            f.seek(IDX_HEADER_SIZE + mid * GLOBAL_ENTRY_SIZE)
            raw = f.read(GLOBAL_ENTRY_SIZE)
            mid_key, _, _ = GLOBAL_ENTRY_STRUCT.unpack(raw)
            if mid_key < target:
                lo = mid + 1
            else:
                hi = mid

        pos = lo
        while pos < count:
            f.seek(IDX_HEADER_SIZE + pos * GLOBAL_ENTRY_SIZE)
            raw = f.read(GLOBAL_ENTRY_SIZE)
            k, fid, off = GLOBAL_ENTRY_STRUCT.unpack(raw)
            if k != target:
                break
            results.append((fid, off))
            pos += 1

    return results


def binary_search_range(index_path: Path, key_start: str, key_end: str) -> list[tuple[int, int]]:
    """
    Búsqueda binaria de rango [key_start, key_end] en O(log n + k) usando seek().
    Ideal para consultas por rango de fechas (YYYY-MM-DD).
    """
    if not index_path.exists():
        return []
    start_b = normalize_key(key_start)
    end_b = normalize_key(key_end)
    if start_b > end_b:
        return []

    results: list[tuple[int, int]] = []
    with open(index_path, "rb") as f:
        header = f.read(IDX_HEADER_SIZE)
        if len(header) < IDX_HEADER_SIZE:
            return []
        magic, _, _, count = IDX_HEADER_STRUCT.unpack(header)
        if magic != b"IX" or count == 0:
            return []

        lo, hi = 0, count
        while lo < hi:
            mid = (lo + hi) // 2
            f.seek(IDX_HEADER_SIZE + mid * GLOBAL_ENTRY_SIZE)
            raw = f.read(GLOBAL_ENTRY_SIZE)
            mid_key, _, _ = GLOBAL_ENTRY_STRUCT.unpack(raw)
            if mid_key < start_b:
                lo = mid + 1
            else:
                hi = mid

        pos = lo
        while pos < count:
            f.seek(IDX_HEADER_SIZE + pos * GLOBAL_ENTRY_SIZE)
            raw = f.read(GLOBAL_ENTRY_SIZE)
            k, fid, off = GLOBAL_ENTRY_STRUCT.unpack(raw)
            if k > end_b:
                break
            results.append((fid, off))
            pos += 1

    return results


def binary_search_local(local_index_path: Path, field: str, key: str) -> list[int]:
    """Búsqueda binaria O(log n) en el archivo de índice local F<id>.idx de una partición."""
    if not local_index_path.exists() or field not in INDEXED_FIELDS:
        return []
    field_idx = INDEXED_FIELDS.index(field)
    target = normalize_key(key)
    offsets: list[int] = []

    with open(local_index_path, "rb") as f:
        hdr = f.read(LOCAL_HEADER_SIZE)
        if len(hdr) < LOCAL_HEADER_SIZE:
            return []
        vals = LOCAL_HEADER_STRUCT.unpack(hdr)
        sec_offset = vals[field_idx * 2]
        count = vals[field_idx * 2 + 1]
        if count == 0:
            return []

        lo, hi = 0, count
        while lo < hi:
            mid = (lo + hi) // 2
            f.seek(sec_offset + mid * LOCAL_ENTRY_SIZE)
            raw = f.read(LOCAL_ENTRY_SIZE)
            mid_key, _ = LOCAL_ENTRY_STRUCT.unpack(raw)
            if mid_key < target:
                lo = mid + 1
            else:
                hi = mid

        pos = lo
        while pos < count:
            f.seek(sec_offset + pos * LOCAL_ENTRY_SIZE)
            raw = f.read(LOCAL_ENTRY_SIZE)
            k, off = LOCAL_ENTRY_STRUCT.unpack(raw)
            if k != target:
                break
            offsets.append(off)
            pos += 1

    return offsets


def _resolve_active_global_dir(settings: Settings) -> Path | None:
    manifest = load_manifest(settings)
    gdir = manifest.get("global_dir", "")
    if not gdir:
        return None
    p = settings.index_dir / gdir
    return p if p.exists() else None


def _resolve_historico_index_dir(settings: Settings) -> Path | None:
    manifest = load_manifest(settings)
    hdir = manifest.get("historico_dir", "")
    if not hdir:
        return None
    p = settings.historico_index_dir / hdir
    return p if p.exists() else None


def _build_file_map(settings: Settings) -> dict[int, Path]:
    files = list_files(settings.meta_db_path)
    return {fm.file_id: settings.repo_dir / fm.rel_path for fm in files}


def query_debts_by_index(
    settings: Settings,
    codigo: str | None = None,
    dni: str | None = None,
    concepto: str | None = None,
    estado: str | None = None,
    fecha_inicio: str | None = None,
    fecha_fin: str | None = None,
    include_historico: bool = False,
    limit: int = 200,
) -> dict:
    """
    Resuelve consultas en tiempo O(log n) usando los archivos de índices con seek().
    Soporta consulta por código de alumno, DNI, concepto, estado y rango de fechas,
    tanto en repositorio activo como en el histórico append-only.
    """
    t0 = time.perf_counter()
    gdir = _resolve_active_global_dir(settings)
    if gdir is None:
        return {
            "source": "index",
            "index_ready": False,
            "student": None,
            "active_debts": [],
            "historico_debts": [],
            "elapsed_ms": 0.0,
        }

    file_map = _build_file_map(settings)
    student_info: dict[str, str] | None = None

    # Resolver alumno por DNI o código si fue provisto
    resolved_codigo = codigo.strip() if codigo else None
    if dni and dni.strip():
        matches = binary_search_exact(gdir / "alumno_dni.idx", dni.strip())
        for fid, off in matches:
            fpath = file_map.get(fid)
            if fpath and fpath.exists():
                rec = read_record_at(fpath, off)
                if not rec.superseded:
                    student_info = rec.as_dict()
                    resolved_codigo = student_info["codigo"]
                    break
    elif resolved_codigo:
        matches = binary_search_exact(gdir / "alumno_codigo.idx", resolved_codigo)
        for fid, off in matches:
            fpath = file_map.get(fid)
            if fpath and fpath.exists():
                rec = read_record_at(fpath, off)
                if not rec.superseded:
                    student_info = rec.as_dict()
                    break

    def _fetch_from_index(idx_dir: Path, is_hist: bool) -> list[dict]:
        # Seleccionar el índice más selectivo disponible
        if resolved_codigo:
            locs = binary_search_exact(idx_dir / "deuda_alumno.idx", resolved_codigo)
        elif concepto and concepto.strip():
            locs = binary_search_exact(idx_dir / "deuda_concepto.idx", concepto.strip())
        elif estado and estado.strip():
            locs = binary_search_exact(idx_dir / "deuda_estado.idx", estado.strip())
        elif fecha_inicio or fecha_fin:
            f_start = (fecha_inicio or "0000-01-01").strip()
            f_end = (fecha_fin or "9999-12-31").strip()
            locs = binary_search_range(idx_dir / "deuda_fecha.idx", f_start, f_end)
        else:
            return []

        hist_path = historico_data_path(settings)
        out: list[dict] = []
        for fid, off in locs:
            fpath = hist_path if is_hist else file_map.get(fid)
            if fpath is None or not fpath.exists():
                continue
            rec = read_record_at(fpath, off)
            if not is_hist and rec.superseded:
                continue
            d = rec.as_dict()
            if resolved_codigo and d["alumno_codigo"].lower() != resolved_codigo.lower():
                continue
            if concepto and concepto.strip() and d["concepto"].lower() != concepto.strip().lower():
                continue
            if estado and estado.strip() and d["estado"].lower() != estado.strip().lower():
                continue
            if fecha_inicio and d["fecha_emision"] < fecha_inicio.strip():
                continue
            if fecha_fin and d["fecha_emision"] > fecha_fin.strip():
                continue
            d["file_id"] = fid
            d["offset"] = off
            d["deleted_flag"] = rec.deleted
            d["origen"] = "historico" if is_hist else "activo"
            out.append(d)
            if len(out) >= limit:
                break
        return out

    active_debts: list[dict] = []
    if not (dni and not resolved_codigo):
        active_debts = _fetch_from_index(gdir, is_hist=False)

    hist_debts: list[dict] = []
    if include_historico and not (dni and not resolved_codigo):
        hdir = _resolve_historico_index_dir(settings)
        if hdir is not None:
            hist_debts = _fetch_from_index(hdir, is_hist=True)

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "source": "index",
        "index_ready": True,
        "student": student_info,
        "active_debts": active_debts,
        "historico_debts": hist_debts,
        "elapsed_ms": round(elapsed_ms, 4),
    }


def sequential_scan_debts(
    settings: Settings,
    codigo: str | None = None,
    dni: str | None = None,
    concepto: str | None = None,
    estado: str | None = None,
    fecha_inicio: str | None = None,
    fecha_fin: str | None = None,
    limit: int = 200,
) -> dict:
    """
    Barrido secuencial completo de todos los archivos F1..FN (sin usar índices).
    Se utiliza como línea base en el benchmark para comparar contra O(log n).
    """
    t0 = time.perf_counter()
    files = list_files(settings.meta_db_path)

    target_codigo = codigo.strip().lower() if codigo and codigo.strip() else None
    target_dni = dni.strip().lower() if dni and dni.strip() else None
    student_info: dict[str, str] | None = None

    if target_dni and not target_codigo:
        for fm in files:
            fpath = settings.repo_dir / fm.rel_path
            for _, rtype, flags, _, fields in iter_records_buffered(fpath, block_size=settings.io_block_size):
                if rtype == REC_ALUMNO and not (flags & FLAG_SUPERSEDED):
                    if len(fields) > 1 and fields[1].lower() == target_dni:
                        target_codigo = fields[0].lower()
                        from core.lsdfms import fields_to_dict

                        student_info = fields_to_dict(REC_ALUMNO, fields)
                        break
            if target_codigo:
                break

    matches: list[dict] = []
    from core.lsdfms import fields_to_dict

    for fm in files:
        fpath = settings.repo_dir / fm.rel_path
        for off, rtype, flags, _, fields in iter_records_buffered(fpath, block_size=settings.io_block_size):
            if rtype == REC_ALUMNO and target_codigo and not student_info:
                if fields and fields[0].lower() == target_codigo:
                    student_info = fields_to_dict(REC_ALUMNO, fields)
            elif rtype == REC_DEUDA and not (flags & FLAG_SUPERSEDED):
                d = fields_to_dict(REC_DEUDA, fields)
                if target_codigo and d["alumno_codigo"].lower() != target_codigo:
                    continue
                if concepto and concepto.strip() and d["concepto"].lower() != concepto.strip().lower():
                    continue
                if estado and estado.strip() and d["estado"].lower() != estado.strip().lower():
                    continue
                if fecha_inicio and d["fecha_emision"] < fecha_inicio.strip():
                    continue
                if fecha_fin and d["fecha_emision"] > fecha_fin.strip():
                    continue
                d["file_id"] = fm.file_id
                d["offset"] = off
                d["deleted_flag"] = bool(flags & 0x01)
                d["origen"] = "activo"
                matches.append(d)
                if len(matches) >= limit:
                    break
        if len(matches) >= limit:
            break

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "source": "sequential_scan",
        "student": student_info,
        "active_debts": matches,
        "elapsed_ms": round(elapsed_ms, 4),
    }
