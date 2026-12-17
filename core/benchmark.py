"""
Suite de Benchmarking según la metodología de Himanshu Sharma (2019).

Paper de referencia obligatorio:
Himanshu Sharma, "High Performance Computing in Cloud Environment",
International Journal of Computer Engineering and Technology (IJCET),
10(5), 2019, pp. 183-210.

Métricas y metodología implementadas:
- Sec. 3.1: Línea base secuencial, pruebas de carga y pruebas de escalabilidad
  variando procesos p in {1, 2, 4, ..., N} donde N = os.cpu_count().
- Sec. 3.2: Throughput (registros/s), I/O Throughput (MB/s), latencia,
  eficiencia de escalabilidad (speedup / procesos) y tasa de utilización
  = (tiempo activo / tiempo disponible) * 100.
- Sec. 3.4: Speedup = tiempo secuencial / tiempo paralelo.
- Comparación de estrategias:
  1) PACK() + INDEX() por separado (secuencial y paralelo).
  2) INDEXPACK() secuencial (1 proceso).
  3) INDEXPACK() paralelo (2, 4, ..., N procesos).
- Comparación de consulta: búsqueda binaria por índice O(log n) vs barrido secuencial.
- Promedio de 3 repeticiones por configuración y exportación a JSON y CSV.
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from core.config import Settings, ensure_directories, get_settings
from core.index import (
    INDEXED_FIELDS,
    _index_batch_worker,
    kway_merge_global_files,
    query_debts_by_index,
    run_index,
    sequential_scan_debts,
)
from core.indexpack import _indexpack_batch_worker, rebuild_historico_index, save_manifest
from core.lsdfms import historico_data_path
from core.metadata import get_conn, list_files, utc_now_iso
from core.pack import _pack_batch_worker
from scripts.generate_data import generate_dataset


def process_counts_up_to_cpu() -> list[int]:
    """Devuelve [1, 2, 4, ..., N] donde N = os.cpu_count()."""
    max_cpus = max(1, os.cpu_count() or 1)
    counts = []
    p = 1
    while p < max_cpus:
        counts.append(p)
        p *= 2
    if max_cpus not in counts:
        counts.append(max_cpus)
    return counts


def _timed_pack_worker(args: tuple) -> tuple[list[tuple], float]:
    t0 = time.perf_counter()
    res = _pack_batch_worker(args)
    return res, time.perf_counter() - t0


def _timed_index_worker(args: tuple) -> tuple[dict, float]:
    t0 = time.perf_counter()
    res = _index_batch_worker(args)
    return res, time.perf_counter() - t0


def _timed_indexpack_worker(args: tuple) -> tuple[dict, float]:
    t0 = time.perf_counter()
    res = _indexpack_batch_worker(args)
    return res, time.perf_counter() - t0


def _measure_pack_plus_index(work_settings: Settings, workers: int) -> dict:
    """Ejecuta PACK() seguido de INDEX() midiendo tiempo pared y tiempo activo de workers."""
    files = list_files(work_settings.meta_db_path)
    num_batches = min(len(files), max(workers * 2, 1))
    batches: list[list[tuple[int, str]]] = [[] for _ in range(num_batches)]
    for i, fm in enumerate(files):
        batches[i % num_batches].append((fm.file_id, str(work_settings.repo_dir / fm.rel_path)))

    # Fase 1: PACK()
    t0 = time.perf_counter()
    pack_args = [(batch, work_settings.io_block_size) for batch in batches if batch]
    if workers == 1:
        pack_out = [_timed_pack_worker(a) for a in pack_args]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            pack_out = list(pool.map(_timed_pack_worker, pack_args))

    active_sec = sum(dt for _, dt in pack_out)

    # Fase 2: INDEX()
    gen_dir = work_settings.index_dir / "gen_000001"
    local_dir = gen_dir / "local"
    global_dir = gen_dir / "global"
    runs_dir = gen_dir / "runs"
    for d in (local_dir, global_dir, runs_dir):
        d.mkdir(parents=True, exist_ok=True)

    idx_args = [
        (b_idx, batch, str(local_dir), str(runs_dir), work_settings.io_block_size)
        for b_idx, batch in enumerate(batches)
        if batch
    ]
    if workers == 1:
        idx_out = [_timed_index_worker(a) for a in idx_args]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            idx_out = list(pool.map(_timed_index_worker, idx_args))

    active_sec += sum(dt for _, dt in idx_out)

    t_merge0 = time.perf_counter()
    runs_by_field: dict[str, list[Path]] = {f: [] for f in INDEXED_FIELDS}
    for res, _ in idx_out:
        for field, rpath in res["run_paths"].items():
            runs_by_field[field].append(Path(rpath))
    for field in INDEXED_FIELDS:
        kway_merge_global_files(runs_by_field[field], global_dir / f"{field}.idx")
    active_sec += time.perf_counter() - t_merge0

    wall_sec = time.perf_counter() - t0
    return {"wall_sec": wall_sec, "active_sec": active_sec}


def _measure_indexpack(work_settings: Settings, workers: int) -> dict:
    """Ejecuta INDEXPACK() en una sola pasada midiendo tiempo pared y tiempo activo."""
    files = list_files(work_settings.meta_db_path)
    num_batches = min(len(files), max(workers * 2, 1))
    batches: list[list[tuple[int, str]]] = [[] for _ in range(num_batches)]
    for i, fm in enumerate(files):
        batches[i % num_batches].append((fm.file_id, str(work_settings.repo_dir / fm.rel_path)))

    gen_dir = work_settings.index_dir / "gen_000001"
    local_dir = gen_dir / "local"
    global_dir = gen_dir / "global"
    runs_dir = gen_dir / "runs"
    hist_stage_dir = work_settings.historico_dir / ".stage_bench"
    for d in (local_dir, global_dir, runs_dir, hist_stage_dir):
        d.mkdir(parents=True, exist_ok=True)

    args = [
        (b_idx, batch, str(local_dir), str(runs_dir), str(hist_stage_dir), work_settings.io_block_size)
        for b_idx, batch in enumerate(batches)
        if batch
    ]

    t0 = time.perf_counter()
    if workers == 1:
        out = [_timed_indexpack_worker(a) for a in args]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            out = list(pool.map(_timed_indexpack_worker, args))

    active_sec = sum(dt for _, dt in out)

    t_post0 = time.perf_counter()
    runs_by_field: dict[str, list[Path]] = {f: [] for f in INDEXED_FIELDS}
    hist_bin = historico_data_path(work_settings)
    with open(hist_bin, "ab") as hist_out:
        for res, _ in out:
            for field, rpath in res["run_paths"].items():
                runs_by_field[field].append(Path(rpath))
            stage_p = Path(res["hist_stage_path"])
            if stage_p.exists() and stage_p.stat().st_size > 0:
                with open(stage_p, "rb") as sf:
                    while True:
                        chunk = sf.read(work_settings.io_block_size)
                        if not chunk:
                            break
                        hist_out.write(chunk)
        hist_out.flush()
        os.fsync(hist_out.fileno())

    for field in INDEXED_FIELDS:
        kway_merge_global_files(runs_by_field[field], global_dir / f"{field}.idx")

    h_info = rebuild_historico_index(work_settings, update_manifest=False)
    save_manifest(
        work_settings,
        {
            "generation": 1,
            "global_dir": "gen_000001/global",
            "local_dir": "gen_000001/local",
            "historico_gen": h_info["historico_gen"],
            "historico_dir": h_info["historico_dir"],
            "updated_at": utc_now_iso(),
        },
    )
    active_sec += time.perf_counter() - t_post0
    wall_sec = time.perf_counter() - t0
    return {"wall_sec": wall_sec, "active_sec": active_sec}


def run_benchmark_suite(
    settings: Settings,
    num_files: int = 300,
    num_students: int = 6000,
    debts_per_student: int = 3,
    cancelled_ratio: float = 0.35,
    repeats: int = 3,
    seed: int = 42,
    verbose: bool = False,
) -> dict:
    """
    Ejecuta la matriz completa de benchmark promediando `repeats` repeticiones:
    - PACK() + INDEX() (1 proceso y N procesos)
    - INDEXPACK() secuencial (1 proceso)
    - INDEXPACK() paralelo (2, 4, ..., N procesos)
    - Búsqueda por índice O(log n) vs barrido secuencial completo.
    """
    ensure_directories(settings)
    bench_root = settings.benchmark_dir / "sandbox"
    if bench_root.exists():
        shutil.rmtree(bench_root)
    bench_root.mkdir(parents=True, exist_ok=True)

    baseline_dir = bench_root / "baseline"
    work_dir = bench_root / "work"
    baseline_settings = get_settings(baseline_dir)

    gen_stats = generate_dataset(
        settings=baseline_settings,
        num_files=num_files,
        num_students=num_students,
        debts_per_student=debts_per_student,
        cancelled_ratio=cancelled_ratio,
        seed=seed,
        clean=True,
    )

    total_bytes = int(gen_stats["total_bytes"])
    total_mb = total_bytes / (1024 * 1024)
    total_records = int(gen_stats["total_records"])

    proc_counts = process_counts_up_to_cpu()
    max_procs = proc_counts[-1]

    configs: list[tuple[str, str, int]] = [
        ("PACK+INDEX (secuencial)", "pack_index", 1),
    ]
    if max_procs > 1:
        configs.append((f"PACK+INDEX ({max_procs} procesos)", "pack_index", max_procs))
    for p in proc_counts:
        label = "INDEXPACK (secuencial)" if p == 1 else f"INDEXPACK ({p} procesos)"
        configs.append((label, "indexpack", p))

    raw_trials: list[dict] = []
    aggregated: list[dict] = []

    for label, mode, procs in configs:
        wall_times: list[float] = []
        active_times: list[float] = []

        for rep in range(1, repeats + 1):
            if work_dir.exists():
                shutil.rmtree(work_dir)
            shutil.copytree(baseline_dir, work_dir)
            work_settings = get_settings(work_dir)

            if mode == "pack_index":
                m = _measure_pack_plus_index(work_settings, workers=procs)
            else:
                m = _measure_indexpack(work_settings, workers=procs)

            wall_times.append(m["wall_sec"])
            active_times.append(m["active_sec"])
            if verbose:
                print(
                    f"  [{label}] rep {rep}/{repeats}: wall={m['wall_sec']:.4f}s active={m['active_sec']:.4f}s",
                    flush=True,
                )
            raw_trials.append(
                {
                    "strategy": label,
                    "mode": mode,
                    "processes": procs,
                    "repeat": rep,
                    "wall_sec": round(m["wall_sec"], 4),
                    "active_sec": round(m["active_sec"], 4),
                }
            )

        avg_wall = sum(wall_times) / len(wall_times)
        avg_active = sum(active_times) / len(active_times)
        io_throughput_mbs = total_mb / avg_wall if avg_wall > 0 else 0.0
        rec_throughput = total_records / avg_wall if avg_wall > 0 else 0.0
        avail_time = avg_wall * procs
        utilization_pct = min(100.0, (avg_active / avail_time) * 100.0) if avail_time > 0 else 0.0

        aggregated.append(
            {
                "strategy": label,
                "mode": mode,
                "processes": procs,
                "repeats": repeats,
                "avg_time_sec": round(avg_wall, 4),
                "min_time_sec": round(min(wall_times), 4),
                "max_time_sec": round(max(wall_times), 4),
                "avg_active_sec": round(avg_active, 4),
                "io_throughput_mb_s": round(io_throughput_mbs, 4),
                "records_per_sec": round(rec_throughput, 2),
                "utilization_pct": round(utilization_pct, 2),
                "speedup": 1.0,
                "efficiency": 1.0,
                "speedup_vs_pack_index_seq": 1.0,
            }
        )

    # Calcular Speedup y Eficiencia según Sharma (2019) Sec. 3.2 y 3.4
    t_pack_idx_seq = next(
        (r["avg_time_sec"] for r in aggregated if r["mode"] == "pack_index" and r["processes"] == 1),
        1.0,
    )
    t_ipack_seq = next(
        (r["avg_time_sec"] for r in aggregated if r["mode"] == "indexpack" and r["processes"] == 1),
        t_pack_idx_seq,
    )

    for r in aggregated:
        base_t = t_pack_idx_seq if r["mode"] == "pack_index" else t_ipack_seq
        sp = base_t / r["avg_time_sec"] if r["avg_time_sec"] > 0 else 0.0
        eff = sp / r["processes"] if r["processes"] > 0 else 0.0
        sp_vs_pi = t_pack_idx_seq / r["avg_time_sec"] if r["avg_time_sec"] > 0 else 0.0
        r["speedup"] = round(sp, 4)
        r["efficiency"] = round(eff, 4)
        r["speedup_vs_pack_index_seq"] = round(sp_vs_pi, 4)

    # Benchmark de búsqueda: Índice O(log n) vs Barrido Secuencial Completo
    # Indexar baseline_settings ahora (fuera de las pruebas de compactación)
    run_index(baseline_settings, workers=max(1, os.cpu_count() or 1))
    sample_idx = min(num_students - 1, 498)
    sample_codigo = f"{2020 + (sample_idx % 6)}{sample_idx + 1:06d}"
    idx_times: list[float] = []
    seq_times: list[float] = []
    idx_hits = 0
    seq_hits = 0
    for _ in range(repeats):
        ri = query_debts_by_index(baseline_settings, codigo=sample_codigo)
        idx_times.append(ri["elapsed_ms"])
        idx_hits = len(ri["active_debts"])

        rs = sequential_scan_debts(baseline_settings, codigo=sample_codigo)
        seq_times.append(rs["elapsed_ms"])
        seq_hits = len(rs["active_debts"])

    avg_idx_ms = sum(idx_times) / len(idx_times)
    avg_seq_ms = sum(seq_times) / len(seq_times)
    search_speedup = avg_seq_ms / avg_idx_ms if avg_idx_ms > 0 else 0.0

    # Limpiar sandbox temporal del benchmark
    shutil.rmtree(bench_root, ignore_errors=True)

    report = {
        "generated_at": utc_now_iso(),
        "cpu_count": os.cpu_count() or 1,
        "dataset": {
            "num_files": num_files,
            "num_students": num_students,
            "debts_per_student": debts_per_student,
            "cancelled_ratio": cancelled_ratio,
            "seed": seed,
            "total_records": total_records,
            "total_deleted_records": int(gen_stats["total_deleted_records"]),
            "active_debts": int(gen_stats["active_debts"]),
            "deleted_debts": int(gen_stats["deleted_debts"]),
            "pending_amount": float(gen_stats["pending_amount"]),
            "total_bytes": total_bytes,
            "total_mb": round(total_mb, 4),
        },
        "repeats": repeats,
        "results": aggregated,
        "raw_trials": raw_trials,
        "search_comparison": {
            "query_codigo": sample_codigo,
            "index_hits": idx_hits,
            "sequential_hits": seq_hits,
            "avg_index_search_ms": round(avg_idx_ms, 4),
            "avg_sequential_scan_ms": round(avg_seq_ms, 4),
            "search_speedup": round(search_speedup, 2),
        },
    }

    json_path = settings.benchmark_dir / "latest_benchmark.json"
    csv_path = settings.benchmark_dir / "latest_benchmark.csv"

    with open(json_path, "w", encoding="utf-8") as jf:
        json.dump(report, jf, indent=2)

    fieldnames = [
        "strategy",
        "mode",
        "processes",
        "repeats",
        "avg_time_sec",
        "min_time_sec",
        "max_time_sec",
        "avg_active_sec",
        "speedup",
        "efficiency",
        "speedup_vs_pack_index_seq",
        "io_throughput_mb_s",
        "records_per_sec",
        "utilization_pct",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as cf:
        writer = csv.DictWriter(cf, fieldnames=fieldnames)
        writer.writeheader()
        for row in aggregated:
            writer.writerow({k: row[k] for k in fieldnames})

    return report
