"""Pruebas de indexación paralela, k-way merge y búsqueda binaria O(log n)."""

from __future__ import annotations

from pathlib import Path

from core.config import get_settings
from core.index import (
    binary_search_exact,
    binary_search_local,
    binary_search_range,
    load_manifest,
    query_debts_by_index,
    run_index,
    sequential_scan_debts,
)
from scripts.generate_data import generate_dataset


def test_binary_search_and_range_queries(tmp_path: Path) -> None:
    settings = get_settings(tmp_path)
    generate_dataset(
        settings=settings,
        num_files=25,
        num_students=120,
        debts_per_student=3,
        cancelled_ratio=0.30,
        seed=123,
    )
    idx_res = run_index(settings, workers=2)
    assert idx_res["files_processed"] == 25

    manifest = load_manifest(settings)
    gdir = settings.index_dir / manifest["global_dir"]
    ldir = settings.index_dir / manifest["local_dir"]

    # Búsqueda exacta por código y DNI debe coincidir con barrido secuencial
    target_codigo = "2020000001"
    by_idx = query_debts_by_index(settings, codigo=target_codigo)
    by_seq = sequential_scan_debts(settings, codigo=target_codigo)

    assert by_idx["student"] is not None
    assert by_idx["student"]["codigo"] == target_codigo
    assert {d["id"] for d in by_idx["active_debts"]} == {d["id"] for d in by_seq["active_debts"]}

    # Búsqueda por DNI
    target_dni = by_idx["student"]["dni"]
    by_dni = query_debts_by_index(settings, dni=target_dni)
    assert by_dni["student"]["codigo"] == target_codigo
    assert {d["id"] for d in by_dni["active_debts"]} == {d["id"] for d in by_idx["active_debts"]}

    # Búsqueda por concepto y por estado
    by_concept = query_debts_by_index(settings, concepto="Carnet universitario", limit=500)
    seq_concept = sequential_scan_debts(settings, concepto="Carnet universitario", limit=500)
    assert {d["id"] for d in by_concept["active_debts"]} == {d["id"] for d in seq_concept["active_debts"]}

    by_state = query_debts_by_index(settings, estado="pendiente", limit=500)
    assert len(by_state["active_debts"]) > 0
    assert all(d["estado"] == "pendiente" for d in by_state["active_debts"])

    # Búsqueda binaria por rango de fechas
    locs_range = binary_search_range(gdir / "deuda_fecha.idx", "2024-06-01", "2024-12-31")
    seq_range = sequential_scan_debts(
        settings, fecha_inicio="2024-06-01", fecha_fin="2024-12-31", limit=1000
    )
    assert len(locs_range) == len(seq_range["active_debts"])

    # Verificar también búsqueda binaria en índice local de la partición 1
    local_hits = binary_search_local(ldir / "F0001.idx", "alumno_codigo", target_codigo)
    assert len(local_hits) == 1
    global_hits = binary_search_exact(gdir / "alumno_codigo.idx", target_codigo)
    assert len(global_hits) == 1
    assert global_hits[0] == (1, local_hits[0])
