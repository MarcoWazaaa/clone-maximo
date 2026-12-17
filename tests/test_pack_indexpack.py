"""
Pruebas de invariantes críticos de PACK() e INDEXPACK():
1. No pierden deudas vigentes.
2. Las deudas canceladas quedan archivadas en DATA_DIR/historico/ y consultables por índice.
3. Equivalencia exacta entre INDEXPACK() y PACK() + INDEX().
4. Equivalencia exacta entre ejecución secuencial (workers=1) y paralela (workers=2+).
"""

from __future__ import annotations

import shutil
from pathlib import Path

from core.config import get_settings
from core.index import INDEXED_FIELDS, load_manifest, query_debts_by_index, run_index
from core.indexpack import run_indexpack
from core.lsdfms import FLAG_DELETED, REC_DEUDA, historico_data_path, iter_records_buffered
from core.metadata import list_files
from core.pack import run_pack
from scripts.generate_data import generate_dataset


def _collect_all_active_records(settings) -> list[tuple[int, int, str, bytes]]:
    out = []
    for fm in list_files(settings.meta_db_path):
        fpath = settings.repo_dir / fm.rel_path
        for off, rtype, flags, raw, _ in iter_records_buffered(fpath):
            assert not (flags & FLAG_DELETED)
            out.append((fm.file_id, off, rtype, raw))
    return out


def test_indexpack_preserves_active_archives_cancelled_and_matches_pack_plus_index(tmp_path: Path) -> None:
    dir_base = tmp_path / "base"
    dir_pi = tmp_path / "pack_index"
    dir_ip_seq = tmp_path / "ipack_seq"
    dir_ip_par = tmp_path / "ipack_par"

    s_base = get_settings(dir_base)
    gen = generate_dataset(
        settings=s_base,
        num_files=24,
        num_students=160,
        debts_per_student=3,
        cancelled_ratio=0.40,
        seed=77,
    )
    expected_active_debts = gen["active_debts"]
    expected_cancelled_debts = gen["deleted_debts"]
    assert expected_cancelled_debts > 0

    shutil.copytree(dir_base, dir_pi)
    shutil.copytree(dir_base, dir_ip_seq)
    shutil.copytree(dir_base, dir_ip_par)

    # 1) PACK() + INDEX()
    s_pi = get_settings(dir_pi)
    run_pack(s_pi, workers=2)
    run_index(s_pi, workers=2)

    # 2) INDEXPACK() secuencial (1 proceso)
    s_seq = get_settings(dir_ip_seq)
    res_seq = run_indexpack(s_seq, workers=1)

    # 3) INDEXPACK() paralelo (2 procesos)
    s_par = get_settings(dir_ip_par)
    res_par = run_indexpack(s_par, workers=2)

    assert res_seq["archived_debts"] == expected_cancelled_debts
    assert res_par["archived_debts"] == expected_cancelled_debts

    # Verificar que no se perdió ninguna deuda vigente
    recs_pi = _collect_all_active_records(s_pi)
    recs_seq = _collect_all_active_records(s_seq)
    recs_par = _collect_all_active_records(s_par)

    assert recs_seq == recs_pi
    assert recs_par == recs_pi

    active_debts_after = [r for r in recs_par if r[2] == REC_DEUDA]
    assert len(active_debts_after) == expected_active_debts

    # Verificar igualdad byte a byte de los archivos globales de índice entre PACK+INDEX, seq y par
    m_pi = load_manifest(s_pi)
    m_seq = load_manifest(s_seq)
    m_par = load_manifest(s_par)

    for field in INDEXED_FIELDS:
        b_pi = (s_pi.index_dir / m_pi["global_dir"] / f"{field}.idx").read_bytes()
        b_seq = (s_seq.index_dir / m_seq["global_dir"] / f"{field}.idx").read_bytes()
        b_par = (s_par.index_dir / m_par["global_dir"] / f"{field}.idx").read_bytes()
        assert b_seq == b_pi, f"Diferencia en índice {field} entre INDEXPACK seq y PACK+INDEX"
        assert b_par == b_pi, f"Diferencia en índice {field} entre INDEXPACK par y PACK+INDEX"

    # Verificar histórico append-only y su consultabilidad por índice O(log n)
    hist_records = list(iter_records_buffered(historico_data_path(s_par)))
    assert len(hist_records) == expected_cancelled_debts
    assert all(r[1] == REC_DEUDA for r in hist_records)

    q_hist = query_debts_by_index(s_par, estado="cancelada", include_historico=True, limit=500)
    assert len(q_hist["active_debts"]) == 0
    assert len(q_hist["historico_debts"]) == expected_cancelled_debts
