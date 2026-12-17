"""Pruebas de formato binario variable, acceso directo por offset y lectura por bloques."""

from __future__ import annotations

from pathlib import Path

from core.lsdfms import (
    FLAG_ACTIVE,
    FLAG_DELETED,
    REC_ALUMNO,
    REC_DEUDA,
    REC_PAGO,
    append_records,
    cancel_debt_record,
    encode_record,
    iter_records_buffered,
    read_record_at,
)


def test_variable_record_roundtrip_and_seek(tmp_path: Path) -> None:
    bin_path = tmp_path / "F0001.bin"

    rec_a = encode_record(
        REC_ALUMNO,
        ["2021000001", "90000001", "Quispe Flores, Ana", "ING_SISTEMAS", "7", ""],
        flags=FLAG_ACTIVE,
    )
    rec_d1 = encode_record(
        REC_DEUDA,
        [
            "D-00000001",
            "2021000001",
            "Carnet universitario",
            "22.50",
            "2025-03-10",
            "2025-04-10",
            "pendiente",
            "Observacion variable larga con acentos: áéíóú ñ y texto adicional.",
            "",
        ],
        flags=FLAG_ACTIVE,
    )
    rec_d2 = encode_record(
        REC_DEUDA,
        [
            "D-00000002",
            "2021000001",
            "Multa electoral consejo universitario",
            "60.00",
            "2025-05-01",
            "2025-06-01",
            "cancelada",
            "",
            "RES-DEC-2025-0088",
        ],
        flags=FLAG_DELETED,
    )
    rec_p = encode_record(
        REC_PAGO,
        ["P-00000001", "D-00000001", "22.50", "2025-03-15", "BOL-2025-0001"],
        flags=FLAG_ACTIVE,
    )

    offsets = append_records(bin_path, [rec_a, rec_d1, rec_d2, rec_p])
    assert len(offsets) == 4
    assert offsets[0] == 0
    assert offsets[1] == len(rec_a)

    # Acceso directo (seek)
    r_d1 = read_record_at(bin_path, offsets[1])
    assert r_d1.rec_type == REC_DEUDA
    assert not r_d1.deleted
    assert r_d1.as_dict()["observacion"].startswith("Observacion variable larga")

    r_d2 = read_record_at(bin_path, offsets[2])
    assert r_d2.rec_type == REC_DEUDA
    assert r_d2.deleted
    assert r_d2.as_dict()["resolucion"] == "RES-DEC-2025-0088"

    # Lectura por bloques pequeños (forzando fragmentación de registros entre bloques)
    scanned = list(iter_records_buffered(bin_path, block_size=17))
    assert len(scanned) == 4
    assert [s[0] for s in scanned] == offsets
    assert scanned[0][4][5] == ""  # correo vacío opcional
    assert scanned[3][1] == REC_PAGO


def test_cancel_debt_inplace_and_with_resolution(tmp_path: Path) -> None:
    bin_path = tmp_path / "F0002.bin"
    raw1 = encode_record(
        REC_DEUDA,
        ["D-1", "2021000001", "Carnet universitario", "20.00", "2025-01-01", "2025-02-01", "pendiente", "", ""],
    )
    raw2 = encode_record(
        REC_DEUDA,
        ["D-2", "2021000001", "Derecho de laboratorio", "45.00", "2025-01-05", "2025-02-05", "pendiente", "", ""],
    )
    [off1, off2] = append_records(bin_path, [raw1, raw2])

    # Cancelación por pago sin cambiar resolución/observación -> in-place
    res1 = cancel_debt_record(
        bin_path, off1, pago_fields=["P-1", "D-1", "20.00", "2025-01-10", "BOL-1"]
    )
    assert res1["deuda_offset"] == off1
    r1 = read_record_at(bin_path, off1)
    assert r1.deleted
    assert r1.as_dict()["estado"] == "cancelada"

    # Cancelación por exoneración con resolución -> marca superseded y anexa nueva cancelada
    res2 = cancel_debt_record(bin_path, off2, pago_fields=None, resolucion="RES-DEC-2025-999")
    assert res2["deuda_offset"] != off2
    r2_old = read_record_at(bin_path, off2)
    assert r2_old.deleted and r2_old.superseded
    r2_new = read_record_at(bin_path, int(res2["deuda_offset"]))
    assert r2_new.deleted and not r2_new.superseded
    assert r2_new.as_dict()["resolucion"] == "RES-DEC-2025-999"
