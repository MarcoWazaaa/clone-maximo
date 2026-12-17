"""
Generador sintético reproducible de datos universitarios para el LSDFMS.

IMPORTANTE: Todos los datos generados (nombres, DNI, códigos, correos,
comprobantes y resoluciones) son 100% sintéticos y generados algorítmicamente
a partir de una semilla fija. Nunca utiliza datos reales de alumnos.

Particiona el repositorio en N archivos configurables (3000 por defecto)
por escuela, periodo y lote para explotar localidad de datos (Sharma 2019,
Sec. 4.4 y 7.2).
"""

from __future__ import annotations

import argparse
import random
import shutil
import time
from datetime import date, timedelta
from pathlib import Path

from core.config import Settings, ensure_directories, get_settings
from core.lsdfms import (
    FLAG_ACTIVE,
    FLAG_DELETED,
    REC_ALUMNO,
    REC_DEUDA,
    REC_PAGO,
    encode_record,
)
from core.metadata import (
    clear_files_table,
    init_db,
    set_historico_count,
    upsert_files_bulk,
    utc_now_iso,
)

ESCUELAS = (
    "ING_SISTEMAS",
    "ING_CIVIL",
    "ING_INDUSTRIAL",
    "ING_ELECTRONICA",
    "ARQUITECTURA",
    "CIENCIAS",
)

PERIODOS = ("2024-1", "2024-2", "2025-1", "2025-2", "2026-1")

NOMBRES = (
    "Ana", "Luis", "Carlos", "Maria", "Jorge", "Elena", "Diego", "Sofia",
    "Mateo", "Lucia", "Pedro", "Valeria", "Andres", "Camila", "Javier", "Paula",
    "Fernando", "Daniela", "Ricardo", "Gabriela",
)

APELLIDOS = (
    "Quispe", "Mamani", "Flores", "Rojas", "Vargas", "Castillo", "Mendoza", "Torres",
    "Salazar", "Paredes", "Guzman", "Chavez", "Huaman", "Reyes", "Navarro", "Morales",
    "Ortiz", "Delgado", "Campos", "Silva",
)

CONCEPTOS_BASE = (
    ("Carnet universitario", 18.0, 26.0),
    ("Multa electoral consejo universitario", 45.0, 80.0),
    ("Biblioteca - mora devolucion", 10.0, 35.0),
    ("Constancia de estudios", 15.0, 30.0),
    ("Certificado de notas", 25.0, 50.0),
    ("Derecho de laboratorio", 30.0, 65.0),
)

OBSERVACIONES_OPCIONALES = (
    "",
    "",
    "Registro generado en ventanilla academica.",
    "Validado por unidad de economia de la facultad con verificacion de tasa vigente.",
    "Pendiente de regularizacion antes de matricula regular del ciclo academico.",
)


def generate_dataset(
    settings: Settings,
    num_files: int | None = None,
    num_students: int = 12000,
    debts_per_student: int = 3,
    cancelled_ratio: float = 0.35,
    seed: int = 42,
    clean: bool = True,
) -> dict:
    """
    Genera un repositorio LSDFMS particionado en `num_files` archivos binarios.
    """
    t0 = time.perf_counter()
    target_files = num_files if num_files is not None else settings.default_num_files
    if target_files < 1:
        raise ValueError("num_files debe ser >= 1")
    if not (0.0 <= cancelled_ratio <= 1.0):
        raise ValueError("cancelled_ratio debe estar entre 0.0 y 1.0")

    if clean:
        for d in (settings.repo_dir, settings.index_dir, settings.historico_dir):
            if d.exists():
                shutil.rmtree(d)

    ensure_directories(settings)
    init_db(settings.meta_db_path)
    if clean:
        clear_files_table(settings.meta_db_path)
        set_historico_count(settings.meta_db_path, 0)

    rng = random.Random(seed)
    now_iso = utc_now_iso()

    # Definir metadatos de particiones F1..FN por (escuela, periodo, lote)
    partitions: list[tuple[int, str, str, int, str, Path]] = []
    lote_counter: dict[tuple[str, str], int] = {}
    combos = [(e, p) for e in ESCUELAS for p in PERIODOS]
    for idx in range(target_files):
        file_id = idx + 1
        escuela, periodo = combos[idx % len(combos)]
        lote = lote_counter.get((escuela, periodo), 0) + 1
        lote_counter[(escuela, periodo)] = lote
        file_name = f"F{file_id:04d}_{escuela}_{periodo}_L{lote:03d}.bin"
        rel_path = f"{escuela}/{periodo}/{file_name}"
        abs_path = settings.repo_dir / escuela / periodo / file_name
        abs_path.parent.mkdir(parents=True, exist_ok=True)
        partitions.append((file_id, escuela, periodo, lote, rel_path, abs_path))

    # Buffers por partición para escritura eficiente sin mantener N file descriptors abiertos
    buffers: list[list[bytes]] = [[] for _ in range(target_files)]
    stats = [
        {
            "records": 0,
            "deleted": 0,
            "active_debts": 0,
            "deleted_debts": 0,
            "pending_amount": 0.0,
        }
        for _ in range(target_files)
    ]

    base_date = date(2024, 3, 1)
    debt_seq = 1
    pago_seq = 1

    for s_idx in range(num_students):
        part_idx = s_idx % target_files
        _, escuela, periodo, _, _, _ = partitions[part_idx]

        codigo = f"{2020 + (s_idx % 6)}{s_idx + 1:06d}"
        dni = f"{90000000 + s_idx:08d}"  # Rango sintético >= 90,000,000
        nombre = f"{rng.choice(APELLIDOS)} {rng.choice(APELLIDOS)}, {rng.choice(NOMBRES)}"
        ciclo = str((s_idx % 10) + 1)
        correo = f"est{codigo}@facultad.sintetica.edu" if rng.random() > 0.2 else ""

        buffers[part_idx].append(
            encode_record(REC_ALUMNO, [codigo, dni, nombre, escuela, ciclo, correo], flags=FLAG_ACTIVE)
        )
        stats[part_idx]["records"] += 1

        # Variación realista en cantidad de deudas (entre 1 y debts_per_student + 1)
        n_debts = max(1, debts_per_student + (1 if rng.random() < 0.25 else 0) - (1 if rng.random() < 0.25 else 0))
        for _ in range(n_debts):
            concepto, min_m, max_m = rng.choice(CONCEPTOS_BASE)
            monto_val = round(rng.uniform(min_m, max_m), 2)
            monto_str = f"{monto_val:.2f}"
            emision = base_date + timedelta(days=rng.randint(0, 720))
            vencimiento = emision + timedelta(days=rng.randint(15, 90))
            is_cancelled = rng.random() < cancelled_ratio
            obs = rng.choice(OBSERVACIONES_OPCIONALES)

            deuda_id = f"D-{debt_seq:08d}"
            debt_seq += 1

            if is_cancelled:
                is_exoneration = rng.random() < 0.20
                resolucion = f"RES-DEC-{emision.year}-{rng.randint(100, 9999):04d}" if is_exoneration else ""
                buffers[part_idx].append(
                    encode_record(
                        REC_DEUDA,
                        [
                            deuda_id,
                            codigo,
                            concepto,
                            monto_str,
                            emision.isoformat(),
                            vencimiento.isoformat(),
                            "cancelada",
                            obs,
                            resolucion,
                        ],
                        flags=FLAG_DELETED,
                    )
                )
                stats[part_idx]["records"] += 1
                stats[part_idx]["deleted"] += 1
                stats[part_idx]["deleted_debts"] += 1

                if not is_exoneration:
                    pago_id = f"P-{pago_seq:08d}"
                    pago_seq += 1
                    pago_fecha = emision + timedelta(days=rng.randint(1, 30))
                    comprobante = f"BOL-{pago_fecha.year}-{pago_seq:07d}"
                    buffers[part_idx].append(
                        encode_record(
                            REC_PAGO,
                            [pago_id, deuda_id, monto_str, pago_fecha.isoformat(), comprobante],
                            flags=FLAG_ACTIVE,
                        )
                    )
                    stats[part_idx]["records"] += 1
            else:
                buffers[part_idx].append(
                    encode_record(
                        REC_DEUDA,
                        [
                            deuda_id,
                            codigo,
                            concepto,
                            monto_str,
                            emision.isoformat(),
                            vencimiento.isoformat(),
                            "pendiente",
                            obs,
                            "",
                        ],
                        flags=FLAG_ACTIVE,
                    )
                )
                stats[part_idx]["records"] += 1
                stats[part_idx]["active_debts"] += 1
                stats[part_idx]["pending_amount"] += monto_val

    meta_rows: list[tuple] = []
    total_bytes = 0
    total_records = 0
    total_deleted = 0
    total_active_debts = 0
    total_deleted_debts = 0
    total_pending = 0.0

    for idx, (file_id, escuela, periodo, lote, rel_path, abs_path) in enumerate(partitions):
        payload = b"".join(buffers[idx])
        with open(abs_path, "wb") as f:
            f.write(payload)
        fsize = len(payload)
        st = stats[idx]
        total_bytes += fsize
        total_records += st["records"]
        total_deleted += st["deleted"]
        total_active_debts += st["active_debts"]
        total_deleted_debts += st["deleted_debts"]
        total_pending += st["pending_amount"]

        meta_rows.append(
            (
                file_id,
                abs_path.name,
                rel_path,
                escuela,
                periodo,
                lote,
                fsize,
                st["records"],
                st["deleted"],
                st["active_debts"],
                st["deleted_debts"],
                round(st["pending_amount"], 2),
                "DESACTUALIZADO",
                "GENERATE",
                now_iso,
            )
        )

    upsert_files_bulk(settings.meta_db_path, meta_rows)
    elapsed = time.perf_counter() - t0

    return {
        "num_files": target_files,
        "num_students": num_students,
        "total_records": total_records,
        "total_deleted_records": total_deleted,
        "active_debts": total_active_debts,
        "deleted_debts": total_deleted_debts,
        "pending_amount": round(total_pending, 2),
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 4),
        "cancelled_ratio": cancelled_ratio,
        "seed": seed,
        "duration_sec": round(elapsed, 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generador sintético LSDFMS")
    parser.add_argument("--data-dir", type=str, default=None)
    parser.add_argument("--num-files", type=int, default=None)
    parser.add_argument("--students", type=int, default=12000)
    parser.add_argument("--debts-per-student", type=int, default=3)
    parser.add_argument("--cancelled-ratio", type=float, default=0.35)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    settings = get_settings(args.data_dir)
    res = generate_dataset(
        settings=settings,
        num_files=args.num_files,
        num_students=args.students,
        debts_per_student=args.debts_per_student,
        cancelled_ratio=args.cancelled_ratio,
        seed=args.seed,
    )
    print(res)


if __name__ == "__main__":
    main()
