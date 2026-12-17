"""
Rutas REST de la API del LSDFMS.

Expone endpoints para:
- Generación de datos sintéticos en runtime.
- Registro y cancelación lógica de deudas (con pago o resolución).
- Consultas indexadas en O(log n) por alumno (código/DNI), concepto, estado y fechas.
- Encolado de INDEX, PACK, INDEXPACK y Benchmark en SQLite.
- Reportes antes/después de INDEXPACK() y exportación CSV/JSON del benchmark.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import date
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse

from api.schemas import (
    BenchmarkRequest,
    CancelDebtRequest,
    CreateDebtRequest,
    EnqueueOpRequest,
    GenerateRequest,
)
from core.index import (
    _resolve_active_global_dir,
    binary_search_exact,
    load_manifest,
    query_debts_by_index,
    run_index,
)
from core.lsdfms import (
    FLAG_ACTIVE,
    REC_DEUDA,
    append_records,
    cancel_debt_record,
    encode_record,
    read_record_at,
)
from core.metadata import (
    get_conn,
    get_file_by_id,
    get_repo_summary,
    list_files,
    list_operation_reports,
    utc_now_iso,
)

router = APIRouter()


def _get_ctx(request: Request):
    return request.app.state.settings, request.app.state.queue


@router.get("/health")
def health_check(request: Request) -> dict:
    settings, _ = _get_ctx(request)
    return {
        "status": "ok",
        "data_dir": str(settings.data_dir),
        "ephemeral_storage": settings.ephemeral_storage,
        "cpu_count": os.cpu_count() or 1,
    }


@router.get("/api/status")
def get_status(request: Request) -> dict:
    settings, queue = _get_ctx(request)
    summary = get_repo_summary(settings)
    manifest = load_manifest(settings)
    reports = list_operation_reports(settings.meta_db_path, limit=10)
    jobs = queue.list_jobs(limit=15)
    return {
        "data_dir": str(settings.data_dir),
        "ephemeral_storage": settings.ephemeral_storage,
        "cpu_count": os.cpu_count() or 1,
        "default_num_files": settings.default_num_files,
        "manifest": manifest,
        "summary": summary,
        "reports": reports,
        "recent_jobs": jobs,
    }


@router.get("/api/files")
def get_files(
    request: Request,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict:
    settings, _ = _get_ctx(request)
    items = list_files(settings.meta_db_path, limit=limit, offset=offset)
    return {
        "items": [
            {
                "file_id": f.file_id,
                "file_name": f.file_name,
                "rel_path": f.rel_path,
                "escuela": f.escuela,
                "periodo": f.periodo,
                "lote": f.lote,
                "size_bytes": f.size_bytes,
                "record_count": f.record_count,
                "deleted_count": f.deleted_count,
                "active_debt_count": f.active_debt_count,
                "deleted_debt_count": f.deleted_debt_count,
                "pending_amount": f.pending_amount,
                "index_state": f.index_state,
                "last_operation": f.last_operation,
                "updated_at": f.updated_at,
            }
            for f in items
        ]
    }


@router.post("/api/generate")
def enqueue_generate(req: GenerateRequest, request: Request) -> dict:
    _, queue = _get_ctx(request)
    job_id = queue.enqueue("GENERATE", req.model_dump())
    return {"job_id": job_id, "status": "pendiente", "job_type": "GENERATE"}


@router.post("/api/ops/index")
def enqueue_index(request: Request, req: EnqueueOpRequest | None = None) -> dict:
    _, queue = _get_ctx(request)
    job_id = queue.enqueue("INDEX", req.model_dump() if req else {})
    return {"job_id": job_id, "status": "pendiente", "job_type": "INDEX"}


@router.post("/api/ops/pack")
def enqueue_pack(request: Request, req: EnqueueOpRequest | None = None) -> dict:
    _, queue = _get_ctx(request)
    job_id = queue.enqueue("PACK", req.model_dump() if req else {})
    return {"job_id": job_id, "status": "pendiente", "job_type": "PACK"}


@router.post("/api/ops/indexpack")
def enqueue_indexpack(request: Request, req: EnqueueOpRequest | None = None) -> dict:
    _, queue = _get_ctx(request)
    job_id = queue.enqueue("INDEXPACK", req.model_dump() if req else {})
    return {"job_id": job_id, "status": "pendiente", "job_type": "INDEXPACK"}


@router.post("/api/benchmark/run")
def enqueue_benchmark(req: BenchmarkRequest, request: Request) -> dict:
    _, queue = _get_ctx(request)
    job_id = queue.enqueue("BENCHMARK", req.model_dump())
    return {"job_id": job_id, "status": "pendiente", "job_type": "BENCHMARK"}


@router.get("/api/jobs")
def get_jobs(request: Request, limit: int = Query(default=30, ge=1, le=200)) -> dict:
    _, queue = _get_ctx(request)
    return {"jobs": queue.list_jobs(limit=limit)}


@router.get("/api/jobs/{job_id}")
def get_job_detail(job_id: int, request: Request) -> dict:
    _, queue = _get_ctx(request)
    job = queue.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Trabajo no encontrado")
    return job


@router.get("/api/deudas")
def search_debts(
    request: Request,
    codigo: str | None = None,
    dni: str | None = None,
    concepto: str | None = None,
    estado: str | None = None,
    fecha_inicio: str | None = None,
    fecha_fin: str | None = None,
    include_historico: bool = True,
    limit: int = Query(default=200, ge=1, le=1000),
) -> dict:
    settings, _ = _get_ctx(request)
    if not any([codigo, dni, concepto, estado, fecha_inicio, fecha_fin]):
        raise HTTPException(
            status_code=400,
            detail="Proporcione al menos un filtro: codigo, dni, concepto, estado o rango de fechas",
        )
    res = query_debts_by_index(
        settings=settings,
        codigo=codigo,
        dni=dni,
        concepto=concepto,
        estado=estado,
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
        include_historico=include_historico,
        limit=limit,
    )
    if not res["index_ready"]:
        raise HTTPException(
            status_code=409,
            detail="Los índices aún no están construidos. Genere datos o ejecute INDEX/INDEXPACK primero.",
        )
    return res


@router.post("/api/deudas")
def register_debt(req: CreateDebtRequest, request: Request) -> dict:
    settings, queue = _get_ctx(request)
    gdir = _resolve_active_global_dir(settings)
    if gdir is None:
        raise HTTPException(status_code=409, detail="No hay índice activo; genere datos e indexe primero.")

    matches = binary_search_exact(gdir / "alumno_codigo.idx", req.alumno_codigo)
    if not matches:
        raise HTTPException(status_code=404, detail=f"Alumno {req.alumno_codigo} no encontrado en el índice.")

    file_id, _ = matches[0]
    fm = get_file_by_id(settings.meta_db_path, file_id)
    if not fm:
        raise HTTPException(status_code=404, detail="Partición de alumno no encontrada en metadata.")

    fpath = settings.repo_dir / fm.rel_path
    deuda_id = f"D-{uuid.uuid4().hex[:8].upper()}"
    raw = encode_record(
        REC_DEUDA,
        [
            deuda_id,
            req.alumno_codigo,
            req.concepto,
            f"{req.monto:.2f}",
            req.fecha_emision,
            req.fecha_vencimiento,
            "pendiente",
            req.observacion,
            "",
        ],
        flags=FLAG_ACTIVE,
    )

    with queue.lock_manager.lock_files([file_id]):
        [new_offset] = append_records(fpath, [raw], sync=True)
        new_size = fpath.stat().st_size
        with get_conn(settings.meta_db_path) as conn:
            conn.execute(
                """
                UPDATE files SET
                    size_bytes = ?,
                    record_count = record_count + 1,
                    active_debt_count = active_debt_count + 1,
                    pending_amount = ROUND(pending_amount + ?, 2),
                    index_state = 'DESACTUALIZADO',
                    last_operation = 'REGISTRO_DEUDA',
                    updated_at = ?
                WHERE file_id = ?
                """,
                (new_size, req.monto, utc_now_iso(), file_id),
            )

    # Reindexar para que la consulta O(log n) refleje de inmediato la nueva deuda
    all_ids = [f.file_id for f in list_files(settings.meta_db_path)]
    with queue.lock_manager.lock_files(all_ids):
        run_index(settings)

    return {
        "deuda_id": deuda_id,
        "file_id": file_id,
        "offset": new_offset,
        "estado": "pendiente",
    }


@router.post("/api/deudas/{deuda_id}/cancelar")
def cancel_debt(deuda_id: str, req: CancelDebtRequest, request: Request) -> dict:
    settings, queue = _get_ctx(request)
    gdir = _resolve_active_global_dir(settings)
    if gdir is None:
        raise HTTPException(status_code=409, detail="No hay índice activo.")

    matches = binary_search_exact(gdir / "deuda_id.idx", deuda_id)
    if not matches:
        raise HTTPException(status_code=404, detail=f"Deuda {deuda_id} no encontrada en el repositorio activo.")

    file_id, offset = matches[0]
    fm = get_file_by_id(settings.meta_db_path, file_id)
    if not fm:
        raise HTTPException(status_code=404, detail="Archivo de partición no encontrado.")

    fpath = settings.repo_dir / fm.rel_path

    with queue.lock_manager.lock_files([file_id]):
        rec = read_record_at(fpath, offset)
        if rec.deleted:
            raise HTTPException(status_code=409, detail="La deuda ya fue cancelada y está pendiente de compactación.")
        d_dict = rec.as_dict()
        monto = float(d_dict["monto"])

        pago_fields = None
        if req.modo == "pago":
            pago_id = f"P-{uuid.uuid4().hex[:8].upper()}"
            fecha_p = req.fecha_pago.strip() or date.today().isoformat()
            comp = req.comprobante.strip() or f"BOL-{date.today().year}-{uuid.uuid4().hex[:6].upper()}"
            pago_fields = [pago_id, deuda_id, f"{monto:.2f}", fecha_p, comp]
            res_text = req.resolucion.strip()
        else:
            res_text = req.resolucion.strip() or f"RES-EXO-{date.today().year}-{uuid.uuid4().hex[:4].upper()}"

        try:
            op_info = cancel_debt_record(
                fpath,
                offset,
                pago_fields=pago_fields,
                resolucion=res_text,
                observacion=req.observacion,
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

        new_size = fpath.stat().st_size
        extra_records = (1 if pago_fields is not None else 0) + (1 if op_info["deuda_offset"] != offset else 0)
        extra_deleted = 1 + (1 if op_info["deuda_offset"] != offset else 0)

        with get_conn(settings.meta_db_path) as conn:
            conn.execute(
                """
                UPDATE files SET
                    size_bytes = ?,
                    record_count = record_count + ?,
                    deleted_count = deleted_count + ?,
                    active_debt_count = MAX(0, active_debt_count - 1),
                    deleted_debt_count = deleted_debt_count + 1,
                    pending_amount = MAX(0.0, ROUND(pending_amount - ?, 2)),
                    index_state = ?,
                    last_operation = 'CANCELACION',
                    updated_at = ?
                WHERE file_id = ?
                """,
                (
                    new_size,
                    extra_records,
                    extra_deleted,
                    monto,
                    "ACTUALIZADO" if op_info["deuda_offset"] == offset else "DESACTUALIZADO",
                    utc_now_iso(),
                    file_id,
                ),
            )

    if op_info["deuda_offset"] != offset:
        all_ids = [f.file_id for f in list_files(settings.meta_db_path)]
        with queue.lock_manager.lock_files(all_ids):
            run_index(settings)

    return {
        "deuda_id": deuda_id,
        "modo": req.modo,
        "file_id": file_id,
        "monto_cancelado": monto,
        "marked_deleted": True,
        "detail": op_info,
    }


@router.get("/api/benchmark/latest")
def get_latest_benchmark(request: Request) -> dict:
    settings, _ = _get_ctx(request)
    jpath = settings.benchmark_dir / "latest_benchmark.json"
    if not jpath.exists():
        return {"available": False, "report": None}
    with open(jpath, "r", encoding="utf-8") as f:
        return {"available": True, "report": json.load(f)}


@router.get("/api/benchmark/export/json")
def export_benchmark_json(request: Request):
    settings, _ = _get_ctx(request)
    jpath = settings.benchmark_dir / "latest_benchmark.json"
    if not jpath.exists():
        raise HTTPException(status_code=404, detail="Aún no hay resultados de benchmark.")
    return FileResponse(jpath, media_type="application/json", filename="benchmark_lsdfms.json")


@router.get("/api/benchmark/export/csv")
def export_benchmark_csv(request: Request):
    settings, _ = _get_ctx(request)
    cpath = settings.benchmark_dir / "latest_benchmark.csv"
    if not cpath.exists():
        raise HTTPException(status_code=404, detail="Aún no hay resultados de benchmark.")
    return FileResponse(cpath, media_type="text/csv", filename="benchmark_lsdfms.csv")
