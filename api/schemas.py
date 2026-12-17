"""Esquemas Pydantic para la API REST del LSDFMS."""

from __future__ import annotations

from pydantic import BaseModel, Field


class GenerateRequest(BaseModel):
    num_files: int = Field(default=3000, ge=1, le=20000)
    num_students: int = Field(default=12000, ge=1, le=500000)
    debts_per_student: int = Field(default=3, ge=1, le=20)
    cancelled_ratio: float = Field(default=0.35, ge=0.0, le=1.0)
    seed: int = Field(default=42)
    build_index: bool = Field(default=True)


class CreateDebtRequest(BaseModel):
    alumno_codigo: str = Field(..., min_length=3, max_length=32)
    concepto: str = Field(..., min_length=2, max_length=56)
    monto: float = Field(..., gt=0)
    fecha_emision: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    fecha_vencimiento: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    observacion: str = Field(default="", max_length=500)


class CancelDebtRequest(BaseModel):
    modo: str = Field(default="pago", pattern="^(pago|exoneracion)$")
    comprobante: str = Field(default="", max_length=64)
    fecha_pago: str = Field(default="", max_length=20)
    resolucion: str = Field(default="", max_length=200)
    observacion: str = Field(default="", max_length=500)


class EnqueueOpRequest(BaseModel):
    workers: int | None = Field(default=None, ge=1, le=64)


class BenchmarkRequest(BaseModel):
    num_files: int = Field(default=300, ge=10, le=5000)
    num_students: int = Field(default=6000, ge=50, le=200000)
    debts_per_student: int = Field(default=3, ge=1, le=10)
    cancelled_ratio: float = Field(default=0.35, ge=0.0, le=1.0)
    repeats: int = Field(default=3, ge=1, le=10)
    seed: int = Field(default=42)
