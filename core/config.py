"""
Configuración central del LSDFMS.

Referencias al paper de Himanshu Sharma (IJCET, 10(5), 2019):
- Sec. 2.3: El almacenamiento persistente en Render (/var/data) corresponde
  a cloud block storage; DATA_DIR permite conmutar entre disco persistente,
  directorio local (./data) o almacenamiento efímero (/tmp) para pruebas gratuitas.
- Sec. 4.4 y 7.2: Right-sizing de particiones (NUM_FILES configurable, 3000 por
  defecto) y tamaño de bloque I/O para aprovechar localidad de datos y CPU.
"""

from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Configuración inmutable de rutas y parámetros del repositorio LSDFMS."""

    data_dir: Path
    repo_dir: Path
    index_dir: Path
    local_index_dir: Path
    global_index_dir: Path
    historico_dir: Path
    historico_index_dir: Path
    meta_db_path: Path
    manifest_path: Path
    benchmark_dir: Path
    default_num_files: int
    io_block_size: int
    ephemeral_storage: bool


def is_ephemeral_path(path: Path) -> bool:
    """Determina si DATA_DIR apunta a almacenamiento efímero (/tmp o temp del SO)."""
    raw = str(path).replace("\\", "/").lower()
    sys_tmp = str(Path(tempfile.gettempdir())).replace("\\", "/").lower()
    return raw == "/tmp" or raw.startswith("/tmp/") or raw == sys_tmp or raw.startswith(sys_tmp + "/")


def get_settings(data_dir_override: str | Path | None = None) -> Settings:
    """Construye la configuración leyendo variables de entorno o un override explícito."""
    raw_dir = str(data_dir_override) if data_dir_override is not None else os.environ.get("DATA_DIR", "./data")
    data_dir = Path(raw_dir).resolve()
    index_dir = data_dir / "indexes"
    historico_dir = data_dir / "historico"
    return Settings(
        data_dir=data_dir,
        repo_dir=data_dir / "repo",
        index_dir=index_dir,
        local_index_dir=index_dir / "local",
        global_index_dir=index_dir / "global",
        historico_dir=historico_dir,
        historico_index_dir=historico_dir / "indexes",
        meta_db_path=data_dir / "meta.db",
        manifest_path=index_dir / "manifest.json",
        benchmark_dir=data_dir / "benchmarks",
        default_num_files=int(os.environ.get("LSDFMS_NUM_FILES", "3000")),
        io_block_size=int(os.environ.get("LSDFMS_BLOCK_SIZE", str(64 * 1024))),
        ephemeral_storage=is_ephemeral_path(Path(raw_dir)),
    )


def ensure_directories(settings: Settings) -> None:
    """Crea la jerarquía de directorios necesaria en DATA_DIR."""
    for d in (
        settings.data_dir,
        settings.repo_dir,
        settings.index_dir,
        settings.local_index_dir,
        settings.global_index_dir,
        settings.historico_dir,
        settings.historico_index_dir,
        settings.benchmark_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)
