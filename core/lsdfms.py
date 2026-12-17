"""
Motor binario LSDFMS (Large Scale Data File Management System).

Implementa almacenamiento en archivos binarios F1, F2, ..., FN con:
- Registros de longitud variable y campos con prefijo de longitud.
- Cabecera fija de 8 bytes: magic ("LS"), tipo de registro, flags y longitud de payload.
- Acceso directo por offset mediante seek().
- Lectura por bloques (buffered I/O) sin cargar archivos completos en RAM.

Referencias al paper de Himanshu Sharma (IJCET, 10(5), 2019):
- Sec. 2.3: Almacenamiento en bloque (block storage) equivalente al disco persistente
  de Render, optimizado mediante escrituras secuenciales, fsync y reemplazo atómico.
- Sec. 4.4 y 7.2: Localidad de datos por partición (escuela, periodo, lote) y lectura
  por bloques ajustada al tamaño de página/bloque.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from core.config import Settings

MAGIC = b"LS"
HEADER_STRUCT = struct.Struct("<2sBBI")  # magic(2), rec_type(1), flags(1), payload_len(4)
HEADER_SIZE = HEADER_STRUCT.size  # 8 bytes
NUM_FIELDS_STRUCT = struct.Struct("<B")
FIELD_LEN_STRUCT = struct.Struct("<H")

REC_ALUMNO = "A"
REC_DEUDA = "D"
REC_PAGO = "P"

FLAG_ACTIVE = 0x00
FLAG_DELETED = 0x01
FLAG_SUPERSEDED = 0x02

ALUMNO_FIELDS = ("codigo", "dni", "nombre", "escuela", "ciclo", "correo")
DEUDA_FIELDS = (
    "id",
    "alumno_codigo",
    "concepto",
    "monto",
    "fecha_emision",
    "fecha_vencimiento",
    "estado",
    "observacion",
    "resolucion",
)
PAGO_FIELDS = ("id", "deuda_id", "monto", "fecha", "comprobante")

SCHEMA_BY_TYPE: dict[str, tuple[str, ...]] = {
    REC_ALUMNO: ALUMNO_FIELDS,
    REC_DEUDA: DEUDA_FIELDS,
    REC_PAGO: PAGO_FIELDS,
}


@dataclass(slots=True)
class Record:
    """Representación decodificada de un registro LSDFMS."""

    rec_type: str
    flags: int
    offset: int
    total_size: int
    fields: list[str]

    @property
    def deleted(self) -> bool:
        return bool(self.flags & FLAG_DELETED)

    @property
    def superseded(self) -> bool:
        return bool(self.flags & FLAG_SUPERSEDED)

    def as_dict(self) -> dict[str, str]:
        return fields_to_dict(self.rec_type, self.fields)


def fields_to_dict(rec_type: str, fields: list[str]) -> dict[str, str]:
    """Convierte la lista posicional de campos en un diccionario según el tipo."""
    names = SCHEMA_BY_TYPE[rec_type]
    out: dict[str, str] = {}
    for idx, name in enumerate(names):
        out[name] = fields[idx] if idx < len(fields) else ""
    return out


def dict_to_fields(rec_type: str, data: dict[str, str]) -> list[str]:
    """Convierte un diccionario de atributos a la lista ordenada de campos."""
    names = SCHEMA_BY_TYPE[rec_type]
    return [str(data.get(name, "") or "") for name in names]


def encode_record(rec_type: str, fields: list[str] | tuple[str, ...], flags: int = FLAG_ACTIVE) -> bytes:
    """Codifica un registro de longitud variable con prefijos de longitud por campo."""
    if rec_type not in SCHEMA_BY_TYPE:
        raise ValueError(f"Tipo de registro no válido: {rec_type!r}")
    parts: list[bytes] = [NUM_FIELDS_STRUCT.pack(len(fields))]
    for val in fields:
        raw = str(val).encode("utf-8")
        if len(raw) > 65535:
            raise ValueError(f"Campo excede 65535 bytes: {len(raw)}")
        parts.append(FIELD_LEN_STRUCT.pack(len(raw)))
        if raw:
            parts.append(raw)
    payload = b"".join(parts)
    header = HEADER_STRUCT.pack(MAGIC, ord(rec_type), flags & 0xFF, len(payload))
    return header + payload


def decode_payload(payload: bytes) -> list[str]:
    """Decodifica el payload de campos con prefijo de longitud (2B uint16)."""
    if not payload:
        return []
    num_fields = payload[0]
    pos = 1
    fields: list[str] = []
    mv = memoryview(payload)
    for _ in range(num_fields):
        if pos + 2 > len(payload):
            raise ValueError("Payload corrupto: falta longitud de campo")
        (flen,) = FIELD_LEN_STRUCT.unpack_from(mv, pos)
        pos += 2
        if pos + flen > len(payload):
            raise ValueError("Payload corrupto: campo truncado")
        fields.append(bytes(mv[pos : pos + flen]).decode("utf-8"))
        pos += flen
    return fields


def read_record_at(file_path: Path, offset: int) -> Record:
    """Lee un único registro mediante acceso directo (seek) al offset dado."""
    with open(file_path, "rb") as f:
        f.seek(offset)
        header = f.read(HEADER_SIZE)
        if len(header) < HEADER_SIZE:
            raise EOFError(f"Offset {offset} fuera de rango en {file_path}")
        magic, rec_type_byte, flags, payload_len = HEADER_STRUCT.unpack(header)
        if magic != MAGIC:
            raise ValueError(f"Cabecera inválida en {file_path}@{offset}: {magic!r}")
        payload = f.read(payload_len)
        if len(payload) < payload_len:
            raise EOFError(f"Payload truncado en {file_path}@{offset}")
        rec_type = chr(rec_type_byte)
        return Record(
            rec_type=rec_type,
            flags=flags,
            offset=offset,
            total_size=HEADER_SIZE + payload_len,
            fields=decode_payload(payload),
        )


def iter_records_buffered(
    file_path: Path, block_size: int = 65536
) -> Iterator[tuple[int, str, int, bytes, list[str]]]:
    """
    Itera registros leyendo el archivo por bloques sin cargarlo completo en RAM.

    Yields:
        (offset, rec_type, flags, raw_record_bytes, fields_list)
    """
    if not file_path.exists():
        return
    buf = bytearray()
    buf_pos = 0
    file_offset = 0
    eof = False

    with open(file_path, "rb") as f:
        while True:
            avail = len(buf) - buf_pos
            while avail < HEADER_SIZE and not eof:
                chunk = f.read(block_size)
                if not chunk:
                    eof = True
                else:
                    buf.extend(chunk)
                    avail = len(buf) - buf_pos

            if avail == 0:
                break
            if avail < HEADER_SIZE:
                raise ValueError(f"Cabecera truncada al final de {file_path}@{file_offset}")

            magic, rec_type_byte, flags, payload_len = HEADER_STRUCT.unpack_from(buf, buf_pos)
            if magic != MAGIC:
                raise ValueError(f"Magic inválido en {file_path}@{file_offset}: {magic!r}")

            total_len = HEADER_SIZE + payload_len
            while avail < total_len and not eof:
                chunk = f.read(max(block_size, total_len - avail))
                if not chunk:
                    eof = True
                else:
                    buf.extend(chunk)
                    avail = len(buf) - buf_pos

            if avail < total_len:
                raise ValueError(f"Registro truncado en {file_path}@{file_offset}")

            raw_bytes = bytes(buf[buf_pos : buf_pos + total_len])
            fields = decode_payload(raw_bytes[HEADER_SIZE:])
            yield file_offset, chr(rec_type_byte), flags, raw_bytes, fields

            buf_pos += total_len
            file_offset += total_len

            if buf_pos >= block_size:
                del buf[:buf_pos]
                buf_pos = 0


def append_records(file_path: Path, encoded_records: list[bytes], sync: bool = True) -> list[int]:
    """Anexa uno o varios registros al final de un archivo binario y devuelve sus offsets."""
    file_path.parent.mkdir(parents=True, exist_ok=True)
    offsets: list[int] = []
    with open(file_path, "ab") as f:
        pos = f.tell()
        for raw in encoded_records:
            offsets.append(pos)
            f.write(raw)
            pos += len(raw)
        f.flush()
        if sync:
            os.fsync(f.fileno())
    return offsets


def mark_flags_at(file_path: Path, offset: int, new_flags: int, sync: bool = True) -> None:
    """Actualiza el byte de flags de un registro en su posición exacta mediante seek."""
    with open(file_path, "r+b") as f:
        f.seek(offset)
        header = f.read(HEADER_SIZE)
        if len(header) < HEADER_SIZE or header[:2] != MAGIC:
            raise ValueError(f"No se encontró cabecera válida en {file_path}@{offset}")
        f.seek(offset + 3)
        f.write(bytes([new_flags & 0xFF]))
        f.flush()
        if sync:
            os.fsync(f.fileno())


def cancel_debt_record(
    file_path: Path,
    offset: int,
    pago_fields: list[str] | None = None,
    resolucion: str = "",
    observacion: str = "",
) -> dict[str, int | str]:
    """
    Cancela lógicamente una deuda en el archivo binario:
    - Marca el registro original como borrado lógico (y superseded si cambia su longitud).
    - Registra el PAGO (si pago_fields != None) o actualiza resolución/observación.
    Devuelve metadatos del offset resultante para actualización/auditoría.
    """
    rec = read_record_at(file_path, offset)
    if rec.rec_type != REC_DEUDA:
        raise ValueError(f"El registro en {file_path}@{offset} no es de tipo DEUDA")
    if rec.deleted:
        raise ValueError(f"La deuda en {file_path}@{offset} ya está marcada como borrada/cancelada")

    data = rec.as_dict()
    new_obs = observacion.strip() if observacion.strip() else data["observacion"]
    new_res = resolucion.strip() if resolucion.strip() else data["resolucion"]

    same_length_inplace = new_obs == data["observacion"] and new_res == data["resolucion"]

    appended_offsets: dict[str, int | str] = {"deuda_offset": offset}

    if same_length_inplace:
        # "pendiente" y "cancelada" miden exactamente 9 bytes UTF-8: actualización O(1) in-place.
        data["estado"] = "cancelada"
        updated_raw = encode_record(REC_DEUDA, dict_to_fields(REC_DEUDA, data), flags=FLAG_DELETED)
        if len(updated_raw) == rec.total_size:
            with open(file_path, "r+b") as f:
                f.seek(offset)
                f.write(updated_raw)
                f.flush()
                os.fsync(f.fileno())
        else:
            mark_flags_at(file_path, offset, FLAG_DELETED | FLAG_SUPERSEDED)
            data["estado"] = "cancelada"
            new_raw = encode_record(REC_DEUDA, dict_to_fields(REC_DEUDA, data), flags=FLAG_DELETED)
            [new_off] = append_records(file_path, [new_raw])
            appended_offsets["deuda_offset"] = new_off
    else:
        mark_flags_at(file_path, offset, FLAG_DELETED | FLAG_SUPERSEDED)
        data["estado"] = "cancelada"
        data["observacion"] = new_obs
        data["resolucion"] = new_res
        new_raw = encode_record(REC_DEUDA, dict_to_fields(REC_DEUDA, data), flags=FLAG_DELETED)
        [new_off] = append_records(file_path, [new_raw])
        appended_offsets["deuda_offset"] = new_off

    if pago_fields is not None:
        pago_raw = encode_record(REC_PAGO, pago_fields, flags=FLAG_ACTIVE)
        [pago_off] = append_records(file_path, [pago_raw])
        appended_offsets["pago_offset"] = pago_off

    return appended_offsets


def atomic_replace(tmp_path: Path, target_path: Path) -> None:
    """Reemplaza atómicamente target_path usando os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    os.replace(tmp_path, target_path)


def cleanup_orphan_temps(settings: Settings) -> int:
    """Elimina archivos temporales huérfanos (*.tmp*) tras reinicio o caída."""
    removed = 0
    for base in (settings.repo_dir, settings.index_dir, settings.historico_dir):
        if not base.exists():
            continue
        for p in base.rglob("*.tmp*"):
            if p.is_file():
                try:
                    p.unlink()
                    removed += 1
                except OSError:
                    pass
    return removed


def historico_data_path(settings: Settings) -> Path:
    """Ruta al archivo binario append-only de auditoría histórica."""
    return settings.historico_dir / "historico_deudas.bin"
