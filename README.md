# LSDFMS HPC — Indexación y Compactación de Deudas Universitarias

Sistema de Gestión de Archivos de Datos a Gran Escala (**LSDFMS**, *Large Scale Data File Management System*) aplicado a la **cancelación de deudas universitarias en una facultad**, implementado con almacenamiento binario de acceso directo, registros/campos de longitud variable, procesamiento paralelo en Python (`ProcessPoolExecutor`), cola persistente en SQLite y panel web FastAPI.

---

## Marco Teórico de Referencia (Obligatorio)

El diseño y la evaluación experimental siguen la metodología de:

> Himanshu Sharma, *"High Performance Computing in Cloud Environment"*, International Journal of Computer Engineering and Technology (IJCET), 10(5), 2019, pp. 183–210.

- **Sec. 2.3 (Almacenamiento en la nube):** El disco persistente de Render (`/var/data`) opera como *cloud block storage*; por ello se minimiza la cantidad de pasadas sobre disco mediante `INDEXPACK()` y escritura secuencial por bloques con `fsync` + `os.replace`.
- **Sec. 3.1 (Metodología de benchmarking):** Evaluación con línea base secuencial, pruebas de carga y escalabilidad variando `p ∈ {1, 2, 4, ..., N}` procesos (`N = os.cpu_count()`), promediando 3 repeticiones.
- **Sec. 3.2 y 3.4 (Métricas):** Speedup (`T_seq / T_par`), eficiencia (`Speedup / p`), throughput (`registros/s`), I/O throughput (`MB/s`), latencia de consulta y tasa de utilización (`tiempo_activo / tiempo_disponible × 100`).
- **Sec. 4.4 y 7.2 (Right-sizing y localidad de datos):** Particionamiento del repositorio por escuela, periodo y lote (`3000` archivos por defecto).
- **Sec. 6.1 y 6.4 (Limitaciones):** Análisis de latencia de disco, ancho de banda de I/O y contención de recursos entre procesos paralelos.

---

## Arquitectura y Estructura de Carpetas

```text
├── api/
│   ├── main.py             # FastAPI + lifespan (recuperación de cola al arranque)
│   ├── routes.py           # Endpoints REST (deudas, pagos, cola, reportes, benchmark)
│   ├── schemas.py          # Esquemas Pydantic
│   └── static/index.html   # Panel web interactivo con gráficas SVG
├── core/
│   ├── config.py           # Rutas DATA_DIR, detección de almacenamiento efímero (/tmp)
│   ├── lsdfms.py           # Formato binario variable, seek(), I/O por bloques, histórico
│   ├── metadata.py         # SQLite (DATA_DIR/meta.db): catálogo de particiones y reportes
│   ├── index.py            # INDEX() paralelo, k-way merge en disco y búsqueda binaria O(log n)
│   ├── pack.py             # PACK() paralelo con temporal + fsync + os.replace
│   ├── indexpack.py        # INDEXPACK() fusionado en 1 pasada + manifiesto versionado
│   ├── queue.py            # Cola persistente en SQLite + bloqueo por file_id
│   └── benchmark.py        # Suite de benchmark Sharma (2019), CSV y JSON
├── scripts/
│   └── generate_data.py    # Generador 100% sintético reproducible (semilla fija)
├── tests/                  # Pruebas automatizadas con pytest
├── requirements.txt
├── render.yaml
└── INFORME.md
```

---

## Ejecución Local

```bash
# 1. Crear entorno virtual Python 3.11 e instalar dependencias
python -m venv .venv
# En Windows PowerShell: .venv\Scripts\Activate.ps1
# En Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

# 2. (Opcional) Generar datos sintéticos desde CLI
python -m scripts.generate_data --num-files 3000 --students 12000 --cancelled-ratio 0.35 --seed 42

# 3. Iniciar servidor FastAPI
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

Abrir en el navegador: `http://localhost:8000` (y documentación OpenAPI en `/docs`).

### Ejecutar pruebas

```bash
pytest -v
```

---

## Despliegue en Render

El repositorio incluye `render.yaml` listo para Blueprint o creación manual de **un único Web Service** (`numInstances: 1`):

- **Build command:** `pip install -r requirements.txt`
- **Start command:** `uvicorn api.main:app --host 0.0.0.0 --port $PORT`
- **Health check:** `/health`
- **Disco persistente:** montado en `/var/data` con `DATA_DIR=/var/data`.

> **Importante sobre planes de Render:**
> 1. **El disco persistente (`/var/data`) en Render requiere un plan de pago** (Starter o superior). Durante la fase de *build*, el disco persistente no está montado; por ello, el dataset sintético se genera en **runtime** desde el panel web o `POST /api/generate`.
> 2. **Modo de pruebas gratuito (sin disco persistente):** Puedes desplegar en el plan Free configurando `DATA_DIR=/tmp/lsdfms_data`. El sistema detecta automáticamente que la ruta está en `/tmp` y muestra una advertencia en el panel indicando que los datos son efímeros y se perderán al reiniciar o suspender la instancia.
