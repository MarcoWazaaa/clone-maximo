# Informe de Avance (50%) — Indexación y Compactación de Datos a Gran Escala (LSDFMS)

**Proyecto:** Sistema de Gestión y Compactación de Deudas Universitarias mediante LSDFMS paralelo y despliegue en nube (Render).  
**Paper de referencia:** Himanshu Sharma, *"High Performance Computing in Cloud Environment"*, International Journal of Computer Engineering and Technology (IJCET), 10(5), 2019, pp. 183–210.

---

## 1. Planteamiento del Problema

En un sistema transaccional basado en archivos planos o de acceso directo a gran escala (**LSDFMS**, *Large Scale Data File Management System*), los registros y campos poseen longitud variable y se distribuyen a lo largo de miles de archivos binarios $F_1, F_2, \dots, F_N$. Cuando una operación de negocio elimina registros de forma lógica (marcando una bandera de borrado en lugar de reescribir todo el archivo), se producen dos problemas críticos:

1. **Degradación de almacenamiento e I/O:** Los registros borrados continúan ocupando espacio en disco y son atravesados durante los recorridos secuenciales.
2. **Desincronización de índices:** Ejecutar primero una compactación física `PACK()` altera los desplazamientos (*offsets*) de todos los registros supervivientes, invalidando los archivos de índices y obligando a ejecutar una segunda pasada completa de lectura con `INDEX()`.

La operación fusionada `INDEXPACK()` resuelve ambos problemas en **una sola pasada de lectura por bloques**: descarta los registros borrados, archiva los registros históricos requeridos para auditoría, escribe los registros vigentes en un archivo temporal y construye los índices con los **nuevos offsets** en el mismo recorrido.

---

## 2. Caso Real: Cancelación de Deudas en una Facultad

El sistema modela la gestión de deudas estudiantiles de una facultad universitaria (carnet universitario, multa electoral de consejo universitario, mora de biblioteca, constancias, certificados y derechos de laboratorio), utilizando **exclusivamente datos sintéticos** generados mediante semilla fija (`seed=42`).

### Estructura de registros variables
- **`ALUMNO` (`A`):** `codigo`, `dni`, `nombre`, `escuela`, `ciclo`, `correo` (opcional).
- **`DEUDA` (`D`):** `id`, `alumno_codigo`, `concepto`, `monto`, `fecha_emision`, `fecha_vencimiento`, `estado` (`pendiente` / `cancelada`), `observacion` y `resolucion` (campos opcionales de longitud libre).
- **`PAGO` (`P`):** `id`, `deuda_id`, `monto`, `fecha`, `comprobante`.

### Regla de negocio y auditoría
- Al cancelar una deuda (por pago completo con registro `PAGO` o por exoneración con `resolucion`), el registro `DEUDA` se marca lógicamente como borrado (`FLAG_DELETED = 0x01`).
- Al ejecutar `INDEXPACK()`, las deudas canceladas se **eliminan del repositorio activo**, pero antes se copian al archivo histórico append-only `DATA_DIR/historico/historico_deudas.bin`, el cual cuenta con su propio conjunto de índices consultables en $O(\log n)$.

---

## 3. Diseño de la Arquitectura y Sustento en Sharma (2019)

| Componente | Decisión de diseño | Sustento en Himanshu Sharma (2019) |
|---|---|---|
| **Almacenamiento binario en Render** (`DATA_DIR/repo/`) | Archivos binarios particionados con cabecera de 8 bytes y campos con prefijo de longitud; escritura temporal + `fsync` + `os.replace`. | **Sec. 2.3 (Almacenamiento en la nube):** El disco persistente de Render (`/var/data`) corresponde a *cloud block storage*; reducir pasadas de disco y usar escrituras secuenciales amortigua su latencia. |
| **Particionamiento y localidad** | Repositorio particionado por `(escuela, periodo, lote)` en `3,000` archivos configurables (`LSDFMS_NUM_FILES`), agrupando alumno, deudas y pagos en la misma partición. | **Sec. 4.4 y 7.2:** *Right-sizing* del trabajo y localidad de datos para procesamiento paralelo sin contención excesiva por archivo. |
| **Lectura por bloques y `INDEXPACK()`** | Lectura secuencial por bloques de `64 KB` sin cargar archivos enteros en RAM; `INDEXPACK()` lee cada partición una sola vez frente a las 2 pasadas de `PACK() + INDEX()`. | **Sec. 3.1 y 3.2:** Reducción de tráfico I/O para mejorar el *I/O throughput* (MB/s) y la latencia total. |
| **Índices y K-way Merge** | Entradas de ancho fijo (`68 B` global, `64 B` local) ordenadas por clave; merge externo por lotes con `heapq.merge` y búsqueda binaria directa con `seek()`. | **Sec. 6.1 y 6.4:** Evita saturar RAM y descriptores de archivo al escalar a miles de particiones. |
| **Publicación consistente y Cola** | Manifiesto versionado (`manifest.json`) actualizado tras `os.replace` de datos e índices; cola en SQLite (`meta.db`) con bloqueo por `file_id` y recuperación de trabajos `en proceso` al reiniciar. | Concurrencia segura en un único Web Service multiproceso (`numInstances: 1` en `render.yaml`). |

---

## 4. Resultados Medidos (Ejecuciones Reales Locales)

Entorno de ejecución medido: **Windows (64-bit), Python 3.11.17, 8 núcleos lógicos (`os.cpu_count() = 8`)**, almacenamiento en disco local SSD. Todas las cifras provienen directamente de ejecuciones reales en este entorno.

### 4.1 Impacto de `INDEXPACK()` en el repositorio completo de 3,000 archivos

Dataset sintético (`seed=42`, `3,000` archivos, `30,000` alumnos, proporción canceladas `0.35`, ejecutado con `8` procesos):

| Métrica | Antes de `INDEXPACK()` | Después de `INDEXPACK()` | Variación / Resultado |
|---|---:|---:|---|
| Archivos particionados | 3,000 | 3,000 | 3,000 indexados |
| Tamaño repositorio activo | 17.1706 MB (18,004,656 B) | 12.7078 MB (13,325,044 B) | **4.4628 MB recuperados (-25.99%)** |
| Registros totales en activo | 145,224 | 113,717 | 31,507 registros borrados eliminados |
| Deudas vigentes (pendientes) | 58,552 | 58,552 | **0 deudas vigentes perdidas** |
| Deudas canceladas en activo | 31,507 | 0 | Movidas al histórico |
| Monto pendiente total | S/ 2,088,206.41 | S/ 2,088,206.41 | Integridad financiera exacta |
| Deudas archivadas (`historico/`) | 0 (0.0 MB) | 31,507 (4.4628 MB) | Histórico indexado y consultable |
| Duración total `INDEXPACK()` | — | 28.8970 s | 1 sola pasada + k-way merge |

### 4.2 Evaluación comparativa y de escalabilidad (Sharma 2019, Sec. 3.1, 3.2 y 3.4)

Configuración del benchmark comparativo: `600` archivos, `18,000` alumnos sintéticos, `87,221` registros (`10.3151 MB`, `35,085` deudas activas, `18,978` deudas canceladas), promediando **3 repeticiones** por configuración:

- **Speedup** (Sec. 3.4): $\text{Speedup} = T_{\text{secuencial}} / T_{\text{paralelo}}$ (calculado respecto a su línea base secuencial y también respecto a `PACK+INDEX` secuencial).
- **Eficiencia** (Sec. 3.2): $\text{Eficiencia} = \text{Speedup} / p$.
- **Tasa de utilización** (Sec. 3.2): $\text{Utilización (\%)} = (\text{Tiempo activo} / (T_{\text{pared}} \times p)) \times 100$.

| Estrategia | Procesos ($p$) | Tiempo Prom (s) | Min / Max (s) | Speedup (propio) | Speedup vs `PACK+INDEX` seq | Eficiencia | I/O Throughput (MB/s) | Throughput (reg/s) | Utilización (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `PACK+INDEX` (secuencial) | 1 | 25.1773 | 22.34 / 29.95 | 1.0000x | 1.0000x | 100.0% | 0.4097 | 3,464.27 | 99.99% |
| `PACK+INDEX` (8 procesos) | 8 | 19.5787 | 17.90 / 20.78 | 1.2860x | 1.2860x | 16.1% | 0.5269 | 4,454.90 | 57.52% |
| `INDEXPACK` (secuencial) | 1 | 22.0421 | 18.90 / 28.03 | 1.0000x | 1.1422x | 100.0% | 0.4680 | 3,957.03 | 100.00% |
| `INDEXPACK` (2 procesos) | 2 | 24.1841 | 19.17 / 28.66 | 0.9114x | 1.0411x | 45.6% | 0.4265 | 3,606.54 | 83.99% |
| **`INDEXPACK` (4 procesos)** | **4** | **10.0372** | **8.65 / 10.73** | **2.1960x** | **2.5084x** | **54.9%** | **1.0277** | **8,689.74** | **69.97%** |
| `INDEXPACK` (8 procesos) | 8 | 24.7601 | 16.69 / 38.50 | 0.8902x | 1.0168x | 11.1% | 0.4166 | 3,522.64 | 67.07% |

### 4.3 Comparación de consulta: Índice $O(\log n)$ vs Barrido Secuencial

| Escenario | Consulta | Coincidencias | Búsqueda por Índice (ms) | Barrido Secuencial (ms) | Speedup de consulta |
|---|---|---:|---:|---:|---:|
| Repo activo **3,000 archivos** (113,717 reg.) | `codigo = "2020000001"` | 3 | **112.4203 ms** | 15,157.4134 ms | **134.83x** |
| Benchmark **600 archivos** (87,221 reg.) | `codigo = "2020000500"` | 0 | **32.2706 ms** | 1,489.1001 ms | **46.14x** |

---

## 5. Discusión de Limitaciones (Sharma 2019, Sec. 6.1 y 6.4)

Los resultados experimentales evidencian directamente las limitaciones descritas por Himanshu Sharma en las secciones **6.1** (latencia y ancho de banda) y **6.4** (contención de recursos):

1. **Contención de I/O de disco y `fsync` en Windows/Block Storage ($p = 8$):**
   Aunque la máquina dispone de 8 núcleos lógicos, el mejor rendimiento se obtuvo con **$p = 4$ procesos** (`10.0372 s`, `2.5084x` respecto a `PACK+INDEX` secuencial, `1.0277 MB/s`), mientras que subir a **$p = 8$ procesos** degradó el tiempo promedio a `24.7601 s` (con picos de `38.5046 s` y un tiempo activo acumulado de `132.85 s`, es decir, baja utilización efectiva de `67.07%` y eficiencia de `11.1%`). Esto se debe a que `PACK()` e `INDEXPACK()` ejecutan `os.fsync()` y `os.replace()` por cada archivo particionado (600 archivos $\times$ escritura de datos + escritura de índice local): con 8 procesos simultáneos compitiendo por la cola de escritura del mismo disco físico y el sistema de metadatos NTFS, se satura el ancho de banda de I/O y se incrementa la latencia por bloqueo de metadatos.
2. **Sobrecarga de creación de procesos en Windows (`spawn`) para $p = 2$:**
   Con $p = 2$ procesos (`24.1841 s`) no se superó al modo secuencial sin pool (`22.0421 s`), debido al costo de arranque de intérpretes `spawn` de `multiprocessing` en Windows, serialización de argumentos y competencia sobre la misma unidad de almacenamiento frente a una carga de `10.3 MB` repartida en muchos archivos pequeños.
3. **Fases secuenciales (Ley de Amdahl) y CPU de instancia en Render:**
   El *k-way merge* global final, el archivado append-only en `historico_deudas.bin` y la indexación del histórico se ejecutan en fase secuencial tras la barrera de los *workers*, acotando la eficiencia teórica conforme crece $p$. Asimismo, en una instancia Starter de Render (CPU compartida/limitada y *block storage* en red en `/var/data`), el *right-sizing* (Sec. 4.4) recomienda configurar `workers` en `2`–`4` en lugar de saturar todos los hilos virtuales.

---

## 6. Conclusiones (Avance al 50%)

1. **Superioridad de `INDEXPACK()`:** En ejecución secuencial, `INDEXPACK()` (`22.0421 s`) superó a `PACK() + INDEX()` (`25.1773 s`), y en su punto óptimo paralelo (**4 procesos**, `10.0372 s`) alcanzó un **speedup de `2.196x`** respecto a `INDEXPACK()` secuencial y **`2.508x`** frente a `PACK() + INDEX()` secuencial, duplicando el throughput hasta **`8,689.74 reg/s`** (`1.0277 MB/s`).
2. **Eficacia de la indexación $O(\log n)$:** En el repositorio completo de **3,000 archivos**, la consulta por código mediante búsqueda binaria con `seek()` redujo la latencia de **`15.16 s`** (barrido secuencial) a **`112.42 ms`** (**`134.83x` más rápido**).
3. **Integridad y auditoría verificadas:** Las **7 pruebas `pytest`** confirmaron la preservación de las `58,552` deudas vigentes en el repositorio de 3,000 archivos, la recuperación de **`4.4628 MB` (`25.99%`)**, el archivado íntegro de `31,507` deudas canceladas en `DATA_DIR/historico/` y la equivalencia exacta entre `INDEXPACK()` y `PACK() + INDEX()`.
4. **Trabajo pendiente para el 100%:** Despliegue en Render con disco persistente en `/var/data`, ejecución de la matriz de benchmark directamente sobre el *cloud block storage* de Render para contrastar latencias locales vs nube, y ajustes finales de granularidad de lotes (`right-sizing` adaptativo).
