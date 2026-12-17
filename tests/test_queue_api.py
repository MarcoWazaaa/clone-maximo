"""Pruebas de cola persistente SQLite, recuperación ante fallos y API FastAPI."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from api.main import create_app
from core.config import get_settings
from core.metadata import get_conn, init_db, utc_now_iso
from core.queue import JobQueueManager


def test_queue_recovery_and_orphan_cleanup(tmp_path: Path) -> None:
    settings = get_settings(tmp_path)
    init_db(settings.meta_db_path)

    # Simular un trabajo interrumpido "en proceso" y un temporal huérfano
    orphan = settings.repo_dir / "F0001.bin.ipack.99999.tmp"
    orphan.parent.mkdir(parents=True, exist_ok=True)
    orphan.write_bytes(b"basura")

    with get_conn(settings.meta_db_path) as conn:
        conn.execute(
            "INSERT INTO jobs (job_type, params_json, status, created_at, started_at) VALUES (?, ?, 'en proceso', ?, ?)",
            ("INDEXPACK", "{}", utc_now_iso(), utc_now_iso()),
        )

    qm = JobQueueManager(settings)
    rec = qm.initialize_and_recover()
    assert rec["recovered_jobs"] == 1
    assert rec["removed_temps"] == 1
    assert not orphan.exists()

    jobs = qm.list_jobs()
    assert jobs[0]["status"] == "pendiente"
    assert jobs[0]["started_at"] is None


def test_api_end_to_end_and_ephemeral_detection(tmp_path: Path) -> None:
    app = create_app(data_dir_override=tmp_path, start_worker=False)
    with TestClient(app) as client:
        h = client.get("/health")
        assert h.status_code == 200
        assert h.json()["status"] == "ok"

        # Encolar generación y ejecutar sincrónicamente mediante la cola
        r_gen = client.post(
            "/api/generate",
            json={"num_files": 12, "num_students": 40, "debts_per_student": 2, "cancelled_ratio": 0.25, "seed": 9},
        )
        assert r_gen.status_code == 200
        job_id = r_gen.json()["job_id"]
        finished = app.state.queue.run_next_sync()
        assert finished["id"] == job_id
        assert finished["status"] == "terminado"

        # Consultar deudas pendientes de un alumno
        q = client.get("/api/deudas", params={"codigo": "2020000001"})
        assert q.status_code == 200
        data = q.json()
        assert data["student"]["codigo"] == "2020000001"

        # Registrar una nueva deuda y cancelarla por pago
        r_new = client.post(
            "/api/deudas",
            json={
                "alumno_codigo": "2020000001",
                "concepto": "Constancia de estudios",
                "monto": 25.00,
                "fecha_emision": "2026-03-05",
                "fecha_vencimiento": "2026-04-05",
            },
        )
        assert r_new.status_code == 200
        deuda_id = r_new.json()["deuda_id"]

        r_cancel = client.post(
            f"/api/deudas/{deuda_id}/cancelar",
            json={"modo": "pago", "comprobante": "BOL-TEST-001"},
        )
        assert r_cancel.status_code == 200
        assert r_cancel.json()["marked_deleted"] is True

        # Ejecutar INDEXPACK via cola
        r_ip = client.post("/api/ops/indexpack", json={})
        assert r_ip.status_code == 200
        ip_done = app.state.queue.run_next_sync()
        assert ip_done["status"] == "terminado"
        assert ip_done["result"]["archived_debts"] >= 1

        # Verificar que la deuda cancelada ya aparece en el histórico consultable por índice
        q_hist = client.get(
            "/api/deudas",
            params={"codigo": "2020000001", "estado": "cancelada", "include_historico": True},
        )
        assert q_hist.status_code == 200
        hist_ids = {d["id"] for d in q_hist.json()["historico_debts"]}
        assert deuda_id in hist_ids

    # Verificar detección de almacenamiento efímero para /tmp
    s_tmp = get_settings("/tmp/lsdfms_test_ephemeral")
    assert s_tmp.ephemeral_storage is True


def test_file_lock_manager_mutual_exclusion() -> None:
    import threading
    import time
    from core.queue import FileLockManager

    lm = FileLockManager()
    events: list[str] = []

    def worker_a() -> None:
        with lm.lock_files([1, 2]):
            events.append("a_enter")
            time.sleep(0.15)
            events.append("a_exit")

    def worker_b() -> None:
        time.sleep(0.03)
        with lm.lock_files([2, 3]):
            events.append("b_enter")
            events.append("b_exit")

    t1 = threading.Thread(target=worker_a)
    t2 = threading.Thread(target=worker_b)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # worker_b no puede entrar al archivo 2 hasta que worker_a salga
    assert events.index("a_exit") < events.index("b_enter")
