"""Квоты проверяются отдельными SQLite-соединениями, внешних сервисов нет."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from fleet_console.settings import Quotas
from fleet_console.store import BenchRun, Session, Store


def enqueue(store, name, owner="alice", gpu=8, session_id=None):
    run = BenchRun(id=name, owner_id=owner, status="queued", created_at="2026-11-11", session_id=session_id)
    assert store.enqueue(run, gpu, name)


@pytest.mark.parametrize("same_owner,expected", [(True, 1), (False, 2)])
def test_atomic_reservations_across_connections(tmp_path, same_owner, expected):
    path = tmp_path / "db"
    store = Store(path)
    quota = Quotas()
    for i in range(6):
        enqueue(store, str(i), "alice" if same_owner else f"user-{i}")
    barrier = Barrier(6)

    def claim(i):
        connection = Store(path)
        barrier.wait()
        try:
            return connection.admit(str(i), quota)
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=6) as pool:
        assert sum(pool.map(claim, range(6))) == expected
    rows = store.conn.execute("SELECT * FROM requests WHERE state='reserved'").fetchall()
    assert sum(r["gpu"] for r in rows) == expected * 8
    store.close()


def test_repeated_submission_cancel_and_restart(tmp_path):
    path = tmp_path / "db"
    store = Store(path)
    enqueue(store, "first")
    enqueue(store, "second")
    assert store.admit("first", Quotas())
    assert not store.admit("second", Quotas())
    duplicate = BenchRun(id="third", owner_id="alice", status="queued", created_at="now")
    assert not store.enqueue(duplicate, 8, "first")
    assert store.get_bench("third") is None
    store.close()
    store = Store(path)
    assert store.request("first")["state"] == "reserved"
    assert not store.admit("second", Quotas())
    store.release("first")
    assert store.admit("second", Quotas())
    assert not store.admit("second", Quotas())
    store.close()


def test_session_and_bench_share_reservation(tmp_path):
    store = Store(tmp_path / "db")
    session = Session(id="model", owner_id="alice", recipe="qwen", status="queued", created_at="now")
    store.enqueue(session, 8, "model-key")
    assert store.admit("model", Quotas())
    store.update_session("model", status="ready")
    enqueue(store, "bench", gpu=0, session_id="model")
    enqueue(store, "another", gpu=0, session_id="model")
    assert store.admit("bench", Quotas())
    assert not store.admit("another", Quotas())
    store.update_session("model", status="stopped")
    store.release("model")
    assert store.request("model")["state"] == "reserved"
    store.release("bench")
    assert store.request("model")["state"] == "released"
    store.close()


def test_growth_and_unknown_legacy_gpu_are_conservative(tmp_path):
    store = Store(tmp_path / "db")
    enqueue(store, "a", gpu=4)
    assert store.admit("a", Quotas())
    store.grow_reservation("a", 8, Quotas())
    with pytest.raises(ValueError, match="квоты"):
        store.grow_reservation("a", 9, Quotas())
    store.grow_reservation("a", 1, Quotas())
    assert store.request("a")["gpu"] == 8  # запрошенное уменьшение ещё не подтверждено MLSC
    store.release("a")
    store.create_session(Session(id="old", recipe="qwen", status="attention", created_at="now"))
    enqueue(store, "b", owner="bob")
    assert not store.admit("b", Quotas())
    store.update_session("old", status="stopped")
    assert store.admit("b", Quotas())
    store.close()


def test_crash_after_terminal_status_releases_reservation_on_next_admission(tmp_path):
    path = tmp_path / "db"
    store = Store(path)
    enqueue(store, "finished")
    enqueue(store, "waiting")
    assert store.admit("finished", Quotas())
    store.update_bench("finished", status="stopped")
    store.close()  # процесс оборвался до release
    store = Store(path)
    assert store.admit("waiting", Quotas())
    assert store.request("finished")["state"] == "released"
    store.close()


def test_ordered_queue_restart_and_transfer(tmp_path):
    path = tmp_path / "db"
    store = Store(path)
    for owner in ("alice", "bob"):
        store.register_user(owner)
    for key in ("first", "second", "third"):
        run = BenchRun(key, "queued", "now", owner_id="alice")
        assert store.enqueue(run, 0, key, ordered=True)
    assert store.queued("bench") == []
    assert not store.admit("first", Quotas())
    with pytest.raises(ValueError):
        store.move_bench_queue("bob", "second", -1)
    store.move_bench_queue("alice", "second", -1)
    with pytest.raises(ValueError):
        store.start_bench_queue("alice", ["first", "second", "third"])
    store.start_bench_queue("alice", ["second", "first", "third"])
    store.close()
    store = Store(path)
    quota = Quotas(user_runs=3, total_runs=5)
    assert store.queued("bench") == ["second"]
    assert store.admit("second", quota)
    assert not store.admit("first", quota)
    store.update_bench("second", status="attention")
    assert not store.admit("first", quota)
    store.set_run_ownership("admin", "second", "bob", [])
    assert not store.admit("first", quota)
    assert [r["run_id"] for r in store.bench_queue("alice")] == ["first", "third"]
    store.set_run_ownership("admin", "first", "bob", [])
    assert store.get_bench("first").status == "stopped"
    assert store.request("first")["state"] == "released"
    assert not store.admit("third", quota)
    # Обрыв после сохранения результата и перед освобождением резерва.
    store.update_bench("second", status="done")
    assert store.queued("bench") == ["third"]
    assert store.admit("third", quota)
    assert not store.admit("third", quota)
    store.close()
