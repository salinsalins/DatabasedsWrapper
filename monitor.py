import asyncio
import json
import logging
import os
import time

from config import (
    PROXY_VERSION,
    TANGO_ATTR_DB1_ALIVE,
    TANGO_ATTR_DB2_ALIVE,
    TANGO_ATTR_STATUS_MSG,
    TANGO_SYNC_INTERVAL,
)

try:
    import tango
    HAS_TANGO = True
except ImportError:
    tango = None
    HAS_TANGO = False

logger = logging.getLogger("TangoDualProxy")


class TangoNotifier:
    # Синхронный клиент для отправки аварийных изменений статуса DB1/DB2 в Tango Device Server
    def __init__(self, device_name: str):
        self.device_name = device_name
        self.proxy = None

    def _ensure_proxy(self):
        if not HAS_TANGO:
            return None
        if self.proxy is None:
            dev = tango.DeviceProxy(self.device_name)
            dev.set_timeout_millis(2000)
            self.proxy = dev
        return self.proxy

    def push_status_sync(self, db1_alive: bool | None, db2_alive: bool | None, summary_msg: str) -> bool:
        if not HAS_TANGO:
            logger.warning("PyTango is not installed; skipping Tango attribute notification.")
            return False

        try:
            dev = self._ensure_proxy()
            attrs = []
            if db1_alive is not None:
                attrs.append((TANGO_ATTR_DB1_ALIVE, bool(db1_alive)))
            if db2_alive is not None:
                attrs.append((TANGO_ATTR_DB2_ALIVE, bool(db2_alive)))
            if TANGO_ATTR_STATUS_MSG:
                attrs.append((TANGO_ATTR_STATUS_MSG, summary_msg))

            if attrs:
                dev.write_attributes(attrs)
            logger.info(
                f"Updated Tango attributes on {self.device_name}: DB1={db1_alive}, DB2={db2_alive}"
            )
            return True
        except Exception as e:
            self.proxy = None
            logger.warning(f"Failed to write Tango attributes to {self.device_name}: {e}")
            return False


class ProxyMonitor:
    # Агрегирует состояние DB1/DB2 по всем сессиям и синхронизирует статус с Tango и JSON-файлом
    def __init__(
        self,
        status_file: str | None = None,
        tango_notifier: TangoNotifier | None = None,
        proxy_version: str = PROXY_VERSION,
    ):
        self.status_file = status_file
        self.tango_notifier = tango_notifier
        self.proxy_version = proxy_version
        self.dirty = False
        self._push_in_progress = False
        self.state = {
            "DB1": {"alive": None, "reason": "Not initialized", "updated_at": time.time()},
            "DB2": {"alive": None, "reason": "Not initialized", "updated_at": time.time()},
        }
        self._write_status_file()

    def _write_status_file(self):
        if not self.status_file:
            return
        payload = {
            "proxy_version": self.proxy_version,
            "timestamp": time.time(),
            "both_dead": (self.state["DB1"]["alive"] is False and self.state["DB2"]["alive"] is False),
            "servers": self.state,
        }
        tmp_path = f"{self.status_file}.tmp.{os.getpid()}"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, self.status_file)
        except OSError as e:
            logger.error(f"Failed to write status file {self.status_file}: {e}")

    def _build_summary(self) -> str:
        s1 = self.state["DB1"]
        s2 = self.state["DB2"]
        return f"DB1={s1['alive']} ({s1['reason']}); DB2={s2['alive']} ({s2['reason']})"

    async def flush_to_tango(self):
        if not self.tango_notifier or self._push_in_progress:
            return
        self._push_in_progress = True
        try:
            db1_alive = self.state["DB1"]["alive"]
            db2_alive = self.state["DB2"]["alive"]
            if db1_alive is None and db2_alive is None:
                return
            summary = self._build_summary()
            loop = asyncio.get_running_loop()
            ok = await loop.run_in_executor(
                None, self.tango_notifier.push_status_sync, db1_alive, db2_alive, summary
            )
            if ok:
                self.dirty = False
        finally:
            self._push_in_progress = False

    def _schedule_tango_sync(self):
        self.dirty = True
        if not self.tango_notifier:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.flush_to_tango())
        except RuntimeError:
            pass

    async def periodic_sync_loop(self):
        while True:
            await asyncio.sleep(TANGO_SYNC_INTERVAL)
            if self.dirty:
                await self.flush_to_tango()

    def _notify_transition(self, db_name: str, alive: bool, reason: str):
        self.state[db_name] = {"alive": alive, "reason": reason, "updated_at": time.time()}
        self._write_status_file()
        self._schedule_tango_sync()

    def report_up(self, db_name: str):
        if self.state[db_name]["alive"] is not True:
            self._notify_transition(db_name, True, "Connected")

    def report_down(self, db_name: str, reason: str):
        if self.state[db_name]["alive"] is not False:
            self._notify_transition(db_name, False, reason)
