import json
import logging
import urllib.request
from tango import AttrWriteType, DevState
from tango.server import Device, attribute, command, device_property

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DualProxyMonitorDS")

DS_VERSION = "1.3.0"


class DualProxyMonitor(Device):
    # Tango Device Server для мониторинга, статистики и управления GIOP Dual Proxy

    StatusFilePath = device_property(
        dtype=str,
        default_value="/dev/shm/tango_dual_proxy_status.json",
        doc="Резервный путь к JSON-файлу статуса прокси",
    )

    ProxyControlUrl = device_property(
        dtype=str,
        default_value="http://127.0.0.1:10003/command",
        doc="URL HTTP API управления работающим прокси",
    )

    def init_device(self):
        super().init_device()
        self._db1_alive = True
        self._db2_alive = True
        self._proxy_status_msg = "Initialized (waiting for proxy status update)"
        self._proxy_version = "unknown"

        self.set_change_event("DB1_Alive", True, False)
        self.set_change_event("DB2_Alive", True, False)
        self.set_change_event("ProxyStatusMessage", True, False)
        self.set_change_event("ProxyVersion", True, False)

        # Пробуем сразу считать версию при старте, если прокси уже запущен
        self._refresh_proxy_version(silent=True)
        self._update_device_state()
        logger.info(
            f"Device {self.get_name()} (DS v{DS_VERSION}, proxy v{self._proxy_version}) initialized."
        )

    def _update_cached_version(self, new_version: str | None):
        if not new_version:
            return
        ver = str(new_version).strip()
        if ver and ver != self._proxy_version:
            old_ver = self._proxy_version
            self._proxy_version = ver
            self.push_change_event("ProxyVersion", self._proxy_version)
            if old_ver != "unknown":
                logger.info(f"Detected proxy version change: {old_ver} -> {self._proxy_version}")

    def _send_proxy_cmd(self, payload: dict) -> str:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            self.ProxyControlUrl,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                raw_text = resp.read().decode("utf-8")
        except Exception as e:
            raise RuntimeError(f"Failed to query {self.ProxyControlUrl}: {e}") from e

        # Автоматически обновляем ProxyVersion из любого ответа прокси, где она присутствует
        try:
            parsed = json.loads(raw_text)
            if isinstance(parsed, dict) and "proxy_version" in parsed:
                self._update_cached_version(parsed["proxy_version"])
        except json.JSONDecodeError:
            pass

        return raw_text

    def _refresh_proxy_version(self, silent: bool = False) -> str:
        try:
            self._send_proxy_cmd({"cmd": "version"})
        except Exception as e:
            if not silent:
                logger.warning(f"Unable to read proxy version from {self.ProxyControlUrl}: {e}")
        return self._proxy_version

    def _fetch_stats(self) -> dict:
        raw = self._send_proxy_cmd({"cmd": "stats"})
        return json.loads(raw).get("stats", {})

    def _update_device_state(self):
        if not self._db1_alive and not self._db2_alive:
            self.set_state(DevState.FAULT)
            self.set_status(f"CRITICAL: Both DB1 and DB2 are unavailable! {self._proxy_status_msg}")
        elif not self._db1_alive or not self._db2_alive:
            self.set_state(DevState.ALARM)
            self.set_status(f"WARNING: Database redundancy degraded. {self._proxy_status_msg}")
        else:
            self.set_state(DevState.ON)
            self.set_status(f"OK: Both DB1 and DB2 are active. {self._proxy_status_msg}")

    @attribute(
        dtype=bool,
        access=AttrWriteType.READ_WRITE,
        label="DB1 Alive",
        doc="Состояние доступности основного сервера Tango DataBaseds (DB1)",
    )
    def DB1_Alive(self) -> bool:
        return self._db1_alive

    @DB1_Alive.write
    def DB1_Alive(self, value: bool):
        val = bool(value)
        changed = (self._db1_alive != val)
        self._db1_alive = val
        self._update_device_state()
        if changed:
            self.push_change_event("DB1_Alive", self._db1_alive)

    @attribute(
        dtype=bool,
        access=AttrWriteType.READ_WRITE,
        label="DB2 Alive",
        doc="Состояние доступности резервного сервера Tango DataBaseds (DB2)",
    )
    def DB2_Alive(self) -> bool:
        return self._db2_alive

    @DB2_Alive.write
    def DB2_Alive(self, value: bool):
        val = bool(value)
        changed = (self._db2_alive != val)
        self._db2_alive = val
        self._update_device_state()
        if changed:
            self.push_change_event("DB2_Alive", self._db2_alive)

    @attribute(
        dtype=str,
        access=AttrWriteType.READ_WRITE,
        label="Proxy Status Message",
        doc="Текстовая сводка состояния серверов DB1/DB2 и причин сбоев",
    )
    def ProxyStatusMessage(self) -> str:
        return self._proxy_status_msg

    @ProxyStatusMessage.write
    def ProxyStatusMessage(self, value: str):
        msg = str(value)
        changed = (self._proxy_status_msg != msg)
        self._proxy_status_msg = msg
        self._update_device_state()
        if changed:
            self.push_change_event("ProxyStatusMessage", self._proxy_status_msg)

    @attribute(
        dtype=str,
        access=AttrWriteType.READ,
        label="Proxy Version",
        doc="Актуальная версия запущенного экземпляра GIOP Dual Proxy (только чтение)",
    )
    def ProxyVersion(self) -> str:
        return self._refresh_proxy_version(silent=True)

    @attribute(
        dtype=str,
        access=AttrWriteType.READ,
        label="DS Version",
        doc="Версия Tango Device Server мониторинга",
    )
    def DSVersion(self) -> str:
        return DS_VERSION

    @attribute(
        dtype=float,
        access=AttrWriteType.READ,
        unit="ms",
        format="%8.3f",
        label="DB1 Avg Latency",
        doc="Среднее время ответа DB1 по скользящему окну (мс)",
    )
    def DB1_AvgLatencyMs(self) -> float:
        st = self._fetch_stats().get("DB1", {}).get("window", {})
        val = st.get("avg_ms")
        return float(val) if val is not None else -1.0

    @attribute(
        dtype=float,
        access=AttrWriteType.READ,
        unit="ms",
        format="%8.3f",
        label="DB2 Avg Latency",
        doc="Среднее время ответа DB2 по скользящему окну (мс)",
    )
    def DB2_AvgLatencyMs(self) -> float:
        st = self._fetch_stats().get("DB2", {}).get("window", {})
        val = st.get("avg_ms")
        return float(val) if val is not None else -1.0

    @attribute(
        dtype=float,
        access=AttrWriteType.READ,
        unit="ms",
        format="%8.3f",
        label="DB1 P95 Latency",
        doc="95-й перцентиль времени ответа DB1 (мс)",
    )
    def DB1_P95LatencyMs(self) -> float:
        st = self._fetch_stats().get("DB1", {}).get("window", {})
        val = st.get("p95_ms")
        return float(val) if val is not None else -1.0

    @attribute(
        dtype=float,
        access=AttrWriteType.READ,
        unit="ms",
        format="%8.3f",
        label="DB2 P95 Latency",
        doc="95-й перцентиль времени ответа DB2 (мс)",
    )
    def DB2_P95LatencyMs(self) -> float:
        st = self._fetch_stats().get("DB2", {}).get("window", {})
        val = st.get("p95_ms")
        return float(val) if val is not None else -1.0

    @command(doc_in="Сбросить состояние атрибутов в номинальное (True/ON)")
    def ResetStatus(self):
        self._db1_alive = True
        self._db2_alive = True
        self._proxy_status_msg = "Manually reset to OK"
        self._update_device_state()
        self.push_change_event("DB1_Alive", self._db1_alive)
        self.push_change_event("DB2_Alive", self._db2_alive)
        self.push_change_event("ProxyStatusMessage", self._proxy_status_msg)

    @command(
        dtype_in=str,
        dtype_out=str,
        doc_in="Режим маршрутизации ответов прокси: AUTO, DB1 или DB2",
        doc_out="JSON-ответ прокси",
    )
    def ForceDB(self, target: str) -> str:
        return self._send_proxy_cmd({"cmd": "force_db", "target": target})

    @command(
        dtype_in=str,
        dtype_out=str,
        doc_in="Принудительный реконнект прокси к БД: ALL, DB1 или DB2",
        doc_out="JSON-ответ прокси",
    )
    def ForceReconnect(self, target: str) -> str:
        return self._send_proxy_cmd({"cmd": "reconnect", "target": target})

    @command(
        dtype_out=str,
        doc_out="Полный диагностический JSON-статус работающего прокси",
    )
    def GetProxyStatus(self) -> str:
        return self._send_proxy_cmd({"cmd": "status"})

    @command(
        dtype_out=str,
        doc_out="Версия работающего прокси (JSON)",
    )
    def GetProxyVersion(self) -> str:
        return self._send_proxy_cmd({"cmd": "version"})

    @command(
        dtype_out=str,
        doc_out="Подробная статистика времени ответа DB1 и DB2 (JSON)",
    )
    def GetLatencyStats(self) -> str:
        return self._send_proxy_cmd({"cmd": "stats"})

    @command(
        dtype_in=str,
        dtype_out=str,
        doc_in="Сбросить счётчики задержек: ALL, DB1 или DB2",
        doc_out="JSON-ответ прокси",
    )
    def ResetLatencyStats(self, target: str) -> str:
        return self._send_proxy_cmd({"cmd": "reset_stats", "target": target})


if __name__ == "__main__":
    DualProxyMonitor.run_server()
