import logging
from tango import AttrWriteType, DevState, DispLevel
from tango.server import Device, attribute, command, device_property

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DualProxyMonitorDS")


class DualProxyMonitor(Device):
    # Tango Device Server для приема и публикации статуса серверов DB1 и DB2 от GIOP Dual Proxy

    StatusFilePath = device_property(
        dtype=str,
        default_value="/dev/shm/tango_dual_proxy_status.json",
        doc="Резервный путь к JSON-файлу статуса прокси (опционально)",
    )

    def init_device(self):
        super().init_device()
        self._db1_alive = True
        self._db2_alive = True
        self._proxy_status_msg = "Initialized (waiting for proxy status update)"

        # Включаем change_event, чтобы клиенты (Taurus/PyQt/архиваторы) могли подписываться без поллинга
        self.set_change_event("DB1_Alive", True, False)
        self.set_change_event("DB2_Alive", True, False)
        self.set_change_event("ProxyStatusMessage", True, False)

        self._update_device_state()
        logger.info(f"Device {self.get_name()} initialized.")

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
            logger.info(f"DB1_Alive updated -> {self._db1_alive}")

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
            logger.info(f"DB2_Alive updated -> {self._db2_alive}")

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
            logger.info(f"ProxyStatusMessage updated -> {self._proxy_status_msg}")

    @command(doc_in="Сбросить состояние атрибутов в номинальное (True/ON)")
    def ResetStatus(self):
        self._db1_alive = True
        self._db2_alive = True
        self._proxy_status_msg = "Manually reset to OK"
        self._update_device_state()
        self.push_change_event("DB1_Alive", self._db1_alive)
        self.push_change_event("DB2_Alive", self._db2_alive)
        self.push_change_event("ProxyStatusMessage", self._proxy_status_msg)
        logger.info("Status manually reset via ResetStatus command.")


if __name__ == "__main__":
    DualProxyMonitor.run_server()
