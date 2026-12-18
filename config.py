# Версия прокси-сервера
PROXY_VERSION = "1.14.0"

# Конфигурация прокси-сервера, таймаутов, API управления и уведомлений Tango
PROXY_HOST = "0.0.0.0"
PROXY_PORT = 10001

# Локальный HTTP API для внешнего управления и чтения статистики
CONTROL_ENABLED = True
CONTROL_HOST = "127.0.0.1"
CONTROL_PORT = 10003

DB1_HOST = "127.0.0.1"
DB1_PORT = 10000

DB2_HOST = "127.0.0.1"
DB2_PORT = 10000

T1_FAILOVER_TIMEOUT = 1.0
DB1_MAX_TIMEOUT = 3.0
DB2_MAX_TIMEOUT = 3.0
RECONNECT_TIMEOUT = 5.0

# Настройки сбора статистики времени ответа (скользящее окно последних N замеров на сервер)
STATS_WINDOW_SIZE = 1000

# Настройки уведомлений в Tango (только аварийные статусы БД; версия читается самим Tango-сервером)
TANGO_NOTIFY_ENABLED = True
TANGO_DEVICE_NAME = "sys/dual_proxy/1"
TANGO_ATTR_DB1_ALIVE = "DB1_Alive"
TANGO_ATTR_DB2_ALIVE = "DB2_Alive"
TANGO_ATTR_STATUS_MSG = "ProxyStatusMessage"
TANGO_SYNC_INTERVAL = 10.0

# Локальный статусный файл в RAM-диске (оставьте None, чтобы отключить)
STATUS_FILE_PATH = "/dev/shm/tango_dual_proxy_status.json"

GIOP_MSG_TYPES = {
    0: "Request",
    1: "Reply",
    2: "CancelRequest",
    3: "LocateRequest",
    4: "LocateReply",
    5: "CloseConnection",
    6: "MessageError",
    7: "Fragment",
}
