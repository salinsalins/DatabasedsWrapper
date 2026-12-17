import asyncio
import logging

from config import (
    PROXY_HOST,
    PROXY_PORT,
    STATUS_FILE_PATH,
    TANGO_DEVICE_NAME,
    TANGO_NOTIFY_ENABLED,
)
from monitor import ProxyMonitor, TangoNotifier
from session import ClientSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("TangoDualProxy")


async def main():
    tango_notifier = TangoNotifier(TANGO_DEVICE_NAME) if TANGO_NOTIFY_ENABLED else None
    monitor = ProxyMonitor(status_file=STATUS_FILE_PATH, tango_notifier=tango_notifier)

    sync_task = asyncio.create_task(monitor.periodic_sync_loop())

    server = await asyncio.start_server(
        lambda r, w: ClientSession(r, w, monitor).run(),
        PROXY_HOST,
        PROXY_PORT,
        reuse_address=True
    )
    logger.info(f"Dual proxy started on {PROXY_HOST}:{PROXY_PORT}")
    try:
        async with server:
            await server.serve_forever()
    finally:
        sync_task.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Proxy stopped.")
