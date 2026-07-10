import asyncio
import os

import web_dashboard as bot


async def main():
    bot._trading_enabled = os.getenv("LIVE_CORE_AUTOSTART", "true").lower() == "true"
    await bot.start_updater()
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        tasks = [
            task for task in (bot._updater_thread, bot._fast_guard_thread)
            if task and not task.done()
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        bot.shutdown_cleanup()


if __name__ == "__main__":
    asyncio.run(main())
