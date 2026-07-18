import asyncio

import aiohttp


class BotSession:
    def __init__(self):
        self._http_sessions: dict[int, aiohttp.ClientSession] = {}

    async def init(self) -> aiohttp.ClientSession:
        return await self.http_session()

    async def http_session(self) -> aiohttp.ClientSession:
        loop_id = id(asyncio.get_running_loop())
        session = self._http_sessions.get(loop_id)
        if session is None or session.closed:
            timeout = aiohttp.ClientTimeout(total=10)
            connector = aiohttp.TCPConnector(
                resolver=aiohttp.ThreadedResolver(),
                ttl_dns_cache=300,
                limit=200,
                enable_cleanup_closed=True,
            )
            session = aiohttp.ClientSession(timeout=timeout, connector=connector)
            self._http_sessions[loop_id] = session
        return session

    async def open_ws(self, url: str, **kwargs) -> aiohttp.ClientWebSocketResponse:
        session = await self.http_session()
        return await session.ws_connect(url, **kwargs)

    async def close(self) -> None:
        sessions = list(self._http_sessions.values())
        self._http_sessions.clear()
        for session in sessions:
            if not session.closed:
                await session.close()


BOT_SESSION = BotSession()
