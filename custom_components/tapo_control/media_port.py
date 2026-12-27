"""Wait for the camera's media port before each recording download.

Some cameras (seen on the C575D) keep the media port locked for about 4 minutes
after a media session closes. Connecting earlier, or retrying at once, gets no
video.

Only recording downloads wait. Thumbnail requests use the same port without
waiting, so they may fail shortly after a download on such cameras.
"""

import asyncio
import time

from .const import LOGGER

PORT_WAIT_SECONDS = 420
PORT_RETRY_SECONDS = 15
# Pause media sync this long after the port never opened.
SYNC_PAUSE_SECONDS = 1800


class MediaPortUnavailable(Exception):
    """The camera did not accept a media session in time."""


class WaitingMediaSession:
    """A media session that keeps trying to open until the camera accepts it."""

    def __init__(self, tapo, on_wait, stream_type, start_time):
        self.tapo = tapo
        self.on_wait = on_wait
        self.stream_type = stream_type
        self.start_time = start_time
        self.window_size = None
        self.session = None

    def set_window_size(self, window_size):
        self.window_size = window_size

    async def __aenter__(self):
        deadline = time.monotonic() + PORT_WAIT_SECONDS
        while True:
            session = self.tapo.getMediaSession(self.stream_type, self.start_time)
            if self.window_size is not None:
                session.set_window_size(self.window_size)
            try:
                await session.__aenter__()
                break
            except OSError as err:  # includes TimeoutError
                if time.monotonic() >= deadline:
                    raise MediaPortUnavailable(
                        f"Camera media port unavailable: {err!r}"
                    ) from err
                LOGGER.debug("Camera media port not ready, waiting: %r", err)
                self.on_wait()
                await asyncio.sleep(PORT_RETRY_SECONDS)
        self.session = session
        try:
            await self._refresh_user_id()
        except BaseException:
            await session.__aexit__(None, None, None)
            raise
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        await self.session.__aexit__(exc_type, exc, traceback)

    def transceive(self, data, **kwargs):
        return self.session.transceive(data, **kwargs)

    async def _refresh_user_id(self):
        # The download request carries the user ID, and the cached one may be
        # minutes old after waiting for the port.
        old = self.tapo.userID
        try:
            await asyncio.get_running_loop().run_in_executor(
                None, self.tapo.getUserID, True
            )
        except Exception as err:
            LOGGER.debug("Could not refresh user ID, using the old one: %s", err)
            self.tapo.userID = old


class _WaitingTapo:
    """The camera controller, but handing out waiting media sessions."""

    def __init__(self, tapo, on_wait):
        self._tapo = tapo
        self._on_wait = on_wait

    def __getattr__(self, name):
        return getattr(self._tapo, name)

    def getMediaSession(self, stream_type=None, start_time=""):
        return WaitingMediaSession(self._tapo, self._on_wait, stream_type, start_time)


def waiting_for_media_port(tapo, on_wait):
    return _WaitingTapo(tapo, on_wait)
