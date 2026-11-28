"""The Matrix client-server calls Grapevine makes as an application service.

Every call authenticates with the application service's ``as_token`` and names the user it acts
as with the ``user_id`` query parameter (the spec's identity assertion); the registration's
sender user is the default.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import aiohttp


class MatrixError(RuntimeError):
    def __init__(self, errcode: str, status: int, message: str = "") -> None:
        super().__init__(f"{errcode} (HTTP {status}) {message}".strip())
        self.errcode = errcode
        self.status = status
        self.retryable = status >= 500 or status == 429


class MatrixClient:
    def __init__(
        self,
        homeserver: str,
        *,
        as_token: str,
        server_name: str,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        if not homeserver.startswith("https://") and not homeserver.startswith("http://127.0.0.1"):
            raise ValueError("a Matrix homeserver is reached over HTTPS outside loopback")
        if not as_token:
            raise ValueError("the application service token is required")
        self.homeserver = homeserver.rstrip("/")
        self.server_name = server_name
        self._authorization = f"Bearer {as_token}"
        self._session = session
        self._owns_session = session is None

    def user_id(self, localpart: str) -> str:
        return f"@{localpart}:{self.server_name}"

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60))

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def register(self, localpart: str) -> str:
        """Create a user in the application service's namespace; an existing one is fine."""
        try:
            body = await self._request(
                "POST",
                "/_matrix/client/v3/register",
                body={
                    "type": "m.login.application_service",
                    "username": localpart,
                    "inhibit_login": True,
                },
            )
            return str(body.get("user_id") or self.user_id(localpart))
        except MatrixError as error:
            if error.errcode == "M_USER_IN_USE":
                return self.user_id(localpart)
            raise

    async def whoami(self, user_id: str | None = None) -> str:
        body = await self._request("GET", "/_matrix/client/v3/account/whoami", user_id=user_id)
        value = body.get("user_id")
        if not isinstance(value, str):
            raise MatrixError("M_UNKNOWN", 200, "whoami named no user")
        return value

    async def join(self, room: str, *, user_id: str | None = None) -> str:
        body = await self._request(
            "POST", f"/_matrix/client/v3/join/{quote(room, safe='')}", body={}, user_id=user_id
        )
        return str(body.get("room_id", room))

    async def send(
        self,
        room_id: str,
        txn_id: str,
        content: Mapping[str, Any],
        *,
        user_id: str | None = None,
        event_type: str = "m.room.message",
    ) -> str:
        body = await self._request(
            "PUT",
            f"/_matrix/client/v3/rooms/{quote(room_id, safe='')}/send/"
            f"{quote(event_type, safe='')}/{quote(txn_id, safe='')}",
            body=dict(content),
            user_id=user_id,
        )
        event_id = body.get("event_id")
        if not isinstance(event_id, str) or not event_id.startswith("$"):
            raise MatrixError("M_UNKNOWN", 200, "send returned no event id")
        return event_id

    async def messages(
        self,
        room_id: str,
        *,
        limit: int,
        direction: str = "b",
        start: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        params = {"dir": direction, "limit": str(limit)}
        if start is not None:
            params["from"] = start
        return await self._request(
            "GET",
            f"/_matrix/client/v3/rooms/{quote(room_id, safe='')}/messages",
            params=params,
            user_id=user_id,
        )

    async def _request(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | None = None,
        params: Mapping[str, str] | None = None,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        await self.start()
        assert self._session is not None
        query = dict(params or {})
        if user_id is not None:
            query["user_id"] = user_id
        try:
            async with self._session.request(
                method,
                f"{self.homeserver}{path}",
                params=query,
                data=None if body is None else json.dumps(body),
                headers={
                    "authorization": self._authorization,
                    "accept": "application/json",
                    "content-type": "application/json",
                    "user-agent": "Sophia-Grapevine/0.1",
                },
            ) as response:
                raw = await response.content.read(4 * 1024 * 1024 + 1)
                try:
                    payload = json.loads(raw) if raw else {}
                except (UnicodeDecodeError, json.JSONDecodeError) as error:
                    raise MatrixError("M_NOT_JSON", response.status) from error
                if not isinstance(payload, dict):
                    raise MatrixError("M_NOT_JSON", response.status)
                if response.status >= 400:
                    raise MatrixError(
                        str(payload.get("errcode", "M_UNKNOWN")),
                        response.status,
                        str(payload.get("error", "")),
                    )
                return payload
        except (aiohttp.ClientError, TimeoutError, OSError) as error:
            raise MatrixError("M_TRANSPORT", 599, str(error)) from error
