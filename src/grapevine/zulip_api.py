from __future__ import annotations

import base64
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import aiohttp


class ZulipError(RuntimeError):
    def __init__(self, code: str, *, retryable: bool):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


@dataclass(frozen=True)
class RegisteredQueue:
    queue_id: str
    last_event_id: int
    feature_level: int
    longpoll_timeout_seconds: int


class ZulipClient:
    """Narrow asynchronous wrapper over Zulip's documented REST event system."""

    def __init__(
        self,
        site: str,
        *,
        email: str,
        api_key: str,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        if not site.startswith("https://") and not site.startswith("http://127.0.0.1"):
            raise ValueError("Zulip site must use HTTPS outside loopback")
        if not email or not api_key:
            raise ValueError("Zulip bot email and API key are required")
        self.site = site.rstrip("/")
        credentials = base64.b64encode(f"{email}:{api_key}".encode()).decode("ascii")
        self._authorization = f"Basic {credentials}"
        self._session = session
        self._owns_session = session is None

    async def __aenter__(self) -> ZulipClient:
        await self.start()
        return self

    async def __aexit__(self, *_args: object) -> None:
        await self.close()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=180))

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def register_queue(
        self,
        *,
        event_types: Sequence[str] = (
            "message",
            "update_message",
            "delete_message",
            "reaction",
            "realm_user",
            "subscription",
        ),
        all_public_streams: bool = False,
        narrow: Sequence[Sequence[str]] = (),
    ) -> RegisteredQueue:
        body = {
            "event_types": json.dumps(list(event_types), separators=(",", ":")),
            "all_public_streams": json.dumps(all_public_streams),
            "apply_markdown": "false",
            "client_gravatar": "true",
            "client_capabilities": json.dumps(
                {
                    "notification_settings_null": True,
                    # The source adapter accepts singular message_id testimony.
                    # Do not ask Zulip for message_ids until that fold exists.
                    "bulk_message_deletion": False,
                    "user_avatar_url_field_optional": True,
                    "empty_topic_name": True,
                },
                separators=(",", ":"),
            ),
        }
        if narrow:
            body["narrow"] = json.dumps([list(value) for value in narrow], separators=(",", ":"))
        payload = await self._request("POST", "/api/v1/register", data=body)
        queue_id = payload.get("queue_id")
        last_event_id = payload.get("last_event_id")
        feature_level = payload.get("zulip_feature_level", 0)
        timeout = payload.get(
            "event_queue_longpoll_timeout_seconds",
            payload.get("idle_queue_timeout_secs", 150),
        )
        if (
            not isinstance(queue_id, str)
            or not queue_id
            or not isinstance(last_event_id, int)
            or isinstance(last_event_id, bool)
            or not isinstance(feature_level, int)
            or isinstance(feature_level, bool)
            or not isinstance(timeout, int)
            or isinstance(timeout, bool)
            or timeout < 30
        ):
            raise ZulipError("register-contract-invalid", retryable=False)
        return RegisteredQueue(queue_id, last_event_id, feature_level, timeout)

    async def get_events(self, *, queue_id: str, last_event_id: int) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            "/api/v1/events",
            params={"queue_id": queue_id, "last_event_id": str(last_event_id)},
        )
        events = payload.get("events")
        if not isinstance(events, list) or any(not isinstance(event, Mapping) for event in events):
            raise ZulipError("events-contract-invalid", retryable=False)
        return [dict(event) for event in events]

    async def get_messages(
        self,
        *,
        anchor: str | int = "newest",
        num_before: int = 100,
        num_after: int = 0,
        narrow: Sequence[Mapping[str, str]] = (),
    ) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            "/api/v1/messages",
            params={
                "anchor": str(anchor),
                "num_before": str(num_before),
                "num_after": str(num_after),
                "apply_markdown": "false",
                "allow_empty_topic_name": "true",
                "narrow": json.dumps(list(narrow), separators=(",", ":")),
            },
        )
        messages = payload.get("messages")
        if not isinstance(messages, list) or any(
            not isinstance(message, Mapping) for message in messages
        ):
            raise ZulipError("messages-contract-invalid", retryable=False)
        return [dict(message) for message in messages]

    async def get_own_user(self) -> dict[str, Any]:
        payload = await self._request("GET", "/api/v1/users/me")
        if not isinstance(payload.get("user_id"), int):
            raise ZulipError("own-user-contract-invalid", retryable=False)
        return payload

    async def get_user_by_email(self, email: str) -> dict[str, Any]:
        payload = await self._request("GET", f"/api/v1/users/{quote(email, safe='')}")
        if not isinstance(payload.get("user_id"), int):
            raise ZulipError("user-contract-invalid", retryable=False)
        return payload

    async def fetch_api_key(self, token: str) -> tuple[str, str]:
        if not token or len(token) > 16_384:
            raise ValueError("Zulip JWT token is invalid")
        payload = await self._request(
            "POST",
            "/api/v1/jwt/fetch_api_key",
            data={"token": token},
            authenticated=False,
        )
        email = payload.get("email")
        api_key = payload.get("api_key")
        if not isinstance(email, str) or not email or not isinstance(api_key, str) or not api_key:
            raise ZulipError("jwt-key-contract-invalid", retryable=False)
        return email, api_key

    async def send_message(
        self,
        *,
        message_type: str,
        to: str | Sequence[int],
        content: str,
        topic: str | None = None,
    ) -> int:
        if message_type not in {"channel", "stream", "direct"}:
            raise ValueError("Zulip message type must be channel, stream, or direct")
        if not content:
            raise ValueError("Zulip content must not be empty")
        body = {
            "type": message_type,
            "to": to if isinstance(to, str) else json.dumps(list(to), separators=(",", ":")),
            "content": content,
        }
        if topic is not None:
            body["topic"] = topic
        payload = await self._request("POST", "/api/v1/messages", data=body)
        message_id = payload.get("id")
        if not isinstance(message_id, int) or isinstance(message_id, bool) or message_id < 1:
            raise ZulipError("send-contract-invalid", retryable=False)
        return message_id

    async def _request(
        self,
        method: str,
        path: str,
        *,
        data: Mapping[str, Any] | None = None,
        params: Mapping[str, str] | None = None,
        authenticated: bool = True,
    ) -> dict[str, Any]:
        await self.start()
        assert self._session is not None
        try:
            headers = {
                "accept": "application/json",
                "user-agent": "Sophia-Grapevine/0.1",
            }
            if authenticated:
                headers["authorization"] = self._authorization
            async with self._session.request(
                method,
                f"{self.site}{path}",
                data=data,
                params=params,
                headers=headers,
            ) as response:
                raw = await response.content.read(2 * 1024 * 1024 + 1)
                if len(raw) > 2 * 1024 * 1024:
                    raise ZulipError("response-too-large", retryable=False)
                try:
                    payload = json.loads(raw)
                except (UnicodeDecodeError, json.JSONDecodeError) as error:
                    raise ZulipError(
                        "non-json-response", retryable=response.status >= 500
                    ) from error
                if not isinstance(payload, dict):
                    raise ZulipError("response-contract-invalid", retryable=False)
                if response.status >= 400 or payload.get("result") == "error":
                    code = str(payload.get("code", f"http-{response.status}"))
                    retryable = response.status == 429 or response.status >= 500
                    if code == "BAD_EVENT_QUEUE_ID":
                        retryable = True
                    raise ZulipError(code, retryable=retryable)
                return payload
        except ZulipError:
            raise
        except (aiohttp.ClientError, TimeoutError, OSError) as error:
            raise ZulipError("transport-failure", retryable=True) from error
