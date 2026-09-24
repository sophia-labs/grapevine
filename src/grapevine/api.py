from __future__ import annotations

import asyncio
import hmac
import re
from collections.abc import Awaitable, Callable, Mapping

from aiohttp import web

from .canonical import canonical_json, sha256_bytes
from .config import Config
from .correspondence import encode_envelope
from .events import identity_link_event, normalize_backfill_message
from .identity import IdentityAssertion, IdentityLinkError, MessageTarget, ZulipIdentityBroker
from .ledger import EventLedger, SourceConflict
from .projector import project
from .zulip_api import ZulipError

NONCE_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")


class ApiError(RuntimeError):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


class GrapevineApi:
    def __init__(
        self,
        config: Config,
        ledger: EventLedger,
        *,
        on_source_commit: Callable[[], Awaitable[None]],
        identity_broker: ZulipIdentityBroker | None = None,
    ) -> None:
        self.config = config
        self.ledger = ledger
        self.on_source_commit = on_source_commit
        self.identity_broker = identity_broker or ZulipIdentityBroker(
            config.zulip_site,
            jwt_secret=config.zulip_jwt_secret,
        )
        self.targets = {target.target_id: target for target in config.message_targets}

    def install(self, app: web.Application) -> None:
        app.router.add_get("/api/v1/me", self.me)
        app.router.add_post("/api/v1/link", self.link)
        app.router.add_get("/api/v1/messages", self.messages)
        app.router.add_post("/api/v1/messages", self.send)
        app.router.add_get("/api/v1/correspondence", self.correspondence)
        app.router.add_post("/api/v1/correspondence", self.send_correspondence)

    async def me(self, request: web.Request) -> web.Response:
        try:
            assertion = self._assertion(request)
            link = await asyncio.to_thread(self.ledger.get_identity_link, assertion.cognito_sub)
            return web.json_response(
                {
                    "schema": "sophia.grapevine.browser-bootstrap.v1",
                    "identity": {
                        "cognitoSub": assertion.cognito_sub,
                        "cognitoEmail": assertion.cognito_email,
                        "link": link.public_dict() if link else None,
                    },
                    "graph": {
                        "owner": assertion.graph_owner,
                        "graphId": assertion.graph_id,
                    },
                    "targets": [target.public_dict() for target in self.targets.values()],
                    "agents": [
                        {
                            "zulipUserId": binding.zulip_user_id,
                            "agentRef": binding.agent_ref,
                            "label": binding.label,
                        }
                        for binding in self.config.agent_bindings
                    ],
                },
                headers={"cache-control": "no-store"},
            )
        except ApiError as error:
            return _error(error)

    async def link(self, request: web.Request) -> web.Response:
        resolved = None
        try:
            assertion = self._assertion(request)
            resolved = await self.identity_broker.resolve(assertion)
            link = await asyncio.to_thread(self.ledger.link_identity, resolved.link)
            event = identity_link_event(
                graph_id=self.config.graph_id,
                realm_id=self.config.realm_id,
                cognito_sub=link.cognito_sub,
                cognito_email=link.cognito_email,
                zulip_user_id=link.zulip_user_id,
                zulip_api_email=link.zulip_api_email,
            )
            await asyncio.to_thread(self.ledger.append_observation, event)
            await self.on_source_commit()
            return web.json_response(
                {"schema": "sophia.grapevine.identity-link.v1", "link": link.public_dict()},
                status=201,
                headers={"cache-control": "no-store"},
            )
        except ApiError as error:
            return _error(error)
        except IdentityLinkError:
            return _error(ApiError(409, "identity-link-refused"))
        except SourceConflict:
            return _error(ApiError(409, "identity-link-conflict"))
        except ZulipError as error:
            return _error(_zulip_api_error(error))
        finally:
            if resolved is not None:
                await resolved.client.close()

    async def messages(self, request: web.Request) -> web.Response:
        return await self._messages(request, correspondence=False)

    async def correspondence(self, request: web.Request) -> web.Response:
        return await self._messages(request, correspondence=True)

    async def _messages(self, request: web.Request, *, correspondence: bool) -> web.Response:
        resolved = None
        try:
            assertion = self._assertion(request)
            target = self._target(request.query.get("targetId"))
            link = await self._required_link(assertion)
            resolved = await self.identity_broker.resolve(assertion)
            _same_link(link.zulip_user_id, resolved.link.zulip_user_id)
            messages = await resolved.client.get_messages(
                anchor="newest",
                num_before=100,
                num_after=0,
                narrow=(
                    {"operator": "channel", "operand": target.channel},
                    {"operator": "topic", "operand": target.topic},
                ),
            )
            if not correspondence:
                body = {"schema": "sophia.grapevine.messages.v1", "messages": messages}
            else:
                # Visibility is checked by Zulip as the authenticated caller on
                # every read. Never expose the ingestion bot's larger ledger.
                events = [
                    normalize_backfill_message(
                        message, graph_id=self.config.graph_id, realm_id=self.config.realm_id
                    )
                    for message in messages
                ]
                records = (
                    [
                        record for record in project(events).records
                        if record["object_type"] == "GrapevineCorrespondence"
                    ]
                    if events else []
                )
                body = {
                    "schema": "sophia.grapevine.correspondence-read.v1",
                    "records": records,
                    "observation": "current-authorized-zulip-history",
                    "historyComplete": False,
                    "gardenPersistence": "not-attested-by-this-read",
                    "recipientAcknowledgementRecorded": False,
                    "runtimeLaunched": False,
                }
            return web.json_response(body, headers={"cache-control": "no-store"})
        except ApiError as error:
            return _error(error)
        except IdentityLinkError:
            return _error(ApiError(409, "identity-link-refused"))
        except ZulipError as error:
            return _error(_zulip_api_error(error))
        finally:
            if resolved is not None:
                await resolved.client.close()

    async def send(self, request: web.Request) -> web.Response:
        return await self._send(request, correspondence=False)

    async def send_correspondence(self, request: web.Request) -> web.Response:
        return await self._send(request, correspondence=True)

    async def _send(self, request: web.Request, *, correspondence: bool) -> web.Response:
        resolved = None
        try:
            assertion = self._assertion(request)
            body = await _json_body(request)
            target = self._target(body.get("targetId"))
            if correspondence:
                if set(body) != {"targetId", "clientNonce", "envelope"}:
                    raise ApiError(400, "correspondence-request-fields-invalid")
                try:
                    content = encode_envelope(body.get("envelope"))
                except (TypeError, ValueError) as error:
                    raise ApiError(400, "correspondence-envelope-invalid") from error
            else:
                content = body.get("content")
            nonce = body.get("clientNonce")
            if not isinstance(content, str) or not content.strip() or len(content) > 10_000:
                raise ApiError(400, "message-content-invalid")
            if not isinstance(nonce, str) or not NONCE_RE.fullmatch(nonce):
                raise ApiError(400, "client-nonce-invalid")
            link = await self._required_link(assertion)
            resolved = await self.identity_broker.resolve(assertion)
            _same_link(link.zulip_user_id, resolved.link.zulip_user_id)
            digest = sha256_bytes(
                canonical_json({"target_id": target.target_id, "content": content.strip()})
            )
            receipt, created = await asyncio.to_thread(
                self.ledger.begin_outbound,
                cognito_sub=assertion.cognito_sub,
                client_nonce=nonce,
                request_sha256=digest,
            )
            if not created:
                if receipt.state == "sent":
                    return _send_response(receipt.zulip_message_id, replay=True)
                raise ApiError(409, "outbound-delivery-ambiguous")
            message_id = await resolved.client.send_message(
                message_type="channel",
                to=target.channel,
                topic=target.topic,
                content=content.strip(),
            )
            await asyncio.to_thread(
                self.ledger.commit_outbound,
                cognito_sub=assertion.cognito_sub,
                client_nonce=nonce,
                zulip_message_id=message_id,
            )
            return _send_response(message_id, replay=False)
        except ApiError as error:
            return _error(error)
        except IdentityLinkError:
            return _error(ApiError(409, "identity-link-refused"))
        except SourceConflict:
            return _error(ApiError(409, "outbound-intent-conflict"))
        except ZulipError as error:
            return _error(_zulip_api_error(error))
        finally:
            if resolved is not None:
                await resolved.client.close()

    def _assertion(self, request: web.Request) -> IdentityAssertion:
        presented = request.headers.get("x-grapevine-internal-service", "")
        if not hmac.compare_digest(presented, self.config.api_internal_token):
            raise ApiError(401, "internal-auth-invalid")
        sub = request.headers.get("x-grapevine-user-id", "").strip()
        email = request.headers.get("x-grapevine-user-email", "").strip().casefold()
        verified = request.headers.get("x-grapevine-user-email-verified", "")
        owner = request.headers.get("x-grapevine-graph-owner", "")
        graph_id = request.headers.get("x-grapevine-graph-id", "")
        if not sub or len(sub) > 128 or not email or verified != "true":
            raise ApiError(403, "verified-cognito-email-required")
        if owner != self.config.graph_owner or graph_id != self.config.graph_id:
            raise ApiError(403, "graph-binding-disagrees")
        return IdentityAssertion(sub, email, owner, graph_id)

    async def _required_link(self, assertion: IdentityAssertion):
        link = await asyncio.to_thread(self.ledger.get_identity_link, assertion.cognito_sub)
        if link is None:
            raise ApiError(409, "identity-link-required")
        if link.cognito_email != assertion.cognito_email:
            raise ApiError(409, "identity-email-changed-relink-required")
        return link

    def _target(self, target_id: object) -> MessageTarget:
        if not isinstance(target_id, str) or target_id not in self.targets:
            raise ApiError(400, "message-target-invalid")
        return self.targets[target_id]


async def _json_body(request: web.Request) -> Mapping[str, object]:
    if request.content_type != "application/json":
        raise ApiError(415, "json-content-type-required")
    try:
        body = await request.json()
    except ValueError as error:
        raise ApiError(400, "json-body-invalid") from error
    if not isinstance(body, Mapping):
        raise ApiError(400, "json-body-invalid")
    return body


def _same_link(expected: int, actual: int) -> None:
    if expected != actual:
        raise IdentityLinkError("resolved Zulip user no longer matches the link")


def _zulip_api_error(error: ZulipError) -> ApiError:
    return ApiError(503 if error.retryable else 502, "zulip-upstream-failed")


def _error(error: ApiError) -> web.Response:
    return web.json_response(
        {"schema": "sophia.grapevine.error.v1", "code": error.code},
        status=error.status,
        headers={"cache-control": "no-store"},
    )


def _send_response(message_id: int | None, *, replay: bool) -> web.Response:
    return web.json_response(
        {
            "schema": "sophia.grapevine.send-receipt.v1",
            "zulipMessageId": message_id,
            "replay": replay,
            "delivery": "zulip-accepted",
            "gardenPersistence": "not-attested-by-this-receipt",
            "recipientAcknowledgementRecorded": False,
            "runtimeLaunched": False,
        },
        status=200 if replay else 201,
        headers={"cache-control": "no-store"},
    )
