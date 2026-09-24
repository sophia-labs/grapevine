from __future__ import annotations

import time
from dataclasses import dataclass

import jwt

from .zulip_api import ZulipClient, ZulipError


class IdentityLinkError(RuntimeError):
    """A Cognito assertion cannot be bound to the claimed Zulip user."""


@dataclass(frozen=True)
class IdentityAssertion:
    cognito_sub: str
    cognito_email: str
    graph_owner: str
    graph_id: str


@dataclass(frozen=True)
class IdentityLink:
    cognito_sub: str
    cognito_email: str
    zulip_user_id: int
    zulip_api_email: str
    linked_at_ms: int

    def public_dict(self) -> dict[str, object]:
        return {
            "cognitoSub": self.cognito_sub,
            "cognitoEmail": self.cognito_email,
            "zulipUserId": self.zulip_user_id,
            "zulipApiEmail": self.zulip_api_email,
            "linkedAtMs": self.linked_at_ms,
        }


@dataclass(frozen=True)
class MessageTarget:
    target_id: str
    channel: str
    topic: str
    label: str
    agent_ref: str | None = None

    @classmethod
    def parse(cls, value: object) -> MessageTarget:
        if not isinstance(value, dict):
            raise ValueError("each Grapevine send target must be an object")
        target_id = value.get("id")
        channel = value.get("channel")
        topic = value.get("topic")
        label = value.get("label", topic)
        fields = (target_id, channel, topic, label)
        if not all(isinstance(field, str) and field.strip() for field in fields):
            raise ValueError("send target id, channel, topic, and label are required")
        if len(target_id) > 80 or any(character.isspace() for character in target_id):
            raise ValueError("send target id must be a compact token")
        if max(len(channel), len(topic), len(label)) > 256:
            raise ValueError("send target field is too long")
        agent_ref = value.get("agentRef")
        if agent_ref is not None and (
            not isinstance(agent_ref, str) or not agent_ref.startswith("urn:")
            or len(agent_ref) > 512 or any(character.isspace() for character in agent_ref)
        ):
            raise ValueError("send target agentRef must be an explicit Agent URN")
        return cls(target_id, channel, topic, label, agent_ref)

    def public_dict(self) -> dict[str, str]:
        return {
            "id": self.target_id,
            "channel": self.channel,
            "topic": self.topic,
            "label": self.label,
            **({"agentRef": self.agent_ref} if self.agent_ref is not None else {}),
        }


@dataclass
class ResolvedZulipIdentity:
    link: IdentityLink
    client: ZulipClient


class ZulipIdentityBroker:
    """Exchange a verified Cognito email for an ephemeral Zulip user API key.

    The configured Zulip realm validates a short-lived JWT signed by this edge.
    Grapevine never persists the returned API key.
    """

    def __init__(
        self,
        site: str,
        *,
        jwt_secret: str,
        jwt_algorithm: str = "HS256",
        token_lifetime_seconds: int = 60,
    ) -> None:
        if jwt_algorithm != "HS256":
            raise ValueError("Grapevine v1 supports only Zulip JWT HS256")
        if len(jwt_secret.encode()) < 32:
            raise ValueError("Zulip JWT secret must carry at least 256 bits")
        if not 10 <= token_lifetime_seconds <= 300:
            raise ValueError("Zulip JWT lifetime must be 10-300 seconds")
        self.site = site
        self.jwt_secret = jwt_secret
        self.jwt_algorithm = jwt_algorithm
        self.token_lifetime_seconds = token_lifetime_seconds

    async def resolve(self, assertion: IdentityAssertion) -> ResolvedZulipIdentity:
        email = assertion.cognito_email.strip().casefold()
        if not email or "@" not in email or len(email) > 320:
            raise IdentityLinkError("verified Cognito email is invalid")
        now = int(time.time())
        token = jwt.encode(
            {"email": email, "iat": now, "exp": now + self.token_lifetime_seconds},
            self.jwt_secret,
            algorithm=self.jwt_algorithm,
        )
        bootstrap = ZulipClient(self.site, email="jwt-bootstrap", api_key="jwt-bootstrap")
        try:
            await bootstrap.start()
            api_email, api_key = await bootstrap.fetch_api_key(token)
        finally:
            await bootstrap.close()
        client = ZulipClient(self.site, email=api_email, api_key=api_key)
        try:
            await client.start()
            user = await client.get_own_user()
            user_id = user.get("user_id")
            if not isinstance(user_id, int) or isinstance(user_id, bool) or user_id < 1:
                raise IdentityLinkError("Zulip user identity omitted user_id")
            delivery_email = user.get("delivery_email")
            if isinstance(delivery_email, str) and delivery_email.casefold() != email:
                raise IdentityLinkError("Cognito and Zulip delivery emails disagree")
            link = IdentityLink(
                assertion.cognito_sub,
                email,
                user_id,
                api_email,
                int(time.time() * 1000),
            )
            return ResolvedZulipIdentity(link, client)
        except (IdentityLinkError, ZulipError):
            await client.close()
            raise
