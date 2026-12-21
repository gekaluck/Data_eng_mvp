"""Pinned structured-output LLM provider used by the agent state machine."""

import json
import os
from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

from pydantic import BaseModel

from ai_agent.agent_service.contracts import (
    FAST_MODEL_ID,
    THOROUGH_MODEL_ID,
    ServiceFailure,
)
from ai_agent.mcp_server.budget import BudgetProfile

OutputT = TypeVar("OutputT", bound=BaseModel)


class ProviderError(Exception):
    """The hosted model could not return a usable structured decision.

    `outage` is set only when the API call itself failed (HTTP error, network, timeout).
    A response that arrived but was unusable (a refusal stop, invalid JSON) leaves it None:
    the service was up, so that is an ordinary refusal, not an outage.
    """

    def __init__(self, message: str, *, outage: ServiceFailure | None = None) -> None:
        super().__init__(message)
        self.outage = outage


def describe_api_failure(exc: BaseException) -> ServiceFailure:
    """Turn an Anthropic SDK exception into one sentence a person can act on.

    Duck-typed on `status_code` and the class name, so the SDK is not imported here (it is
    loaded only when a real key is configured) and tests can use plain stand-ins.
    """
    status = getattr(exc, "status_code", None)
    names = {cls.__name__ for cls in type(exc).__mro__}

    def failure(message: str, retryable: bool) -> ServiceFailure:
        return ServiceFailure(service="model", message=message, retryable=retryable)

    if "oauth refresh failed" in str(exc) and "invalid_grant" in str(exc):
        # The SDK renews an `ant auth login` sign-in itself. When the saved sign-in is dead,
        # the token endpoint answers 400 (invalid_grant), not 401, and only a new sign-in
        # helps (I46).
        return failure(
            "The saved Anthropic sign-in has expired or was revoked. Run ant auth login "
            "again, then restart the agent service.",
            False,
        )
    if status == 401:
        return failure(
            # D066: the credential is either ANTHROPIC_API_KEY or an `ant auth login` sign-in.
            "The Anthropic API rejected the credential (HTTP 401). Check ANTHROPIC_API_KEY, "
            "or run ant auth login again if you use the sign-in, then restart the agent service.",
            False,
        )
    if status == 403:
        return failure(
            "The credential isn't allowed to use this model (HTTP 403).", False
        )
    if status == 429:
        return failure(
            "The Anthropic API is rate-limiting requests (HTTP 429). Wait a minute, "
            "then try again.",
            True,
        )
    if status == 529 or "OverloadedError" in names:
        return failure(
            "The Anthropic API is overloaded right now. Try again in a minute.", True
        )
    if isinstance(status, int) and status >= 500:
        return failure(
            f"The Anthropic API had a server error (HTTP {status}). Try again shortly.",
            True,
        )
    if isinstance(status, int):
        return failure(f"The Anthropic API rejected the request (HTTP {status}).", False)
    if "APITimeoutError" in names or isinstance(exc, TimeoutError):
        return failure("The Anthropic API didn't respond in time. Try again.", True)
    if "APIConnectionError" in names or isinstance(exc, OSError):
        return failure(
            "Couldn't reach the Anthropic API. Check the network connection.", True
        )
    return failure(
        f"The model call failed unexpectedly ({type(exc).__name__}). Try again.", True
    )


@dataclass(frozen=True, slots=True)
class LlmUsage:
    """Provider-reported token counts retained for traces and eval efficiency."""

    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0


@dataclass(frozen=True, slots=True)
class LlmGeneration(Generic[OutputT]):
    """One validated decision plus provider response metadata."""

    output: OutputT
    response_id: str | None = None
    stop_reason: str | None = None
    usage: LlmUsage | None = None


class StructuredLlm(Protocol):
    """Small provider seam used by production Claude and deterministic test fakes."""

    def model_id(self, profile: BudgetProfile) -> str: ...

    async def generate(
        self,
        *,
        profile: BudgetProfile,
        stage: str,
        system: str,
        prompt: str,
        output_type: type[OutputT],
    ) -> LlmGeneration[OutputT]: ...


def _let_sdk_save_renewed_sign_in() -> None:
    """Give Windows Python before 3.13 the ``os.fchmod`` the Anthropic SDK calls (I47).

    A sign-in's refresh token works once: each renewal returns a new one, which the SDK must
    save. Before SDK 2.9 that save calls ``os.fchmod``, missing here, so it crashed after the
    old token was used up and the sign-in was dead. Doing nothing is safe: Windows ignores
    these POSIX mode bits, and the file gets its access rules from the user's own folder.
    Delete this once the project uses SDK 2.9 or later, or Python 3.13.
    """
    if not hasattr(os, "fchmod"):
        os.fchmod = lambda fd, mode: None


class AnthropicStructuredLlm:
    """Claude Messages API adapter with pinned models and constrained JSON output."""

    def __init__(self, client: object, *, fast_model: str, thorough_model: str) -> None:
        self._client = client
        self._models = {"fast": fast_model, "thorough": thorough_model}

    @classmethod
    def from_env(cls) -> "AnthropicStructuredLlm":
        """Build the provider from an API key or, without one, the machine's sign-in (D066).

        The SDK picks the credential: ``ANTHROPIC_API_KEY`` when set, otherwise the
        profile ``ant auth login`` saved (``%APPDATA%\\Anthropic`` on Windows,
        ``~/.config/anthropic`` elsewhere), whose short-lived token it renews itself.
        Building the client makes no network call; a credential that turns out to be
        wrong surfaces on the first request as a 401.
        """
        api_key = os.getenv("ANTHROPIC_API_KEY")
        if api_key is not None and (not api_key.strip() or api_key.startswith("REPLACE_WITH_")):
            # The SDK would send a blank or placeholder key rather than look for a
            # sign-in, so say so instead of failing later with a confusing 401.
            raise ValueError(
                "ANTHROPIC_API_KEY is set but blank or still the .env.example placeholder. "
                "Set a real key, or remove the variable to use your `ant auth login` sign-in."
            )
        from anthropic import AsyncAnthropic

        _let_sdk_save_renewed_sign_in()
        client = AsyncAnthropic()
        if not (client.api_key or client.auth_token or getattr(client, "credentials", None)):
            raise ValueError(
                "No Anthropic credential found. Run `ant auth login` on this machine, or set "
                "ANTHROPIC_API_KEY (keep the real key only in the gitignored .env file)."
            )
        return cls(
            client,
            fast_model=FAST_MODEL_ID,
            thorough_model=THOROUGH_MODEL_ID,
        )

    def model_id(self, profile: BudgetProfile) -> str:
        return self._models[profile]

    async def generate(
        self,
        *,
        profile: BudgetProfile,
        stage: str,
        system: str,
        prompt: str,
        output_type: type[OutputT],
    ) -> LlmGeneration[OutputT]:
        """Return one validated decision; Claude refusals and truncation fail closed."""
        effort = "low" if profile == "fast" else "high"
        max_tokens = 4_096 if profile == "fast" else 12_000
        try:
            response = await self._client.messages.create(
                model=self.model_id(profile),
                max_tokens=max_tokens,
                system=system,
                messages=[{"role": "user", "content": prompt}],
                thinking={"type": "adaptive"},
                output_config={
                    "effort": effort,
                    "format": {
                        "type": "json_schema",
                        "schema": output_type.model_json_schema(),
                    },
                },
            )
        except Exception as exc:
            raise ProviderError(
                f"Claude {stage} request failed: {exc}",
                outage=describe_api_failure(exc),
            ) from exc

        stop_reason = getattr(response, "stop_reason", None)
        if stop_reason in {"refusal", "max_tokens"}:
            raise ProviderError(f"Claude {stage} stopped with reason '{stop_reason}'.")
        text_blocks = [
            block.text
            for block in getattr(response, "content", ())
            if getattr(block, "type", None) == "text"
        ]
        if len(text_blocks) != 1:
            raise ProviderError(
                f"Claude {stage} returned {len(text_blocks)} text blocks; expected one."
            )
        try:
            output = output_type.model_validate(json.loads(text_blocks[0]))
        except Exception as exc:
            raise ProviderError(
                f"Claude {stage} returned an invalid structured response."
            ) from exc
        usage = getattr(response, "usage", None)
        return LlmGeneration(
            output=output,
            response_id=getattr(response, "id", None),
            stop_reason=stop_reason,
            usage=(
                LlmUsage(
                    input_tokens=int(getattr(usage, "input_tokens", 0)),
                    output_tokens=int(getattr(usage, "output_tokens", 0)),
                    cache_creation_input_tokens=int(
                        getattr(usage, "cache_creation_input_tokens", 0) or 0
                    ),
                    cache_read_input_tokens=int(
                        getattr(usage, "cache_read_input_tokens", 0) or 0
                    ),
                )
                if usage is not None
                else None
            ),
        )
