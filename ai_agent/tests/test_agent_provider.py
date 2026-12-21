"""Tests for pinned Claude structured-output configuration."""

import asyncio
import inspect
import json
from types import SimpleNamespace

import pytest

from ai_agent.agent_service.contracts import PlanDecision
from ai_agent.agent_service.provider import (
    AnthropicStructuredLlm,
    ProviderError,
    describe_api_failure,
)


class FakeMessages:
    def __init__(self, response=None, failure=None):
        self.response = response
        self.failure = failure
        self.calls = []

    async def create(self, **kwargs):
        self.calls.append(kwargs)
        if self.failure:
            raise self.failure
        return self.response


def response(payload, *, stop_reason="end_turn"):
    return SimpleNamespace(
        id="message-1",
        stop_reason=stop_reason,
        content=(SimpleNamespace(type="text", text=json.dumps(payload)),),
        usage=SimpleNamespace(
            input_tokens=101,
            output_tokens=23,
            cache_creation_input_tokens=7,
            cache_read_input_tokens=11,
        ),
    )


@pytest.mark.parametrize(
    ("profile", "model", "effort", "max_tokens"),
    [
        ("fast", "claude-sonnet-5-5", "low", 4096),
        ("thorough", "claude-opus-5", "high", 12000),
    ],
)
def test_provider_pins_models_effort_and_structured_output(
    profile, model, effort, max_tokens
):
    messages = FakeMessages(
        response(
            {
                "disposition": "answer",
                "reason": "supported",
                "tables": ["gold.crypto_dbt.daily_snapshot"],
                "sample_tables": [],
            }
        )
    )
    provider = AnthropicStructuredLlm(
        SimpleNamespace(messages=messages),
        fast_model="claude-sonnet-5-5",
        thorough_model="claude-opus-5",
    )

    generation = asyncio.run(
        provider.generate(
            profile=profile,
            stage="plan",
            system="system",
            prompt="prompt",
            output_type=PlanDecision,
        )
    )

    assert generation.output.disposition == "answer"
    assert generation.response_id == "message-1"
    assert generation.stop_reason == "end_turn"
    assert generation.usage.input_tokens == 101
    assert generation.usage.output_tokens == 23
    assert generation.usage.cache_creation_input_tokens == 7
    assert generation.usage.cache_read_input_tokens == 11
    call = messages.calls[0]
    assert call["model"] == model
    assert call["max_tokens"] == max_tokens
    assert call["thinking"] == {"type": "adaptive"}
    assert call["output_config"]["effort"] == effort
    assert call["output_config"]["format"]["type"] == "json_schema"
    assert "temperature" not in call


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_provider_fails_closed_on_non_schema_terminal_reasons(stop_reason):
    messages = FakeMessages(response({}, stop_reason=stop_reason))
    provider = AnthropicStructuredLlm(
        SimpleNamespace(messages=messages),
        fast_model="fast-model",
        thorough_model="thorough-model",
    )

    with pytest.raises(ProviderError, match=stop_reason):
        asyncio.run(
            provider.generate(
                profile="fast",
                stage="plan",
                system="system",
                prompt="prompt",
                output_type=PlanDecision,
            )
        )


def test_provider_wraps_api_and_validation_failures():
    failed = AnthropicStructuredLlm(
        SimpleNamespace(messages=FakeMessages(failure=OSError("offline"))),
        fast_model="fast-model",
        thorough_model="thorough-model",
    )
    with pytest.raises(ProviderError, match="offline"):
        asyncio.run(
            failed.generate(
                profile="fast",
                stage="plan",
                system="system",
                prompt="prompt",
                output_type=PlanDecision,
            )
        )

    invalid = AnthropicStructuredLlm(
        SimpleNamespace(messages=FakeMessages(response({"bad": "shape"}))),
        fast_model="fast-model",
        thorough_model="thorough-model",
    )
    with pytest.raises(ProviderError, match="invalid structured"):
        asyncio.run(
            invalid.generate(
                profile="fast",
                stage="plan",
                system="system",
                prompt="prompt",
                output_type=PlanDecision,
            )
        )


# Every variable the SDK's credential chain reads (D066). Clearing them, and pointing the
# home and app-data folders at an empty directory, keeps a real sign-in or key on the
# machine running the tests out of these results.
SDK_CREDENTIAL_VARIABLES = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_PROFILE",
    "ANTHROPIC_CONFIG_DIR",
    "ANTHROPIC_IDENTITY_TOKEN",
    "ANTHROPIC_IDENTITY_TOKEN_FILE",
    "ANTHROPIC_FEDERATION_RULE_ID",
    "ANTHROPIC_ORGANIZATION_ID",
)


@pytest.fixture
def no_credentials(monkeypatch, tmp_path):
    for name in SDK_CREDENTIAL_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name in ("HOME", "USERPROFILE", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path / "home"))
    return monkeypatch


def write_sign_in(directory, token="sk-ant-oat01-test-token"):
    """Write the two profile files `ant auth login` leaves, minus the refresh fields."""
    (directory / "configs").mkdir(parents=True)
    (directory / "credentials").mkdir()
    (directory / "configs" / "default.json").write_text(
        json.dumps({"authentication": {"type": "user_oauth"}}), encoding="utf-8"
    )
    secret = directory / "credentials" / "default.json"
    secret.write_text(
        json.dumps({"access_token": token, "expires_at": 4_102_444_800}), encoding="utf-8"
    )
    # On Linux and macOS the SDK refuses a credentials file others can read, as
    # `ant auth login` never writes one. Windows skips that check.
    secret.chmod(0o600)


def auth_headers_sent(provider):
    """Make one request through a fake transport and return the auth headers it carried."""
    import httpx

    seen = {}

    def handler(request):
        seen.update(request.headers)
        return httpx.Response(
            200, json={"data": [], "has_more": False, "first_id": None, "last_id": None}
        )

    client = provider._client.with_options(
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )

    async def list_models():
        await client.models.list()

    asyncio.run(list_models())
    return {name: seen.get(name) for name in ("x-api-key", "authorization")}


def test_provider_needs_a_key_or_a_sign_in(no_credentials):
    with pytest.raises(ValueError, match="ant auth login"):
        AnthropicStructuredLlm.from_env()


@pytest.mark.parametrize("value", ["", "  ", "REPLACE_WITH_ANTHROPIC_API_KEY"])
def test_a_blank_or_placeholder_key_is_rejected_not_sent(no_credentials, value):
    no_credentials.setenv("ANTHROPIC_API_KEY", value)
    with pytest.raises(ValueError, match="remove the variable"):
        AnthropicStructuredLlm.from_env()


def test_provider_uses_the_sign_in_when_no_key_is_set(no_credentials, tmp_path):
    write_sign_in(tmp_path / "anthropic")
    no_credentials.setenv("ANTHROPIC_CONFIG_DIR", str(tmp_path / "anthropic"))

    headers = auth_headers_sent(AnthropicStructuredLlm.from_env())

    assert headers == {"x-api-key": None, "authorization": "Bearer sk-ant-oat01-test-token"}


def test_a_renewed_sign_in_is_saved_for_the_next_renewal(no_credentials, tmp_path):
    # I47: a refresh token works once, so losing the new one kills the sign-in. This failed
    # on Windows with Python 3.12, where the SDK's save crashed.
    import httpx

    directory = tmp_path / "anthropic"
    write_sign_in(directory)
    no_credentials.setenv("ANTHROPIC_CONFIG_DIR", str(directory))
    (directory / "configs" / "default.json").write_text(
        json.dumps({"authentication": {"type": "user_oauth", "client_id": "test-client"}}),
        encoding="utf-8",
    )
    saved = directory / "credentials" / "default.json"
    saved.write_text(
        json.dumps({"access_token": "old-access", "refresh_token": "old-refresh", "expires_at": 1}),
        encoding="utf-8",
    )
    renewals = []

    def renew(self, url, *, content, headers):
        renewals.append(json.loads(content)["refresh_token"])
        return httpx.Response(
            200,
            json={"access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600},
        )

    no_credentials.setattr(httpx.Client, "post", renew)

    headers = auth_headers_sent(AnthropicStructuredLlm.from_env())

    assert renewals == ["old-refresh"]
    assert headers["authorization"] == "Bearer new-access"
    assert json.loads(saved.read_text(encoding="utf-8"))["refresh_token"] == "new-refresh"


def test_an_api_key_wins_over_a_sign_in(no_credentials, tmp_path):
    write_sign_in(tmp_path / "anthropic")
    no_credentials.setenv("ANTHROPIC_CONFIG_DIR", str(tmp_path / "anthropic"))
    no_credentials.setenv("ANTHROPIC_API_KEY", "sk-ant-api03-test-key")

    headers = auth_headers_sent(AnthropicStructuredLlm.from_env())

    assert headers == {"x-api-key": "sk-ant-api03-test-key", "authorization": None}


def test_installed_sdk_accepts_adaptive_thinking_and_output_config():
    from anthropic import AsyncAnthropic

    parameters = inspect.signature(
        AsyncAnthropic(api_key="not-a-real-key").messages.create
    ).parameters

    assert "thinking" in parameters
    assert "output_config" in parameters


class StatusError(Exception):
    """Stands in for anthropic.APIStatusError, which carries the HTTP status."""

    def __init__(self, status_code):
        super().__init__(f"Error code: {status_code} - {{'type': 'error'}}")
        self.status_code = status_code


class APIConnectionError(Exception):
    pass


class APITimeoutError(APIConnectionError):
    pass


@pytest.mark.parametrize(
    ("error", "fragment", "retryable"),
    [
        (StatusError(401), "rejected the credential", False),
        (StatusError(403), "isn't allowed", False),
        (StatusError(429), "rate-limiting", True),
        (StatusError(529), "overloaded", True),
        (StatusError(503), "server error (HTTP 503)", True),
        (StatusError(400), "rejected the request (HTTP 400)", False),
        (APITimeoutError("timed out"), "didn't respond in time", True),
        (APIConnectionError("dns"), "Couldn't reach", True),
        (ValueError("odd"), "unexpectedly (ValueError)", True),
    ],
)
def test_api_failures_get_a_readable_message(error, fragment, retryable):
    failure = describe_api_failure(error)

    assert failure.service == "model"
    assert fragment in failure.message
    assert failure.retryable is retryable
    # The raw SDK payload never reaches the readable message.
    assert "{" not in failure.message


def test_a_dead_sign_in_says_to_sign_in_again():
    # What the SDK raises when `ant auth login`'s saved refresh token no longer works (I46).
    error = StatusError(400)
    error.args = (
        "user_oauth refresh failed (HTTP 400): {'error': 'invalid_grant'}",
    )

    failure = describe_api_failure(error)

    assert "ant auth login" in failure.message
    assert "{" not in failure.message
    assert failure.retryable is False


def test_failed_api_call_attaches_the_outage_but_keeps_the_raw_reason():
    failed = AnthropicStructuredLlm(
        SimpleNamespace(messages=FakeMessages(failure=StatusError(401))),
        fast_model="fast-model",
        thorough_model="thorough-model",
    )
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            failed.generate(
                profile="fast",
                stage="plan",
                system="system",
                prompt="prompt",
                output_type=PlanDecision,
            )
        )
    assert str(caught.value).startswith("Claude plan request failed: Error code: 401")
    assert caught.value.outage.retryable is False


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_an_unusable_response_is_not_an_outage(stop_reason):
    provider = AnthropicStructuredLlm(
        SimpleNamespace(messages=FakeMessages(response=response({}, stop_reason=stop_reason))),
        fast_model="fast-model",
        thorough_model="thorough-model",
    )
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            provider.generate(
                profile="fast",
                stage="plan",
                system="system",
                prompt="prompt",
                output_type=PlanDecision,
            )
        )
    assert caught.value.outage is None


def test_provider_finds_the_sign_in_in_its_default_folder(no_credentials, tmp_path):
    # Where `ant auth login` writes with no ANTHROPIC_CONFIG_DIR: %APPDATA%\Anthropic on
    # Windows, ~/.config/anthropic elsewhere. The fixture points both at tmp_path/home.
    home = tmp_path / "home"
    write_sign_in(home / "Anthropic")
    write_sign_in(home / ".config" / "anthropic")

    headers = auth_headers_sent(AnthropicStructuredLlm.from_env())

    assert headers["authorization"] == "Bearer sk-ant-oat01-test-token"
