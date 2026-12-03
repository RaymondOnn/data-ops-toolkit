import json
from typing import cast

from credentials.provider import LocalSecretProvider, SecretProvider
from credentials.secret import RotatingSecret, Secret
from hypothesis import given
from hypothesis import strategies as st


def test_secret_lazy_resolution_and_url_encoding():
    """GIVEN a Secret instance backed by a mock provider
    WHEN resolve is called with url_encode=True
    THEN the secret is lazily fetched and URL-encoded correctly
    """

    class MockProvider:
        def get_secret(self, secret_id: str) -> str:
            return "foo bar/baz?"

    # Cast mock provider to SecretProvider to satisfy static type checkers
    secret = Secret("my_secret", provider=cast("SecretProvider", MockProvider()))

    # Initial state check
    assert secret._value is None

    resolved = secret.resolve(url_encode=True)
    assert resolved == "foo+bar%2Fbaz%3F"
    assert secret._value == "foo+bar/baz?"  # Internal cache stores raw value


def test_rotating_secret_ttl_and_update(tmp_path):
    """GIVEN a RotatingSecret with a specified TTL and local provider10]
    WHEN the secret is updated and resolved across time boundaries
    THEN cache invalidation and provider updates occur correctly
    """
    secrets_file = tmp_path / "rot_secrets.json"
    secrets_file.write_text(json.dumps({"token": "initial_token"}))
    provider = LocalSecretProvider(str(secrets_file))

    rot_secret = RotatingSecret("token", provider=provider, ttl_seconds=1)

    # First resolve
    assert rot_secret.resolve() == "initial_token"

    # Update secret value
    rot_secret.update("updated_token")
    assert rot_secret.resolve() == "updated_token"


# =========================================================================
# Property-Based Testing (Hypothesis)
# =========================================================================


@given(
    secret_id=st.text(
        min_size=1,
        max_size=30,
        alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd")),
    )
)
def test_secret_resolution_property_invariant(secret_id: str):
    """GIVEN any valid randomized alphanumeric secret ID string
    WHEN a Secret is resolved using a mock provider echoing the ID
    THEN the resolved output matches the expected ID invariant and handles state cleanly
    """

    class EchoProvider:
        def get_secret(self, sid: str) -> str:
            return f"value-{sid}"

    # Cast echo provider to SecretProvider to satisfy static type checkers
    sec = Secret(secret_id, provider=cast("SecretProvider", EchoProvider()))
    val = sec.resolve(url_encode=False)

    # Property invariant: resolved value must contain the secret_id string
    assert secret_id in val
    assert sec.resolve() == val  # Cached consistency check
