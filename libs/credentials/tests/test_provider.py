import json
import os

import pytest
from credentials.provider import LocalEncryptedProvider, LocalSecretProvider
from cryptography.fernet import Fernet


def test_local_secret_provider_file_loading_and_fallback(tmp_path):
    """GIVEN a JSON file with credentials and a LocalSecretProvider instance[cite: 9]
    WHEN an existing secret and a non-existent secret (with env fallback) are requested[cite: 9]
    THEN the correct secret values are returned with strict boundary adherence[cite: 9]
    """
    secrets_file = tmp_path / "credentials.json"
    secrets_file.write_text(json.dumps({"db_pass": "secretpassword123"}))

    provider = LocalSecretProvider(str(secrets_file))

    # Existing secret
    assert provider.get_secret("db_pass") == "secretpassword123"

    # Non-existent secret falls back to env or 'dev_fallback'
    os.environ["ENV_SECRET"] = "env_value_456"
    assert provider.get_secret("ENV_SECRET") == "env_value_456"
    assert provider.get_secret("NON_EXISTENT_KEY") == "dev_fallback"

    # Clean up env
    os.environ.pop("ENV_SECRET", None)


def test_local_encrypted_provider_decryption(tmp_path):
    """GIVEN an encrypted JSON credentials file and a valid Fernet master key[cite: 9]
    WHEN get_secret is called for a registered encrypted secret[cite: 9]
    THEN the decrypted plaintext secret is successfully returned[cite: 9]
    """
    key = Fernet.generate_key()
    fernet = Fernet(key)
    encrypted_val = fernet.encrypt(b"my_encrypted_api_key").decode()

    secrets_file = tmp_path / "encrypted_secrets.json"
    secrets_file.write_text(json.dumps({"api_key": encrypted_val}))

    provider = LocalEncryptedProvider(str(secrets_file), master_key=key.decode())

    assert provider.get_secret("api_key") == "my_encrypted_api_key"

    # Verify set_secret raises NotImplementedError as per design[cite: 9]
    with pytest.raises(NotImplementedError) as exc_info:
        provider.set_secret("api_key", "new_val")
    assert "Encrypted provider is read-only" in str(exc_info.value)
