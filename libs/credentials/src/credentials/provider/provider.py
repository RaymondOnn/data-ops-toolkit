"""Secret provider implementations for local and cloud storage."""

import json
import logging
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet
from metaclasses.registry import ClassRegistry

LOG = logging.getLogger(__name__)


class SecretProvider(
    ClassRegistry,
    ABC,
    registry_name="SecretRegistry",
    auto_key=False,
    instance_cache=False,
):
    """Base class for secret management providers."""

    @abstractmethod
    def get_secret(self, secret_id: str) -> str:
        """Retrieve a secret value."""

    @abstractmethod
    def set_secret(self, secret_id: str, value: Any) -> None:
        """Store a secret value."""


@SecretProvider.register("local_file")
class LocalSecretProvider(SecretProvider):
    """Local JSON file provider (development only)."""

    def __init__(self, secrets_json: str):
        self.path = Path(secrets_json)
        self._encode_secret_references: dict[str, str] = self._load(self.path)

    def _load(self, path: Path) -> dict[str, str]:
        if not path.exists():
            raise FileNotFoundError(f"File not found at path: {path}")

        LOG.info(f"Loading credentials from {path}")

        with path.open() as f:
            return json.load(f) or {}

    def get_secret(self, secret_id: str) -> str:
        if secret_id and (value := self._encode_secret_references.get(secret_id)):
            return value
        return os.getenv(secret_id, "dev_fallback")

    def set_secret(self, secret_id: str, value: Any) -> None:
        self._encode_secret_references[secret_id] = str(value)
        if self.path:
            with self.path.open("w"):
                if isinstance(value, dict):
                    json.dumps(value)
                else:
                    str(value)


@SecretProvider.register("secure_file")
class LocalEncryptedProvider(SecretProvider):
    """Encrypted local JSON provider."""

    def __init__(self, secrets_json: str, master_key: str):
        self.path = Path(secrets_json)
        self._fernet = Fernet(master_key)
        self._encode_secret_references = self._load(self.path)

    def _load(self, path: Path) -> dict[str, str]:
        if not self.path.exists():
            raise FileNotFoundError(f"Secrets file not found: {self.path}")

        with path.open() as f:
            return json.load(f)

    def get_secret(self, secret_id: str) -> str:
        encrypted = self._encode_secret_references.get(secret_id)
        if not encrypted:
            raise ValueError(f"Secret {secret_id} not found")
        return self._fernet.decrypt(encrypted.encode()).decode()

    def set_secret(self, secret_id: str, value: Any) -> None:
        raise NotImplementedError("Encrypted provider is read-only")


@SecretProvider.register("aws_sm")
class AWSSecretProvider(SecretProvider):
    """AWS Secrets Manager provider (production)."""

    def __init__(
        self,
        region: str,
        sm_endpoint_url: str,
        sts_endpoint_url: str,
        role_arn: str,
        profile: str | None = None,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
    ):
        from cloud.aws import AWSClient, AWSConfig

        aws_config = AWSConfig(
            region=region,
            sts_endpoint=sts_endpoint_url,
            role_arn=role_arn,
            profile=profile,
            access_key=aws_access_key_id,
            secret_key=aws_secret_access_key,
        )

        aws = AWSClient(config=aws_config)
        self._client = aws.get_client("secretsmanager", endpoint=sm_endpoint_url)

    def get_secret(self, secret_id: str) -> str:
        LOG.debug(f"Fetching secret from AWS: {secret_id}")
        response = self._client.get_secret_value(SecretId=secret_id)
        return response["SecretString"]

    def set_secret(self, secret_id: str, value: Any) -> None:
        content = json.dumps(value) if isinstance(value, dict) else str(value)
        self._client.put_secret_value(SecretId=secret_id, SecretString=content)
