import pytest
from cloud.aws import AWSClient, AWSConfig


def test_aws_config_validation_normalization():
    """GIVEN an AWSConfig instance with string values like 'null', 'none', or whitespace
    WHEN validate is called[cite: 7]
    THEN those values are normalized to None and valid credentials pass without error[cite: 7]
    """
    config = AWSConfig(region="us-east-1", profile="none", access_key="  ", secret_key="null")
    config.validate()

    # Assert exact boundary limits and normalized states
    assert config.profile is None
    assert config.access_key is None
    assert config.secret_key is None


def test_aws_config_validation_missing_secret_key_raises_error():
    """GIVEN an AWSConfig instance with an access key but missing secret key
    WHEN validate is called[cite: 7]
    THEN a ValueError is raised with the exact expected error message[cite: 7]
    """
    config = AWSConfig(region="us-east-1", access_key="AKIA123456789", secret_key=None)

    with pytest.raises(ValueError) as exc_info:
        config.validate()
    assert str(exc_info.value) == "aws_access_key_id provided without aws_secret_access_key"


def test_aws_config_validation_missing_access_key_raises_error():
    """GIVEN an AWSConfig instance with a secret key but missing access key
    WHEN validate is called[cite: 7]
    THEN a ValueError is raised with the exact expected error message[cite: 7]
    """
    config = AWSConfig(region="us-east-1", access_key=None, secret_key="secret123")

    with pytest.raises(ValueError) as exc_info:
        config.validate()
    assert str(exc_info.value) == "aws_secret_access_key provided without aws_access_key_id"


def test_aws_client_singleton_enforcement():
    """GIVEN multiple instantiations of AWSClient with valid configs[cite: 7]
    WHEN AWSClient is initialized repeatedly[cite: 7]
    THEN the exact same singleton instance is returned[cite: 7]
    """
    # Reset singleton state for test isolation
    AWSClient._instance = None

    config1 = AWSConfig(region="us-east-1")
    client1 = AWSClient(config=config1)

    config2 = AWSConfig(region="ap-southeast-1")
    client2 = AWSClient(config=config2)

    assert client1 is client2
    assert client1.config.region == "us-east-1"  # Retains initial config


class _EmptyBaseSession:
    def get_credentials(self) -> None:
        return None


def test_aws_client_assume_role_fails_fast_without_base_credentials():
    """GIVEN an AWSClient configured with role_arn and a base session without credentials.
    WHEN get_session is called.
    THEN ValueError is raised with role and credential context before calling STS.
    """
    # Arrange (GIVEN)
    AWSClient._instance = None
    role_arn = "arn:aws:iam::000000000000:role/ingestion-local-worker"
    config = AWSConfig(
        region="ap-southeast-1",
        sts_endpoint="http://localhost:4566",
        role_arn=role_arn,
    )
    client = AWSClient(config=config, base_session=_EmptyBaseSession())  # type: ignore[arg-type]

    # Act & Assert (WHEN / THEN)
    try:
        with pytest.raises(ValueError) as exc_info:
            client.get_session()

        msg = str(exc_info.value)
        assert role_arn in msg
        assert "ap-southeast-1" in msg
        assert "access_key_set=False" in msg
        assert "http://localhost:4566" in msg
    finally:
        AWSClient._instance = None
