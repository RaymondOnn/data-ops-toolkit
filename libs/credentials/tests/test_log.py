import logging

from credentials.log import SecretMasker, mask_in_logs
from utils.log import is_masked


def test_log_masking_registration_and_filtering():
    """GIVEN a secret value registered for log masking[cite: 8]
    WHEN a LogRecord containing that secret is filtered through SecretMasker[cite: 8]
    THEN the secret in the log message is replaced precisely with '[MASKED]'[cite: 8]
    """
    secret_val = "super-secret-token-999"
    mask_in_logs(secret_val)

    assert is_masked(secret_val) is True

    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg=f"User authenticated with token {secret_val} successfully.",
        args=(),
        exc_info=None,
    )

    filter_obj = SecretMasker()
    result = filter_obj.filter(record)

    assert result is True
    assert record.msg == "User authenticated with token [MASKED] successfully."
