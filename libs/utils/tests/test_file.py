import pytest
from utils.file import atomic_save, is_path_like


def test_is_path_like_valid_and_invalid():
    """GIVEN various string inputs including URLs, alphanumeric identifiers, and relative/absolute paths
    WHEN is_path_like is evaluated with exclusion prefixes
    THEN it correctly classifies path-like semantics with strict boolean boundaries
    """
    assert is_path_like("https://example.com", ("http://",)) is False
    assert is_path_like("simplealnumidentifier", ()) is False
    assert is_path_like("./config.json", ()) is True
    assert is_path_like("/absolute/path/file.txt", ()) is True


def test_atomic_save_success_and_overwrite_constraint(tmp_path):
    """GIVEN a target file path and the atomic_save context manager
    WHEN writing content to a file and attempting an unauthorized overwrite
    THEN the file is saved atomically and a FileExistsError is raised with the exact expected path message
    """
    target = tmp_path / "test.txt"
    with atomic_save(target, mode="w") as f:
        f.write("hello world")

    assert target.read_text(encoding="utf-8") == "hello world"

    # Assert exact exception type and message to prevent loose error handling mutations
    with (
        pytest.raises(FileExistsError) as exc_info,
        atomic_save(target, overwrite=False),
    ):
        pass
    assert str(exc_info.value) == f"Target file already exists: '{target.resolve()}'"
