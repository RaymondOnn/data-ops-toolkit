
# Testing & ASD-STE100 Reference Guide

## GIVEN-WHEN-THEN Unit Test Template

Every `pytest` function must follow Arrange-Act-Assert with an ASD-STE100 `GIVEN-WHEN-THEN` docstring:

```python
def test_storage_write_atomic() -> None:
    """
    GIVEN a target local directory and a valid byte stream.
    WHEN the atomic writer saves the payload.
    THEN the system writes a temporary file and moves it to the target path.
    """
    # Arrange (GIVEN)
    ...
    # Act (WHEN)
    ...
    # Assert (THEN)
    ...
```

## ASD-STE100 Simplified Technical English Examples

• Rules: Active voice only. One clear meaning per word (use "correct" instead of "right"; use "show" instead of "display"). Keep sentences under 20 words.
• Bad: "The configuration parameters provided are incorrect, please fix it."
• Good: "The configuration values are not correct. Change the values."
