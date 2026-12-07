# Reference Patterns: State Machines & Design by Contract

## Explicit State Machine Pattern

Replace mutually exclusive boolean flags with a tagged union of frozen dataclasses and exhaustive `match/case` handling:

```python
from dataclasses import dataclass
from typing import assert_never


@dataclass(frozen=True)
class Pending:
    pass


@dataclass(frozen=True)
class Shipped:
    tracking_number: str


OrderState = Pending | Shipped


def format_status(state: OrderState) -> str:
    match state:
        case Pending():
            return "Order is pending."
        case Shipped(tracking_number=code):
            return f"Shipped via {code}."
        case _:
            assert_never(state)
```

## Design by Contract (DbC) Mechanisms

• Preconditions (@icontract.require): Validate boundary inputs before execution (e.g., non-empty RunId, required pl.LazyFrame columns, valid UPath schemes).
• Postconditions (@icontract.verify): Guarantee output properties (e.g., atomic target UPath exists, output LazyFrame contains expected columns).
• Invariants (__post_init__ / @icontract.invariant): Enforce structural truths that must always hold (e.g., clean_rows + quarantined_rows == total_rows, start_ts <= end_ts).

---

####
