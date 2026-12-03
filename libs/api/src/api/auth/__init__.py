"""Auth strategies. Use `BaseAuth.create("<type>", config=cfg)`.

Registration happens via `@BaseAuth.register(...)` on each class. Because
`BaseAuth` declares `package_paths=["api.auth"]`, the registry auto-imports
every strategy module on the first unknown-type lookup — no explicit
`from . import static, oauth, oidc` needed here.
"""

from .base import AuthConfig, BaseAuth

__all__ = ["AuthConfig", "BaseAuth"]
