"""Deprecated alias for the Nervature Python client.

Use ``from nervature import ...`` instead. This module re-exports the exact
public API of the new package for one release.
"""

import warnings as _warnings

from nervature import *  # noqa: F401,F403
from nervature import __all__ as __all__  # noqa: F401

_warnings.warn(
    "full-event-hub was renamed to nervature; import from 'nervature' instead",
    FutureWarning,
    stacklevel=2,
)
