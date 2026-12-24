"""One spelling for each GPU type."""

from __future__ import annotations

import re

_SEPARATOR = re.compile(r"[ _-]+")
_SUFFIXES = frozenset({"ti", "x"})


def canonical_gpu_type(value: str) -> str:
    """The Slurm GRES spelling of a GPU type: `RTX_8000` is `rtx8000`, `1080_ti` is `1080ti`.

    A separator goes away only before digits or a model suffix, because `h200_nvl` is a real GRES name.
    Never pass a partition name: its dash is part of the name."""
    first, *parts = _SEPARATOR.split(str(value).strip().lower())
    return first + "".join(part if part.isdigit() or part in _SUFFIXES else "_" + part for part in parts)
