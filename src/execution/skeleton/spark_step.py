from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Callable

class SparkStep(ABC):
    @staticmethod
    @abstractmethod
    def run(log: Callable[[str],None], *args: Any, **kwargs: Any) -> SparkStep:
        pass
