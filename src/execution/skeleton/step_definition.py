from time import time
from typing import Any, Final

from .spark_step import SparkStep

class StepDefinition:
    def __init__(self,name: str, desc: str, coreClass: type[SparkStep]) -> None:
        self.name: Final[str] = name
        self.desc: Final[str] = desc
        self._clazz: Final[type[SparkStep]] = coreClass
        self.timeToRun = -1
        self.logs: list[str] = []

    def log(self, log: str):
        self.logs.append(log)

    def run(self, args: dict[Any,Any]) -> SparkStep:
        start = time()
        output = self._clazz.run(log=self.log, **args)
        self.timeToRun = time() - start
        return output
