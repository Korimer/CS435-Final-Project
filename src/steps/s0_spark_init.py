import time
from typing import override, Callable

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

class SparkInitStep(SparkStep):
    def __init__(self,) -> None:
        self.signs: dict[str,str]
    @staticmethod
    @override
    def run(log: Callable[[str],None],):
        log("Beginning spark init")
        return SparkInitStep()

definition = StepDefinition(
    name="Step 0",
    desc="Spark init",
    coreClass=SparkInitStep()
)

