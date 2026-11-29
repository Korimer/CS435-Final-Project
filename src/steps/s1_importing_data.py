from typing import override, Callable

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from .s0_spark_init import SparkInitStep

class ImportDataStep(SparkStep):
    def __init__(self) -> None:
        self.signs: dict[str,str]
    @staticmethod
    @override
    def run(log: Callable[[str],None], prevStep: SparkInitStep):
        return ImportDataStep()

definition = StepDefinition(
    name="Step 1",
    desc="Import data",
    coreClass=ImportDataStep()
)
