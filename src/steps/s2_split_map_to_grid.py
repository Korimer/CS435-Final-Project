from typing import override, Callable

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from .s1_importing_data import ImportDataStep

class SplitMapStep(SparkStep):
    def __init__(self) -> None:
        self.signs: dict[str,str]
    @staticmethod
    @override
    def run(log: Callable[[str],None], prevStep: ImportDataStep):
        return SplitMapStep()

definition = StepDefinition(
    name="Step 1",
    desc="Import data",
    coreClass=SplitMapStep()
)
