from typing import override, Callable

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from .s2_split_map_to_grid import SplitMapStep

class TrainForestStep(SparkStep):
    def __init__(self) -> None:
        self.signs: dict[str,str]
    @staticmethod
    @override
    def run(log: Callable[[str],None], prevStep: SplitMapStep):
        return TrainForestStep()

definition = StepDefinition(
    name="Step 2",
    desc="Train random forest",
    coreClass=TrainForestStep()
)
