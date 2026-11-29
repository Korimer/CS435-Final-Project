from typing import override, Callable

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from .s3_train_random_forest import TrainForestStep

class EvaluatePerformanceStep(SparkStep):
    def __init__(self) -> None:
        self.signs: dict[str,str]
    @staticmethod
    @override
    def run(log: Callable[[str],None], prevStep: TrainForestStep):
        return EvaluatePerformanceStep()

definition = StepDefinition(
    name="Step 4",
    desc="Evaluate Performance of Random Forest",
    coreClass=EvaluatePerformanceStep()
)
