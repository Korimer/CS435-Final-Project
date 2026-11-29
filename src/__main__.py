from datetime import timedelta

from .skeleton.step_definition import StepDefinition

from .steps import s0_spark_init
from .steps import s1_importing_data
from .steps import s2_split_map_to_grid
from .steps import s3_train_random_forest
from .steps import s4_evaluate_performance

if __name__ == "__main__":
    steps: list[StepDefinition] = [
            s0_spark_init          .definition,
            s1_importing_data      .definition,
            s2_split_map_to_grid   .definition,
            s3_train_random_forest .definition,
            s4_evaluate_performance.definition,
        ]

    runargs = {}
    for step in steps:
        outcome = step.run(runargs)
        runargs["prevStep"] = outcome
        print(f"Completed {step.name}: {step.desc} in time: {timedelta(seconds=step.timeToRun)}.")
        print(f"Step outputted {len(step.logs)} log",end="")
        if len(step.logs) != 1: print("s",end="")
        if len(step.logs) > 0: print(":",end="")
        print()
        for log in step.logs:
            print(f"  {log}")
