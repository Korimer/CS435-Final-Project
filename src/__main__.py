from datetime import timedelta

from execution.skeleton.step_definition import StepDefinition

import execution.steps.s0_spark_init           as s0
import execution.steps.s1_importing_data       as s1
import execution.steps.s2_split_map_to_grid    as s2
import execution.steps.s3_train_random_forest  as s3
import execution.steps.s4_evaluate_performance as s4

alllogs = []
def remember(string: str):
    print(string)
    alllogs.append(string)

if __name__ == "__main__":
    steps: list[StepDefinition] = [
            s0.definition,
            s1.definition,
            s2.definition,
            s3.definition,
            s4.definition,
        ]


    runargs = {}
    for step in steps:
        outcome = step.run(runargs)
        runargs["prevStep"] = outcome

        logcount = f"Step outputted {len(step.logs)} log"
        if len(step.logs) != 1: logcount += "s"
        logcount += ":" if len(step.logs) > 0 else "."
        completionmarker = f"Completed {step.name}: {step.desc} in time: {timedelta(seconds=step.timeToRun)}."
        remember(completionmarker)
        remember(logcount)
        for log in step.logs:
            remember(f"  {log}")

    print("""
     ###########
    ## Summary ##
     ###########
    """)
    for log in alllogs:
        print(log)
