from ezray import MultiCoreExecutionTool


def add(foo: int, bar: int) -> int:
    return foo + bar


data = {
    "sample-a": {"foo": 0, "bar": 1},
    "sample-b": {"foo": 1, "bar": 2},
    "sample-c": {"foo": 2, "bar": 3},
}

if __name__ == "__main__":
    executor = MultiCoreExecutionTool(
        data,
        instance_metadata={
            "num_cpus": 2,
            "num_gpus": 0,
            "address": None,
            "include_dashboard": False,
        },
        task_metadata={"num_cpus": 1, "num_gpus": 0, "num_returns": 1},
        silent=True,
    )
    try:
        if executor.run(add) is False:
            raise RuntimeError("Task submission or execution did not complete.")

        records = executor.get_results()
        if not records or any(row["status"] != "retrieved" for row in records.values()):
            raise RuntimeError("Some task results could not be retrieved.")

        values = {job_id: row["result"] for job_id, row in records.items()}
        print(values)
    finally:
        executor.shutdown()
