# ezray

**Run Python tasks in parallel with Ray, while keeping inputs and results linked by ID.**

ezray (formerly ezRay) wraps [Ray](https://www.ray.io/) in a small task-execution
interface. Supply a function and a dictionary of jobs, then run all pending jobs
or select a subset. The tool manages submission, progress reporting, result
retrieval, and an in-memory archive between runs.

It is useful for independent simulations, repeated analyses, and parameter
sweeps where each job can run separately. Ordinary Python functions are wrapped
as Ray tasks automatically; existing Ray remote functions are also supported,
with a different input convention explained below.

[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)](https://www.python.org/)
[![PyPI](https://img.shields.io/pypi/v/ezray)](https://pypi.org/project/ezray/)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

[Installation](#installation) · [Quick start](#quick-start) ·
[Inputs and results](#inputs-and-results) · [Execution patterns](#execution-patterns) ·
[Configuration](#configuration) · [Development](#development) ·
[Citation](#citation) · [License](#license)

## Installation

**Use Python 3.12 for the repository workflow.** The project records its
development interpreter in `.python-version` and pins `ray[default]` to
**2.42.1**. The package metadata specifies `>3.10`, but that does not guarantee
that the pinned Ray release has wheels for every newer Python version.

### Install a release

```sh
python -m pip install ezray
```

For an existing uv project:

```sh
uv add ezray
```

### Install from source with uv

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then run:

```sh
git clone https://github.com/Zatyrus/ezray.git
cd ezray
uv sync --locked
```

This creates `.venv`, installs ezray in editable mode, and installs the default
development group using `uv.lock`. uv can obtain the pinned Python interpreter
if necessary. Run commands with `uv run`; manual environment activation is not
required.

Check the import without starting Ray:

```sh
uv run --locked python -c "from ezray import MultiCoreExecutionTool; print('ezray is ready')"
```

## Quick start

Run the following [example](/examples/readme_example.py) with:

```sh
uv run --locked python examples/readme_example.py
```

### Example
```python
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
```

The job-to-result mapping is:

```text
{'sample-a': 1, 'sample-b': 3, 'sample-c': 5}
```

Construction initializes Ray and places input dictionaries in Ray's object
store. `run()` submits pending jobs and waits for their object references to
become ready. `get_results()` retrieves their values. Keep shutdown in a
`finally` block, and use the main guard in executable scripts.

The example advertises two logical CPUs to the local Ray runtime and requests
one per task. Use values appropriate to your machine. Tiny arithmetic tasks
illustrate the interface; their scheduling overhead will usually outweigh any
parallel speedup. 

## Inputs and results

The outer data dictionary maps unique, hashable job IDs to input dictionaries.
For ordinary functions, inner keys must be strings matching the function's
keyword parameters. Functions, inputs, and returned values must be serializable
by Ray; avoid passing open files or other process-local resources.

| Worker type | How ezray calls it | Expected signature |
| --- | --- | --- |
| Ordinary Python function | `function(**input_dictionary)` inside a Ray wrapper | `def add(foo, bar): ...` |
| Ray remote function | `function.remote(input_dictionary)` | `def remote_task(payload): ...` under `@ray.remote` |

In normal mode, `run()` returns a Boolean, **not the computed values**.
`get_results()` returns records such as:

```python
{
    "sample-a": {"result": 1, "status": "retrieved"},
    "sample-b": {"result": 3, "status": "retrieved"},
    "sample-c": {"result": 5, "status": "retrieved"},
}
```

| Status | Meaning |
| --- | --- |
| `pending` | The job has not been processed in the current run |
| `completed` | An object reference is ready; the stored result can still be a Ray reference |
| `retrieved` | The returned value has been fetched into the driver process |
| `archived` | A completed or retrieved record has been moved into the archive |
| `no result` | A pending record was archived without a result |

A ready object reference can represent a worker exception. Therefore, a `True`
return from `run()` alone is not proof that every task succeeded. Inspect the
retrieved records, as in the quick start. Some errors are printed and converted
to `False`, and retrieval can leave a mixture of retrieved values and unresolved
references.

## Execution patterns

The following snippets are alternatives for the **body of the quick start's
`try` block**. Each starts with the newly constructed executor and the same
`data`; retain the surrounding `finally` block to shut down Ray.

### Use an existing Ray remote function

```python
import ray


@ray.remote(num_cpus=1, num_gpus=0, num_returns=1)
def subtract_remote(payload):
    return payload["foo"] - payload["bar"]


if executor.run(subtract_remote) is False:
    raise RuntimeError("Remote execution failed.")
remote_results = executor.get_results()
print(remote_results)
```

Each result is `-1`. The remote function accepts **one dictionary**, not separate
`foo` and `bar` arguments. Resource options for an existing remote function come
from its Ray decorator or `.options()` settings; ezray's `task_metadata` configures
the wrapper it creates for ordinary functions.

### Run a subset, then finish the remaining jobs

```python
if executor.batch(add, runIDs=["sample-a", "sample-c"]) is False:
    raise RuntimeError("Batch execution failed.")
partial_results = executor.get_results()
print(partial_results)

if executor.run(add) is False:
    raise RuntimeError("Execution of remaining jobs failed.")
all_results = executor.get_results()
print(all_results)
```

After the batch, `sample-b` remains pending. `run()` processes only pending jobs,
so it completes that job without rerunning the others. Prefer explicit lists of
IDs. An integer `runIDs` means a count of pending jobs, not an integer job ID;
the current count validation also rejects a count equal to the full input size.
Use `run()` or `runIDs="all"` to process everything pending.

### Reuse inputs for another calculation

```python
def multiply(foo, bar):
    return foo * bar


if executor.run(add) is False:
    raise RuntimeError("First calculation failed.")
first_results = executor.get_results()

if executor.next() is False:
    raise RuntimeError("Could not prepare the next calculation.")

if executor.run(multiply) is False:
    raise RuntimeError("Second calculation failed.")
second_results = executor.get_results()
archive = executor.get_archive()

print(first_results)
print(second_results)
print(archive)
```

With the defaults, `next()` archives current records and marks all inputs pending
again. Retrieve results before advancing so the archive contains values rather
than unresolved references. `update_data(new_data)` replaces the inputs and can
also archive previous records when automatic archiving is enabled.

The archive is an in-memory dictionary keyed by timestamps, not persistent
storage. Current keys have one-second resolution, so multiple archives created
within a second can overwrite each other. Keep returned result snapshots and
save important results explicitly rather than relying on the archive as a log.

### Return results directly with SingleShot

```python
executor.SingleShot = True
records = executor.run(add)
if records is False:
    raise RuntimeError("SingleShot execution failed.")
print(records)
```

`SingleShot=True` makes `run()` return the result-record dictionary and resets
the current jobs to pending for reuse. It disables automatic archiving and
enables automatic continuation. Save the returned dictionary; a subsequent
`get_results()` no longer refers to that completed run. Inspect statuses here
too, because retrieval failures are not necessarily represented by `False`.

## Configuration

| Setting | Purpose |
| --- | --- |
| `instance_metadata` | Arguments for Ray initialization, including local CPU/GPU capacity and dashboard configuration |
| `task_metadata` | Ray remote options for ordinary-function wrappers; explicitly use `num_returns=1` |
| `AutoArchive=True` | Archive records when advancing runs or replacing processed data |
| `AutoContinue=False` | Leave results available after a normal run until you advance explicitly |
| `SingleShot=False` | Use the normal run/retrieve/advance workflow |
| `AutoLaunchDashboard=False` | Do not automatically open the dashboard in a browser |
| `silent=False` | Show scheduling and resource progress; `True` reduces output but does not suppress every message |
| `DEBUG=False` | Enable additional diagnostics when set to `True` |

Supply complete `instance_metadata` and `task_metadata` dictionaries when
overriding them: nested defaults are replaced, not recursively merged. Include
`num_cpus` and `num_gpus` in both. Return one Python object per job; a tuple or
dictionary can hold several values within that single result.

CPU and GPU declarations control Ray scheduling. They do not automatically
parallelize a function internally or turn CPU code into GPU code. Make sure a
task's resource request fits the runtime's capacity.

### Dashboard and runtime ownership

To enable the dashboard, change `include_dashboard` to `True` in the constructor's
`instance_metadata`. After construction, `executor.launch_dashboard()` opens
its URL in a browser. This requires an accessible Ray dashboard and a suitable
browser environment.

Use one executor to manage a local Ray session. Construction detects an existing
Ray initialization and skips creating a new runtime; it does not apply the new
initialization settings in that case. `shutdown()` calls `ray.shutdown()` for
the current driver, so it affects other Ray work sharing that driver.

Ray supports cluster connections through `address`, but ezray's current metadata
checks assume local CPU/GPU fields. The local examples here should not be treated
as a validated remote-cluster configuration. Consult the
[Ray initialization reference](https://docs.ray.io/en/releases-2.42.1/ray-core/api/doc/ray.init.html)
before adapting the runtime setup.

## Notebook example

The [sandbox notebook](examples/sandbox.ipynb) explores metadata, remote and
ordinary functions, SingleShot mode, batches, and archives.

From the source checkout, launch JupyterLab with:

```sh
uv run --locked --group notebook --with jupyterlab jupyter lab examples/sandbox.ipynb
```

The notebook group provides the kernel and widgets. `--with jupyterlab` supplies
the notebook application for this command without adding it to the project.
In an editor, select the kernel associated with `.venv`. Shut down the executor
before rerunning initialization cells or changing runtime settings.

## Repository structure

| Location | Contents |
| --- | --- |
| `src/ezray/ezray.py` | Public executor, runtime configuration, results, and archives |
| `src/ezray/scheduler.py` | Task submission and job-ID mapping |
| `src/ezray/listener.py` | Waiting for ready references and progress reporting |
| `examples/sandbox.ipynb` | Interactive usage examples |

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Ray fails to initialize or the dashboard is not accessible | Use Python 3.12 and the pinned Ray version (see `pyproject.toml`) |
| Ordinary function reports unexpected keywords | Match the inner input-dictionary keys to the function signature |
| Remote function reports missing arguments | Accept one input dictionary in the remote worker |
| Jobs remain pending | Check resource capacity and per-task requests; metadata warnings do not reliably stop initialization |
| `run()` succeeds but results are not retrieved | Inspect worker errors and result statuses; ready references can contain exceptions |
| Another run does no work | Call `next()` to reset processed jobs, or `update_data()` to supply new inputs |
| Earlier archive entries disappear | Avoid relying on second-resolution timestamp keys for rapid successive runs |

Report bugs through [GitHub issues](https://github.com/Zatyrus/ezray/issues), with
a small reproducer, Python/Ray versions, runtime and task metadata, and the
printed error or worker traceback. Pull requests are welcome.

## Citation

If you use ezray in research, cite it using [CITATION.cff](CITATION.cff) or GitHub's
**Cite this repository** feature. Record the package version or commit used in
your work; the citation file may describe an earlier release.

## License

ezray is licensed under the [Apache License 2.0](LICENSE).