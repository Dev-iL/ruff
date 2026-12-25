# `airflow-task-invalid-multiple-outputs` (`AIR203`)

```toml
preview = true
lint.select = ["AIR203"]
```

## Explicit multiple outputs

A list of pairs cannot be split into XComs, even when each pair starts with a string.

```py
from airflow.sdk import task

@task(multiple_outputs=True)
def stats():
    # snapshot: airflow-task-invalid-multiple-outputs
    return [("rows", 3)]
```

```snapshot
error[AIR203]: Task with `multiple_outputs=True` must return a mapping or `None`
 --> src/mdtest_snippet.py:6:12
  |
6 |     return [("rows", 3)]
  |            ^^^^^^^^^^^^^
```

A literal key can be checked even when other keys or values are unknown.

```py
@task(multiple_outputs=True, do_xcom_push=True)
def mixed(data, key):
    # snapshot: airflow-task-invalid-multiple-outputs
    return {**data, key: 1, 2: data}
```

```snapshot
error[AIR203]: Task with `multiple_outputs=True` must use string keys
  --> src/mdtest_snippet.py:10:29
   |
10 |     return {**data, key: 1, 2: data}
   |                             ^
```

## Return paths and aliases

```py
from airflow.decorators import task as make_task

@make_task(multiple_outputs=True)
def choose(n):
    if n == 0:
        return 42  # error: [airflow-task-invalid-multiple-outputs]
    if n == 1:
        return "one"  # error: [airflow-task-invalid-multiple-outputs]
    if n == 2:
        return (n, n)  # error: [airflow-task-invalid-multiple-outputs]
    if n == 3:
        return {n}  # error: [airflow-task-invalid-multiple-outputs]
    if n == 4:
        return {None: n}  # error: [airflow-task-invalid-multiple-outputs]
    if n == 5:
        return {("a", "b"): n}  # error: [airflow-task-invalid-multiple-outputs]
    if n == 6:
        return {-1: n}  # error: [airflow-task-invalid-multiple-outputs]
    return {"count": n}
```

## Valid and unknown results

```py
from airflow.sdk import task

@task(multiple_outputs=True)
def result(data, key) -> int:
    def helper():
        return 1

    class Inner:
        def method(self):
            return []

    if key:
        return {key: helper(), **data}
    if data:
        return data
    return None

@task(multiple_outputs=True)
def empty():
    return {}

@task(multiple_outputs=True)
def no_result():
    return
```

## Explicit and inferred multiple outputs

For the same return value, AIR202 reports the inferred setting and AIR203 reports the invalid
key only when the task explicitly requests multiple outputs.

```toml
preview = true
lint.select = ["AIR202", "AIR203"]
```

```py
from airflow.sdk import task

@task  # error: [airflow-task-implicit-multiple-outputs]
def inferred() -> dict:
    return {1: "a"}

@task(multiple_outputs=True)
def explicit() -> dict:
    return {1: "a"}  # error: [airflow-task-invalid-multiple-outputs]
```

## Settings and other decorators

```py
from airflow.sdk import task

@task(multiple_outputs=False)
def single():
    return []

@task(multiple_outputs=True, do_xcom_push=False)
def disabled():
    return []

@task(multiple_outputs=True, do_xcom_push=enabled)
def dynamic_push():
    return []

@task(multiple_outputs=enabled)
def dynamic_split():
    return []

@task(multiple_outputs=True, **options)
def unpacked():
    return []

@task(multiple_outputs=True, default_args={"do_xcom_push": False})
def defaults():
    return []

@task.bash(multiple_outputs=True, output_processor=json.loads)
def command():
    return 'echo {"rows": 3}'

@task(multiple_outputs=True)
@convert_to_mapping
def wrapped():
    return []

from other import task as other_task

@other_task(multiple_outputs=True)
def unrelated():
    return []
```
