# `airflow-date-in-asset-dag` (`AIR008`)

```toml
preview = true
lint.select = ["AIR008"]
```

## Asset and time schedules

Airflow omits the logical date and its derived values when an asset triggers a Dag run.

```py
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

with DAG("asset", schedule=[Asset("orders")]):
    BashOperator(
        task_id="report",
        bash_command="echo {{ ds }}",  # snapshot: airflow-date-in-asset-dag
    )

with DAG("daily", schedule="@daily"):
    BashOperator(task_id="report", bash_command="echo {{ ds }}")
```

```snapshot
error[AIR008]: Template variable `ds` is unavailable in asset-triggered Dag runs
 --> src/mdtest_snippet.py:7:22
  |
7 |         bash_command="echo {{ ds }}",  # snapshot: airflow-date-in-asset-dag
  |                      ^^^^^^^^^^^^^^^
```

## TaskFlow arguments

TaskFlow renders literal keyword arguments before the task can read them
([Airflow #58516](https://github.com/apache/airflow/issues/58516)).

```py
from airflow.decorators import dag, task
from airflow.sdk import Asset

sample_asset = Asset("sample_asset")

@dag(schedule=[sample_asset])
def consume():
    @task
    def print_execution_date(ds: str):
        print(ds)

    print_execution_date(ds="{{ ds }}")  # snapshot: airflow-date-in-asset-dag

consume()
```

```snapshot
error[AIR008]: Template variable `ds` is unavailable in asset-triggered Dag runs
  --> src/mdtest_snippet.py:12:29
   |
12 |     print_execution_date(ds="{{ ds }}")  # snapshot: airflow-date-in-asset-dag
   |                             ^^^^^^^^^^
```

Positional arguments also support templates. The same guards apply to both forms.

```py
from airflow.sdk import dag as workflow, task as step

@workflow(schedule=[Asset("orders")])
def report():
    @step()
    def show(value):
        print(value)

    # error: [airflow-date-in-asset-dag]
    show("interval ends at {{ data_interval_end }}")
    show(value="{{ ds | default('unknown') }}")
    show("{{ run_id }}")
    show(value="{{ ds }}", **options)
    show.override(task_id="other")("{{ ds }}")

    def helper():
        show("{{ ds }}")
```

## TaskFlow context

The task must be defined locally and have a single standard Python task decorator.

```py
from airflow.sdk import Asset, dag, task
from custom import task as custom_task

@task
def external(value):
    print(value)

@dag(schedule=[Asset("orders")])
def consume():
    @custom_task
    def custom(value): ...

    @task
    @wrapper
    def wrapped(value): ...

    @task(templates_exts=[".sql"])
    def configured(value): ...

    def plain(value): ...

    external("{{ ds }}")
    custom("{{ ds }}")
    wrapped("{{ ds }}")
    configured("{{ ds }}.sql")
    plain("{{ ds }}")
```

Scheduled, wrapped and customized Dags are skipped.

```py
@dag(schedule="@daily")
def daily():
    @task
    def show(value): ...

    show("{{ ds }}")

@wrapper
@dag(schedule=[Asset("orders")])
def wrapped():
    @task
    def show(value): ...

    show("{{ ds }}")

@dag(schedule=[Asset("orders")], user_defined_macros={"ds": "today"})
def customized():
    @task
    def show(value): ...

    show("{{ ds }}")
```

## Date variables and aliases

A schedule can combine inline assets and names assigned to assets. Each command gets one diagnostic,
even when it references several missing variables.

```py
from airflow.providers.standard.operators.bash import BashOperator as Bash
from airflow.sdk import DAG as Workflow, Asset as Input

orders = Input("orders")
with Workflow("consume", schedule=[orders]):
    # error: [airflow-date-in-asset-dag]
    report = Bash(task_id="report", bash_command="echo {{ ds }}")

with Workflow("process", schedule=[orders, Input("prices")]) as dag:
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="logical", bash_command="echo {{logical_date}}")
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="day", bash_command="echo {{ run_id }} {{ ds_nodash }}")
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="timestamp", bash_command="echo {{ ts }}")
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="compact", bash_command="echo {{ ts_nodash }}")
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="zone", bash_command="echo {{ ts_nodash_with_tz }}")
    # error: [airflow-date-in-asset-dag] "`data_interval_start`"
    Bash(task_id="start", bash_command="echo {{ data_interval_start }} {{ ds }}")
    # error: [airflow-date-in-asset-dag]
    Bash(task_id="end", bash_command="echo {{ data_interval_end }}")
    Bash(task_id="run", bash_command="echo {{ run_id }} {{ triggering_asset_events }}")
```

## Guards and custom values

Only bare names in simple substitutions are checked. Jinja blocks can guard, define or escape them.

```py
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

with DAG("asset", schedule=[Asset("orders")]):
    BashOperator(task_id="default", bash_command="echo {{ ds | default('unknown') }}")
    BashOperator(task_id="guard", bash_command="{% if ds is defined %}echo {{ ds }}{% endif %}")
    BashOperator(task_id="set", bash_command="{% set ds = 'today' %}echo {{ ds }}")
    BashOperator(task_id="raw", bash_command="{% raw %}echo {{ ds }}{% endraw %}")
    BashOperator(task_id="comment", bash_command="echo {# {{ ds }} #}")
    BashOperator(task_id="quoted", bash_command="echo {{ '{{ ds }}' }}")
    BashOperator(task_id="custom", bash_command="echo {{ params.ds }}")
    BashOperator(task_id="other", bash_command="echo {{ my_ds }}")
```

## Mixed and unresolved schedules

```py
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, AssetOrTimeSchedule, CronTriggerTimetable

orders = Asset("orders")
with DAG(
    "mixed",
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("0 1 * * 3", timezone="UTC"),
        assets=[orders],
    ),
):
    BashOperator(task_id="mixed", bash_command="echo {{ ds }}")

with DAG("manual", schedule=None):
    BashOperator(task_id="manual", bash_command="echo {{ ds }}")
with DAG("empty", schedule=[]):
    BashOperator(task_id="empty", bash_command="echo {{ ds }}")
with DAG("unknown", schedule=[orders, other]):
    BashOperator(task_id="unknown", bash_command="echo {{ ds }}")
with DAG("unpacked", schedule=[orders, *others]):
    BashOperator(task_id="unpacked", bash_command="echo {{ ds }}")

source = other
if condition:
    source = Asset("source")
with DAG("reassigned", schedule=[source]):
    BashOperator(task_id="reassigned", bash_command="echo {{ ds }}")
```

## Template settings

Custom Jinja environments can change the names available to templates or how they render.

```py
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

orders = Asset("orders")
with DAG("macros", schedule=[orders], user_defined_macros={"ds": "today"}):
    BashOperator(task_id="macro", bash_command="echo {{ ds }}")
with DAG("environment", schedule=[orders], jinja_environment_kwargs=settings):
    BashOperator(task_id="environment", bash_command="echo {{ ds }}")
with DAG("undefined", schedule=[orders], template_undefined=undefined):
    BashOperator(task_id="undefined", bash_command="echo {{ ds }}")
with DAG("native", schedule=[orders], render_template_as_native_obj=True):
    BashOperator(task_id="native", bash_command="echo {{ ds }}")
with DAG("filters", schedule=[orders], user_defined_filters=filters):
    BashOperator(task_id="filters", bash_command="echo {{ ds }}")
with DAG("unknown", schedule=[orders], **options):
    BashOperator(task_id="unknown", bash_command="echo {{ ds }}")
```

## Operator and Dag context

Only the standard operator's literal inline command is checked. File names ending in `.sh` or `.bash`
refer to external templates.

```py
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset
from custom import Asset as CustomAsset
from custom import BashOperator as CustomBash
from custom import DAG as CustomDag

command = "echo {{ ds }}"
with CustomDag("custom", schedule=[Asset("orders")]):
    BashOperator(task_id="custom_dag", bash_command="echo {{ ds }}")
with DAG("custom_asset", schedule=[CustomAsset("orders")]):
    BashOperator(task_id="custom_asset", bash_command="echo {{ ds }}")

with DAG("asset", schedule=[Asset("orders")]):
    CustomBash(task_id="custom", bash_command="echo {{ ds }}")
    BashOperator(task_id="file", bash_command="{{ ds }}.sh")
    BashOperator(task_id="script", bash_command="{{ ds }}.bash")
    BashOperator(task_id="dynamic", bash_command=command)
    BashOperator(task_id="other", bash_command="echo ok", doc="{{ ds }}")
    BashOperator(task_id="explicit", bash_command="echo {{ ds }}", dag=other)
    BashOperator(task_id="unpacked", bash_command="echo {{ ds }}", **options)

    def build_task():
        return BashOperator(task_id="later", bash_command="echo {{ ds }}")

    delayed = lambda: BashOperator(task_id="delayed", bash_command="echo {{ ds }}")

    with DAG("inner", schedule="@daily"):
        BashOperator(task_id="daily", bash_command="echo {{ ds }}")

BashOperator(task_id="outside", bash_command="echo {{ ds }}")
```
