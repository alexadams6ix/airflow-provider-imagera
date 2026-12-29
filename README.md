# airflow-provider-imagera

An [Apache Airflow](https://airflow.apache.org) provider that makes images, videos, voices, music and 3D models with the
[Imagera API](https://platform.imagera.ai/docs). One key reaches about 400 models. We make both the API and this provider.
The API is a paid service; a Test key is free and answers with sample files.

What it takes care of:

- **A retried task isn't charged twice.** A run is named after its DAG, DAG run, task and input. When the task is tried again
  or cleared within 24 hours, it finds the run it had already started. Only a failed or cancelled run is started anew, and
  those cost nothing.
- **A price limit per run.** With `max_usd` the task asks the price of this exact input first. Above your limit it fails, and
  nothing is started.
- **Long videos don't hold a worker.** `deferrable=True` waits in the triggerer.

[Tested](https://github.com/alexadams6ix/airflow-provider-imagera/actions) on Airflow 2.10, 2.11, 3.0, 3.1, 3.3 and 3.4.

## Install

```bash
pip install https://github.com/alexadams6ix/airflow-provider-imagera/releases/download/0.1.0/airflow_provider_imagera-0.1.0-py3-none-any.whl
```

Create a key at [platform.imagera.ai/keys](https://platform.imagera.ai/keys). Then add a connection of the type **Imagera** with
the id `imagera_default` and paste the key, or set it in the environment:

```bash
export AIRFLOW_CONN_IMAGERA_DEFAULT='{"conn_type": "imagera", "password": "ima_sk_..."}'
```

## Use it

```python
from imagera_provider.operator import ImageraRunOperator

picture = ImageraRunOperator(
    task_id="picture",
    model="z-image",
    input={"prompt": "a green enamel mug on a linen table", "aspect_ratio": "1:1"},
    max_usd=0.05,
    save_to="s3://aws_default@my-bucket/pictures",
    retries=2,
)
```

The task hands this on through XCom:

```python
{
    "request_id": "…",
    "model": "z-image",
    "files": [{"kind": "image", "url": "https://…", "file_name": "…", "type": "image/png", "saved_to": "s3://…"}],
    "usd": 0.008,
}
```

One picture per product is a mapped task: `ImageraRunOperator.partial(task_id="pictures", model="z-image").expand(input=rows)`.
[`example_imagera.py`](https://github.com/alexadams6ix/airflow-provider-imagera/blob/main/src/imagera_provider/example_dags/example_imagera.py) does that and makes a clip beside it.

| | |
|---|---|
| `ImageraRunOperator` | runs one model and waits, in the worker or in the triggerer; `wait_for_completion=False` returns at once |
| `ImageraRunSensor` | waits for a run that another task has started, and hands on its files |
| `ImageraHook` | `price`, `start`, `status`, `wait`, `result` and `cancel`, for your own tasks |

Models and their inputs: [platform.imagera.ai/models](https://platform.imagera.ai/models), or `GET https://api.imagera.ai/v1/models`.

## Good to know

- `max_usd` counts the higher price that a backup server may ask when a provider fails. The key can have a spending cap of its
  own too; that one holds for all your DAGs together.
- To make a new file for the same input, start a new DAG run. Clearing the task gives you the first file again, for 24 hours.
  After that a cleared task starts a new run, and that one is charged.
- A wrong input or a refused key fails the task at once, without its retries. A busy API or a lost line is tried again.
- Every run carries the tags `airflow`, `dag:…` and `task:…`. `GET /v1/usage?group_by=tag` adds up what each DAG has spent, on
  keys that are billed from an API balance.
- `save_to` copies the files. A folder on S3 needs `apache-airflow-providers-amazon[s3fs]`. Without `save_to` you get links, and videos are deleted from your Imagera library after 7 to 90 days,
  depending on your plan.
- Inputs that take a picture or a clip want a link. [`POST /v1/files`](https://platform.imagera.ai/docs/files) turns a file of
  yours into one.
- Killing a task cancels its run while that still waits in the queue. A run that has begun goes on. For a task that waits in
  the triggerer this needs Airflow 3.3.
- `files` also holds what a model makes beside its result, under its own name as `kind`: `last_frame`, `usdz_model`. Models
  that answer with data, such as AI detection, fill `metadata`.

## Tests

They run whole DAGs in a real Airflow against a small web server that answers like the API, so they need no key:

```bash
pip install -e . pytest && pytest
```

MIT licence. The code was written with AI assistance (Claude Code). Questions:
[open an issue](https://github.com/alexadams6ix/airflow-provider-imagera/issues).
