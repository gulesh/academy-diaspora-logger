# academy-diaspora-logger

Academy `LogConfig` that ships agent logs to a [Diaspora](https://diaspora-project.org) Kafka topic, with built-in support for running agents on [Globus Compute](https://www.globus.org/compute).

Also ships a `diaspora` CLI for signing in, fetching events, and clearing topics.

## Installation

```bash
pip install academy-diaspora-logger
```

> **Globus Compute users:** install the same version of this package on **both** your local machine and the remote endpoint so that dill can deserialize `DiasporaLogConfig` on the worker.

---

## Topic names

Every Diaspora topic lives in a namespace tied to your Globus identity (e.g. `ns-8fd0c242d30d`). The fully-qualified Kafka topic is `<namespace>.<topic>`.

Anywhere this package takes a topic (`DiasporaLogConfig`, `prefetch()`, `get_diaspora_events`, `diaspora context`), you can pass either form:

- **Short name** (`lol1`), which gets your default namespace added: `ns-8fd0c242d30d.lol1`.
- **Fully-qualified name** (`ns-8fd0c242d30d.lol1`), which is used as-is.

So `DiasporaLogConfig("lol1")` and `diaspora context --topic lol1` refer to the same topic. Because a `.` marks a qualified name, short names shouldn't contain one.

`DiasporaLogConfig` creates the topic if it doesn't exist yet. If it can't create the topic and you may not write to it either, `init_logging()` / `prefetch()` raise `DiasporaTopicError` rather than silently sending logs nowhere. If `diaspora context` prints `No partitions assigned for topic ...`, that topic does not exist.

---

## Python API

### Local execution (threads / local processes)

```python
from diaspora_logger import DiasporaLogConfig
from academy.manager import Manager
from academy.exchange import LocalExchangeFactory
from concurrent.futures import ThreadPoolExecutor

log_cfg = DiasporaLogConfig(kafka_topic)

async with await Manager.from_exchange_factory(
    factory=LocalExchangeFactory(),
    executors=ThreadPoolExecutor(max_workers=3),
    log_config=log_cfg,
) as manager:
    ...
```

### Globus Compute (remote execution)

Call `prefetch()` on your **local machine** before launching agents. It uses your locally cached Globus credentials to get a Globus token for Diaspora and embeds it in the config. The remote worker receives the token via the pickled config and never needs to sign in itself.

> **Keep the config secret:** until its token ends, whoever has the config can do everything in Diaspora that you can, such as read, write, share and delete your topics. The token works for no other Globus service. It lasts up to 48 hours. After that, the worker's logs no longer reach the topic, so call `prefetch()` again and relaunch the agents of a longer job.

```python
from diaspora_logger import DiasporaLogConfig
from academy.manager import Manager
from academy.exchange.cloud.client import HttpExchangeFactory
from globus_compute_sdk import Executor as GCExecutor

log_cfg = DiasporaLogConfig.prefetch(kafka_topic)

async with await Manager.from_exchange_factory(
    factory=HttpExchangeFactory(),
    executors=GCExecutor(endpoint_id),
    log_config=log_cfg,
) as manager:
    ...
```

### Consuming events locally

```python
from diaspora_context import get_diaspora_events

result = get_diaspora_events(
    topic_name=kafka_topic,
    time_horizon=time_before_ms,   # unix epoch milliseconds
)
for event in result["events"]:
    print(event)
```

---

## CLI

After installation a `diaspora` command is available on your PATH.

### `diaspora setup`

Sign in with Globus, and print your Globus ID and your namespace. Run it again if your sign-in has expired.

```bash
diaspora setup
```

### `diaspora context`

Fetch recent events from a topic and print them as JSON.

```bash
diaspora context --topic my-topic
diaspora context --topic ns-abc123.my-topic --lookback 7200   # last 2 hours
diaspora context --topic my-topic --time-horizon 1718000000000 --max-messages 500
```

| Flag | Default | Description |
|---|---|---|
| `--topic` | required | Topic name (short or fully-qualified) |
| `--lookback` | `3600` | Seconds to look back from now |
| `--time-horizon` | — | Unix-epoch ms timestamp (overrides `--lookback`) |
| `--timeout-ms` | `30000` | Consumer poll timeout |
| `--max-messages` | `10000` | Maximum events to return |

### `diaspora clear`

Recreate (wipe) a topic, which also ends its sharing with other users. Like `context`, it takes `--topic` with a short or fully-qualified name.

```bash
diaspora clear --topic my-topic
diaspora clear --topic ns-abc123.my-topic
```

---

## How it works

| Scenario | Auth | How credentials reach Kafka |
|---|---|---|
| Local | Globus tokens on disk | `KafkaProducer` calls `Client().create_key()` automatically |
| Globus Compute | `prefetch()` called locally once | Globus token embedded in pickled config, used on worker to write over HTTPS |

`prefetch()` gets a new token once on the local machine (where Globus tokens are cached) and stores it in the config object. When Academy pickles the config and ships it to the remote worker, the token travels with it. `init_logging()` on the remote then starts a thread that writes the logs through the Diaspora web service in batches — no Globus sign-in and no Kafka connection needed on the worker side.

Logging on the worker only puts a record in a queue, so it never waits for the network. If the web service fails, the thread tries again every 5 seconds, which may write some records twice. What it can't deliver is reported on the worker's stderr: records over 1 MB, records beyond 10,000 waiting ones, records that the service refuses (for example because the token has ended), and how many are left `send_timeout` seconds after the agent ends.

In both scenarios, a process that is forked after logging has started does not ship its logs, and nothing reports that.

## Requirements

- Python ≥ 3.10
- `academy-py >= 0.3.1`
- `diaspora-event-sdk >= 0.6`, which installs `kafka-python` 3 (older versions can't reach the Diaspora service any more)
- `certifi` (optional, recommended for macOS SSL)
