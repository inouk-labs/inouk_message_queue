# Inouk Message Queue (IMQ)

> **This repository is maintained on GitLab:** <https://gitlab.com/cmorisse/inouk_message_queue>
>
> <https://github.com/inouk-labs/inouk_message_queue> is a read-only mirror, updated from GitLab on
> every push to a release branch. A commit pushed to GitHub is overwritten by the next update:
> open issues and merge requests on GitLab.

**The production-ready task queue system built for Odoo developers who need reliable asynchronous processing.**

Turn an Odoo model method into an async task with a single decorator. Get enterprise-grade task processing with exactly-once delivery, automatic retries, comprehensive logging, and transparent scaling from PostgreSQL to AWS SQS.

## What IMQ Is

**IMQ is a task queue system** designed for business applications that require:
- **Exactly-once processing** - No duplicate task execution
- **Ordered task processing** - Sequential execution within queues  
- **Reliable delivery** - Tasks are never lost, even during failures
- **Business transaction safety** - Full integration with Odoo's database transactions
- **Comprehensive audit trails** - Complete logging and monitoring of all task execution

## What IMQ Is NOT

IMQ is **not** a pub/sub system, event streaming platform, or real-time messaging solution. It's specifically designed for **reliable task processing** where business semantics and data consistency matter more than raw throughput.

## Why Choose IMQ?

### 🎯 **Effortless Odoo Integration**
```python
from odoo import models
from odoo.addons.inouk_message_queue.api import processor_method

class SaleOrder(models.Model):
    _inherit = 'sale.order'

    @processor_method('default')
    def rebuild_report(self, _imq_logger=None):
        """Rebuild report for {0.name}"""
        _imq_logger.info("Rebuilding %s", self.name)

# That's it! Call anywhere in Odoo — pass the recordset explicitly:
order.rebuild_report.run_async(order)
```

### 📊 **Complete Observability**
- **Automatic log capture** - Every print, log, and error is captured and stored
- **Comprehensive GUI** - Monitor, debug, and replay tasks through Odoo's interface
- **Processing history** - Full audit trail with timing, attempts, and outcomes
- **Performance metrics** - Built-in Prometheus metrics and health endpoints

### 🏗️ **Production-Ready Architecture**
- **Dual queue providers** - PostgreSQL (ACID, HA, zero extra infrastructure) and AWS SQS (standard and FIFO)
- **Transparent switching** - Change providers without modifying application code; mix them per queue
- **Kubernetes-ready** - Production deployments with monitoring and autoscaling
- **Battle-tested** - Used in production Odoo environments

### 🛡️ **Robust & Reliable**
- **Exactly-once delivery** - Business-critical tasks execute once and only once
- **Automatic retries** - `IMQRetryableError` retries with configurable delays and backoff
- **Permanent failures** - `IMQError` marks a failure as final, with no retry
- **Graceful worker shutdown** - `IMQTerminateException` stops a worker cleanly
- **Database transaction safety** - Tasks integrate seamlessly with Odoo's transaction model
- **Dead letter handling** - Failed messages are preserved for analysis

### 🔧 **Developer Experience**
- **Four entry points, one contract** - see [Choosing Your Entry Point](#choosing-your-entry-point)
- **Automatic serialization** - Handles Odoo models, records, and JSON-serializable objects
- **Rich debugging** - Inspect task state, logs, and execution history from the GUI or the CLI
- **Flexible routing** - Route tasks to specific queues and workers
- **Notifications** - Odoo chat integration for processing outcomes
- **Source-available** - FSL-1.1-MIT licensed (Functional Source License; each version converts to the MIT license two years after its release)

## Installation

1. Add `inouk_message_queue` to your Odoo addons path
2. Install the module through Odoo's Apps menu
3. Configure your queue provider — PostgreSQL works with zero configuration; see [AWS SQS Configuration](#aws-sqs-configuration) for the cloud provider

## Quick Start

### 1. Create a Task

```python
from odoo import models
from odoo.addons.inouk_message_queue.api import processor_method

class MyModel(models.Model):
    _name = 'my.model'

    @processor_method('default')
    def process_records(self, _imq_logger=None):
        """Process {0.name} records"""
        for record in self:
            _imq_logger.info("Processing %s", record.name)
            # Your processing logic
        return f"Processed {len(self)} records"
```

Two details in that snippet are load-bearing, and both are easy to miss:

- **The docstring becomes the message name.** It is formatted against the recordset, so
  `{0.name}` renders as the record's name in the GUI. See
  [Message Naming](#message-naming-_imq_message_name).
- **The `_imq_logger=None` parameter is what turns logging on.** IMQ inspects the
  signature — a task that omits the parameter captures *nothing*, silently. See
  [Log capture is opt-in by signature](#log-capture-is-opt-in-by-signature).

### 2. Execute Asynchronously

```python
records = env['my.model'].search([])
records.process_records.run_async(records)   # note: recordset passed explicitly
```

The task is queued and will be processed by a worker. **Nothing runs until a worker is
running** — see [Worker Command (`imq-worker`)](#worker-command-imq-worker).

### 3. Monitor & Debug

Navigate to **IMQ > Messages** in Odoo to see task execution, logs, and performance
metrics — or use [`imq-ctl`](#imq-control-command-imq-ctl) from the shell.

---

## Choosing Your Entry Point

IMQ offers four ways to get work onto a queue. They differ in *what you are enqueuing*, not
in what happens afterwards — all four produce an `imq.message` consumed by the same workers.

| Entry point | Use when | Contract |
|---|---|---|
| [`@processor_method(queue)`](#processor_method-model-methods) | You are enqueuing a **method of an Odoo model** | `args[0]` must be the recordset, **positional** |
| [`@processor(queue)`](#processor-plain-functions) | You are enqueuing a **plain function** (no `self`) | a `Model` or `Environment` must appear somewhere in the arguments |
| [`send_message(...)`](#send_message-simple-messages-and-selectors) | The producer should **not import the consumer** — decoupling by `selector`, or a message sent from outside Python | resolved to a processor by `selector` at receive time |
| [`enqueue(runnable, ...)`](#enqueue-the-low-level-api) | Rarely called directly — it is what the decorators call | same environment rule as `@processor` |

**Why two decorators rather than one?** IMQ cannot tell a function from a method by
inspection, so it relies on your declaration (`api.py`, `processor_method` docstring):

> *Since we are unable to know if a callable is a method or a function we rely on
> developer's declaration, hence both decorators `@processor` and `@processor_method`.*

### The one rule that binds every entry point

**Every enqueue must carry an Odoo environment.** IMQ needs it to save the calling context
and restore it when the task later runs on a worker. `enqueue()` scans the arguments and
picks the first `odoo.models.Model` or `odoo.api.Environment` it finds; if there is none it
raises `MissingError`.

```python
# ❌ MissingError — an int is not an environment
send_welcome_email.run_async(user.id)

# ✅ the recordset carries the environment
send_welcome_email.run_async(user)

# ✅ or pass the environment explicitly
process_heavy_task.run_async(env, {'name': 'My Task'})
```

For `@processor_method` the rule is stricter: the recordset must be **`args[0]`, positional**.
The decorator asserts it before doing anything else.

```python
# ❌ AssertionError — no positional recordset
records.process_records.run_async()

# ✅
records.process_records.run_async(records)
```

This trips people up because `records.process_records` *looks* bound. It is not: `run_async`
is an attribute attached to the underlying function, so it receives nothing implicitly.

### `@processor_method`: model methods

```python
from odoo import models
from odoo.addons.inouk_message_queue.api import processor_method

class MyModel(models.Model):
    _name = 'my.model'

    @processor_method('default')
    def process_records(self, _imq_logger=None):
        """Process {0.name} records"""
        for record in self:
            _imq_logger.info("Processing %s", record.name)
        return f"Processed {len(self)} records"

records = env['my.model'].search([])
records.process_records.run_async(records)
```

Signature: `processor_method(queue_name='default', processor_visibility_timeout=0)`.

### `@processor`: plain functions

For module-level functions that are not model methods.

```python
from odoo.addons.inouk_message_queue.api import processor

@processor('default')
def process_heavy_task(env, data, _imq_logger=None):
    """Process heavy task: {data.get('name')}"""
    _imq_logger.info("Processing started")
    return "Success"

process_heavy_task.run_async(env, {'name': 'My Task'})
```

Signature: `processor(queue_name='default', processor_visibility_timeout=0)`.

Both decorators also expose `.message()` and `.delay()` as **deprecated aliases** of
`.run_async()`. They still work but log a warning at every call; use `.run_async()`.

### `send_message`: simple messages and selectors

The decorators enqueue a *callable* — the producer holds a Python reference to the consumer.
A **simple message** inverts that: it carries a `selector` string, and IMQ resolves the
selector to a processor at receive time. The producer never imports the consumer.

Use it when the producer and the consumer should stay decoupled, or when the producer is not
in a position to import the task at all.

```python
from odoo.addons.inouk_message_queue.api import send_message

send_message(
    env,
    'default',                       # queue name, queue record, or None for 'default'
    'UsageData.upsert',              # selector — resolved to a processor at receive time
    {'host': 'web-03', 'cpu': 42},   # payload (JSON-serializable)
    message_name="Upsert usage data for web-03",
)
```

Full signature:

```python
send_message(
    env, queue, selector, payload,
    message_group=None, message_deduplication_id=None,
    message_name=None, message_attributes=None, deduplication_interval_s=None,
)
```

To receive them, create a processor record with `type = simple` and the matching `selector`
under **IMQ > Configuration > Processors** (or ship it as XML data).

**On a FIFO queue, `message_group` is mandatory** — `send_message` raises `IMQError` without
it, because a FIFO queue has no way to order a message that belongs to no group.

`deduplication_interval_s` has the same meaning as `_imq_deduplication_interval_s` in
`enqueue()`; `None` inherits the queue's setting. See
[Message Deduplication](#message-deduplication-fifo-queues).

### `enqueue`: the low-level API

`enqueue(runnable, *args, **kwargs)` is what both decorators call. Calling it directly is
rarely useful, but it is the function whose docstring documents the `_imq_*` keyword
arguments — see the [complete reference](#the-_imq_-keyword-arguments).

### Running synchronously (bypassing the queue)

Any enqueue call accepts `_imq_run_synchronously=True`, which **skips the queue entirely**:
the callable runs inline, in the caller's transaction, and its return value is returned to
the caller. No message is created, nothing appears in the GUI, and no worker is involved.

```python
# Runs right here, right now — returns the task's own return value
result = records.process_records.run_async(records, _imq_run_synchronously=True)
```

This is the natural way to let one code path serve both modes. Beware the polarity when you
derive it from an `async` flag — `_imq_run_synchronously = not run_async` — an inversion that
has caused real bugs in consuming projects.

## The `_imq_*` keyword arguments

Every entry point accepts the same set of magic keyword arguments. `enqueue()` **consumes**
them — they are stripped from `kwargs` and never reach your task.

> ⚠ **Unknown `_imq_*` names are silently forwarded to your task.** IMQ removes the ones it
> knows and passes the rest through as ordinary keyword arguments. A typo like
> `_imq_messqge_group` therefore raises nothing: it either lands in your task's `**kwargs`
> and is ignored, or raises a confusing `TypeError`. **Spell them carefully** — this table is
> the complete list.

### Routing and identity

| Kwarg | Default | Effect |
|---|---|---|
| `_imq_queue_name` | `'default'` | Queue to send to. The decorators pre-fill it from their own `queue_name`; pass it explicitly to override per call. |
| `_imq_message_name` | docstring, then generated | Human-readable name shown in the GUI. See [Message Naming](#message-naming-_imq_message_name). |
| `_imq_message_group` | auto | **FIFO**: the ordering key — messages sharing a group are processed strictly in order, and one failure blocks the rest of the group. **Standard**: just a tag, useful to group one fan-out for `imq-ctl get message --group`. Inherited automatically by tasks enqueued from inside a running task. |
| `_imq_requesting_user_id` | `env.user` | Who asked for the task. Drives notification routing. **Set it explicitly when the task runs under an escalated identity**, otherwise the notification goes to the escalation account instead of the human. |

### Deduplication

| Kwarg | Default | Effect |
|---|---|---|
| `_imq_message_deduplication_id` | hash of the body | Identity used to suppress duplicates on a FIFO queue. **Always pass it explicitly** — see the trap in [Message Deduplication](#message-deduplication-fifo-queues). |
| `_imq_deduplication_interval_s` | queue setting | Window, in seconds, for this enqueue only. `None` inherits the queue; `0` means a zero-length window (never suppresses) and is **not** a synonym for inherit; negative raises. PostgreSQL only — AWS SQS fixes its FIFO window at 5 minutes and this is ignored with a warning. |
| `_imq_raise_on_duplicate` | provider default | Raise instead of returning `{'error_code': 'MESSAGE_IS_DUPLICATED', …}` when an enqueue is suppressed. |

### Execution

| Kwarg | Default | Effect |
|---|---|---|
| `_imq_run_synchronously` | `False` | Bypass the queue entirely: run inline and return the task's own value. No message is created. |
| `_imq_processor_visibility_timeout` | `0` | Per-processor visibility timeout override, in seconds. `0` means "use the queue's". The decorators pass their own `processor_visibility_timeout` through this. |
| `_imq_logger` | absent | **Never passed by a caller** — it is how IMQ decides whether to capture logs, and the worker injects the real logger at run time. See below. |

### Reporting and fan-out

| Kwarg | Default | Effect |
|---|---|---|
| `_imq_stats_category` | none | Low-cardinality *kind* of task — the aggregation axis. |
| `_imq_stats_target` | none | Free-form *what it acted on* — the filter axis. |
| `_imq_return_duration_hint` | `False` | Merge a duration estimate into the value `run_async` returns, so the caller gets an ETA at launch without a follow-up `get_task_status()` call. Requires `_imq_stats_category`. |
| `_imq_parent_message_id` | none | Attach this message to a parent, so the parent's `get_task_status()` reports `children_summary` / `children`. |
| `_imq_target_children_count` | none | How many children the parent should expect — lets progress be computed before every child exists. |

### Internal

| Kwarg | Effect |
|---|---|
| `_imq_is_method` | Set by `@processor_method` to mark the callable as a method. Do not pass it yourself. |
| `_imq_ephemeral_env` | Consumed and discarded while scanning for the environment. Lets you hand `enqueue()` an environment that must not be treated as a task argument. |

### Log capture is opt-in by signature

IMQ decides whether to capture a task's output by **inspecting its signature**:

```python
logging_activated = '_imq_logger' in function_signature.args
```

A task that declares `_imq_logger=None` gets a real logger injected at run time, and
everything it logs — plus anything printed to stdout — is stored on the message and visible
in the GUI. **A task that omits the parameter captures nothing, silently.** There is no
warning; the message simply has an empty log.

```python
@processor_method('default')
def with_logs(self, _imq_logger=None):     # ✅ captured
    _imq_logger.info("visible in the GUI")

@processor_method('default')
def without_logs(self):                    # ⚠ runs fine, captures nothing
    ...
```

The convention for a task that also runs synchronously is to fall back to the module logger:

```python
def my_task(self, _imq_logger=None):
    _task_logger = _imq_logger or _logger
    _task_logger.info("works in both modes")
```

### Reading your own message id

A running task learns its own message id from the context:

```python
message_id = env.context.get('_imq_message_id')
```

It is **absent when the code runs outside IMQ**, which makes it the supported way to ask *"am
I running inside a worker?"* — and the handle you pass to children as
`_imq_parent_message_id`.

Two more context keys are set at run time: `_imq_su` records whether the enqueueing
environment was in superuser mode, so it can be restored faithfully on the worker.

## Configuration

### Queue Setup

1. Navigate to **IMQ > Configuration > Queues**
2. Create a new queue:
   - **Name**: Internal identifier (e.g., 'default')
   - **Provider**: AWS SQS or PostgreSQL
   - **Type**: Standard or FIFO
   - **Visibility Timeout**: Time a message stays invisible after delivery

### AWS SQS Configuration

```python
queue.write({
    'provider': 'aws_sqs',
    'region': 'us-east-1',
    'key': 'your-access-key',
    'secret': 'your-secret-key',
    'database_bound_q': True,  # Prefix queue name with Odoo database name
})
```

### Worker Types

IMQ provides two types of workers for processing messages:

#### Legacy Cron Workers (v2)
- **Runs inside Odoo**: Execute as standard Odoo scheduled actions (cron jobs)
- **Easy setup**: No additional infrastructure required - works in any Odoo instance
- **Lower performance**: Limited by Odoo's cron execution model
- **Best for**: Development, testing, and low-volume production environments

#### Standalone Workers (v3) - Recommended
- **Dedicated processes**: Run as separate processes outside of Odoo's web server
- **High performance**: Optimized for throughput with dedicated processing threads
- **Advanced features**: Pattern matching, round-robin processing, health monitoring
- **Production ready**: Kubernetes support, Prometheus metrics, graceful shutdowns
- **Best for**: Production environments requiring reliability and scale

#### Choosing Worker Type

| Feature | Cron Workers (v2) | Standalone Workers (v3) |
|---------|-------------------|------------------------|
| Setup complexity | Simple | Moderate |
| Performance | Lower | Higher |
| Resource usage | Shared with Odoo | Dedicated |
| Monitoring | Basic | Advanced (Prometheus) |
| Queue patterns | Fixed queues | Regex patterns |
| Kubernetes ready | No | Yes |
| Recommended for | Development/Testing | Production |

### Worker Configuration

#### Cron Worker Setup
Workers are configured as Odoo cron jobs:
1. Navigate to **Settings > Technical > Automation > Scheduled Actions**
2. Configure the IMQ worker cron job
3. Set execution frequency based on your needs

#### Standalone Worker Setup

> ### 📌 The `<odoo-launcher>` convention
>
> IMQ ships CLI commands as Odoo subcommands, so they are invoked through **your server's
> own launcher** — which differs from one Odoo distribution to the next. Every command in
> this document is therefore written as `<odoo-launcher> imq-… `. Substitute the launcher
> your server uses:
>
> | Server | Launcher |
> |---|---|
> | Plain Odoo | `odoo-bin` |
> | Muppy | `bin/mpy-srv` |
> | Your distribution | whatever wraps `odoo.cli` |
>
> ⚠ **On Odoo 19 the subcommand is spelled with an underscore** — `imq_worker`, not
> `imq-worker`. The dash spelling fails with `Unknown command 'imq-worker'`. Odoo 18 and
> earlier accept the dash.

Deploy workers using the CLI:
```bash
# Process a single queue
<odoo-launcher> imq-worker --database $PGDATABASE --queues=default

# Process multiple queues with a glob pattern
<odoo-launcher> imq-worker --database $PGDATABASE --queues="high_priority_*" --max-messages=1000

# Target a specific list of queues by name (regex alternation)
<odoo-launcher> imq-worker --database $PGDATABASE --queues='(default|pack8s|healthcheck)'

# Run with monitoring enabled
<odoo-launcher> imq-worker --database $PGDATABASE --queues=default --observability-port=9090

# React faster to system-parameter and module changes made by other processes
<odoo-launcher> imq-worker --database $PGDATABASE --queues=default --signaling-check-period-s=2
```

> `--queue` (singular) is kept as a deprecated alias that emits a stderr warning. Update your scripts to use `--queues`. To target several named queues, use a regex alternation like `(a|b|c)`.

### Worker Control via System Parameters

You can control worker execution using system parameters for maintenance or debugging:

#### Stopping Cron Workers

To stop cron workers (traditional Odoo scheduled action workers):

1. Navigate to **Settings > Technical > Parameters > System Parameters**
2. Create or edit parameter:
   - **Key**: `imq.STOP_CRON_WORKERS`
   - **Value**: 
     - `*` to stop all cron workers
     - `hostname1,hostname2` to stop workers on specific servers
     - `server.example.com` to stop workers on a single server

#### Stopping Standalone Workers

To stop standalone workers (IMQ Workers v3):

1. Navigate to **Settings > Technical > Parameters > System Parameters**
2. Create or edit parameter:
   - **Key**: `imq.STOP_STANDALONE_WORKERS`
   - **Value**: 
     - `*` to stop all standalone workers
     - `hostname1,hostname2` to stop workers on specific servers
     - `server.example.com` to stop workers on a single server

#### Examples

```bash
# Stop all cron workers for maintenance
Key: imq.STOP_CRON_WORKERS
Value: *

# Stop standalone workers on production servers only
Key: imq.STOP_STANDALONE_WORKERS  
Value: prod-worker-01.internal,prod-worker-02.internal

# Stop all workers on current server (mixed environment)
Key: imq.STOP_CRON_WORKERS
Value: $(hostname)

Key: imq.STOP_STANDALONE_WORKERS
Value: $(hostname)
```

**Note**: Workers check these parameters periodically and will stop gracefully when detected. This allows for controlled shutdown during deployments or maintenance without killing processes.

**How a running worker sees a parameter you have just created.** `get_param` is an
`@ormcache` read, so it answers from the worker's own process cache. What refreshes that
cache is `Registry.check_signaling()`, which compares the two signaling sequences in the
database against what the process last saw. A standalone worker runs it **at most once every
`--signaling-check-period-s` seconds** (default 5), on the cursor it already holds, before it
fetches each message.

**This period is not the reaction time**, and the difference matters. Two independent things
compose:

| | Cadence | Unit |
|---|---|---|
| how often the worker **asks** for the stop parameter | every 10 processed messages — and every poll while idle, since `processed_count` stays at 0 | messages |
| how fresh the **answer** can be | `--signaling-check-period-s` | seconds |

So an idle worker stops within about the period, which is the case the kill switch mostly
exists for. A busy worker stops within ten messages. And a worker **inside** a single long
message stops when that message ends, whatever either number says.

**That last one is a property of where the check sits, not a limit of the unit chosen.**
`check_signaling` may call `Registry.new()` and replace the process-wide registry; doing that
while a message holds an `Environment` bound to the old one is precisely the corruption to
avoid. So the check belongs between messages — expressing it in messages instead of seconds
would put it in the same place and change nothing here.

Seconds are nevertheless the right unit for it, for the opposite case: **message count does
not advance while a worker is idle**, so a message-based refresh would never refresh an idle
worker — the one you most want the kill switch to reach.

**A module upgrade is picked up the same way**: `check_signaling` returns a *different*
registry when the registry sequence moved, and the worker adopts it — so a long-running
worker executes the code that is deployed now, not the code that was deployed at its boot.

Lower the period for faster reaction, at the cost of one extra query per period per worker.
A failed check is logged and the worker keeps its current caches: a signaling problem slows
propagation, it does not stop the queue draining.

### Message Retention (Purge)

The cron **IMQ: Purge Messages History** (every 6h) applies a **tiered retention**
so the lightweight execution history (`imq.message_processing.processing_time`,
which feeds the `get_task_status` duration hints) outlives the bulky logs.

Age is measured on `end_time`. Two system parameters (in **hours**):

| Parameter | Default | Effect beyond the threshold |
|---|---|---|
| `imq.logs_retention_period_in_hours` | `168` (7 d) | Drops only `imq.message_processing_log` rows. The message and its `imq.message_processing` (hence `processing_time`) are **kept**. |
| `imq.messages_retention_period_in_hours` | `720` (30 d) | Deletes the whole message (cascades to processing + logs). |

So a message's lifecycle is: **0 → 7 d** keep everything · **7 → 30 d** keep
message + duration stats, shed logs · **> 30 d** delete.

Notes:
- Both tiers **skip** `failed / retry / reset / wip / archived` — in-flight work
  and failed-message diagnostics (including their logs) are preserved until
  manually archived.
- If `logs_retention >= messages_retention`, the log tier is a no-op (logs go
  away with the message anyway) and is skipped with a warning.
- Set **`imq.STOP_MESSAGES_PURGE`** (any value) to disable the purge entirely.
- Raise `imq.messages_retention_period_in_hours` to build a longer duration-hint
  history for rarely-run task types.

## Advanced Usage

### Error Handling

```python
from odoo.addons.inouk_message_queue.api import (
    processor, IMQError, IMQRetryableError
)

@processor('default')
def task_with_error_handling(env, data, _imq_logger=None):
    """Task with custom error handling"""
    try:
        # Your logic here
        if not data.get('required_field'):
            raise IMQError("Missing required field - do not retry")
        
        if external_service_down():
            raise IMQRetryableError(
                "Service temporarily unavailable",
                delay=300  # Retry after 5 minutes
            )
            
    except Exception as e:
        _imq_logger.error(f"Unexpected error: {e}")
        raise
```

### Message Deduplication (FIFO Queues)

On a FIFO queue, an enqueue is **suppressed** when a message carrying the same
deduplication id is still in flight (`wip`, `pending` or `retry`) inside a time
window. Nothing is created and nothing is raised by default: `run_async` returns
`{'error_code': 'MESSAGE_IS_DUPLICATED', 'id': None, …}` instead of a message.

```python
# Prevent duplicate processing within a time window
records.process_records.run_async(
    records,                             # mandatory positional recordset
    _imq_message_group='batch-1',
    _imq_message_deduplication_id='unique-task-id',
    _imq_deduplication_interval_s=600,   # optional — see below
)
```

**Always pass an explicit `_imq_message_deduplication_id`.** With none, the id
falls back to a hash of the message body — which includes the calling context.
For an `ir.cron` that is fatal: Odoo puts `lastcall` in the job's context, so the
hash differs at every tick and **deduplication can never fire**. The fallback is
only usable for two calls that are byte-identical.

**The window** is `_imq_deduplication_interval_s`, in seconds:

| Value | Meaning |
|---|---|
| omitted / `None` | inherit `imq.queue.deduplication_interval_s` (default **300 s**) |
| an integer | use it **for this enqueue only** |
| `0` | a zero-length window — nothing ever matches, so nothing is suppressed |
| negative | `UserError`; a negative window is a bug, not "never deduplicate" |

Pass it when your correctness depends on the window. The queue's value is shared
by *every* processor on that queue and editable from the Queues screen, so a guard
built on it can be widened or narrowed by someone with unrelated concerns — and
because a suppressed enqueue is the *absence* of a message, nothing would signal
that your guard had stopped working.

**SQS limitation**: AWS fixes the FIFO deduplication window at 5 minutes and offers
no per-message override. On an SQS queue the parameter is refused out loud (a
`warning` naming the queue and the ignored value) rather than silently dropped —
the message is still sent, but the requested window is **not** applied.

### Failure handling in FIFO groups

Within a FIFO queue, tasks sharing a `group` value execute strictly in order.
The worker only pulls the next pending task when the previous one in the same
group is in a non-blocking state: `done`, `terminated`, or `archived`.

**Consequence**: a task in state `failed` blocks every subsequent pending task
in its group indefinitely. Neither retry exhaustion nor time passing will
release the queue.

**Resolution**:
- **Retry** the failed task (`btn_retry_processing` / `retry_processing`) —
  on success the group resumes automatically. Supported on PostgreSQL queues
  and AWS SQS **standard** queues; SQS FIFO queues do not support retry.
- **Archive** the failed task (`archive`) — preferred when the task is
  unrecoverable. Archiving immediately releases subsequent pending tasks.
  Archiving is preferred over deletion so the failure history is preserved.

**SQS limitations**: `cancel` is PostgreSQL-only (SQS messages can't be
cancelled — only consumed or expired by visibility timeout). On SQS FIFO,
`retry` is also unavailable (the AWS-managed FIFO ordering forbids
re-injecting a stale message). `archive` works on every provider.

Archivable source states: `pending`, `failed`, `terminated`, `done`,
`cancelled`. In-flight states (`new`, `wip`, `retry`, `reset`) are rejected
to avoid racing the worker. Archiving a `pending` task is effectively a
silent cancel that also releases the FIFO group.

### Custom Visibility Timeout

```python
@processor_method('default', processor_visibility_timeout=300)
def long_running_task(self):
    """Task that needs 5 minutes to complete"""
    # Long processing...
```

### Message Naming (`_imq_message_name`)

Use `_imq_message_name` to give tasks a short, human-readable name that explains the intent. This name appears in the IMQ UI, logs, and `get_task_status()` responses.

**Convention**: Keep names short, start with an action verb, and include key identifiers.

```python
# Good — short, clear intent, key identifiers
_imq_message_name="Backup PostgreSQL DB 'my_db' from cluster 'prod-pg15'"
_imq_message_name="Deploy branch 'feature-x' on server 'dev-01'"
_imq_message_name="Enroll Host 'web-03.internal'"
_imq_message_name="Retry upload pg_dump 'my_db' to S3 bucket 'backups'"

# Bad — too generic, missing context
_imq_message_name="backup"
_imq_message_name="pg_backup::run() on web-03"
```

**How it works**: If `_imq_message_name` is not provided, IMQ falls back to the processor's docstring first line — formatted against the recordset, so `"""Rebuild report for {0.name}"""` renders the record's name — and then to a generated name like `module::function_name()`.

```python
record.process.run_async(
    record, data,
    _imq_message_name=f"Process order #{record.name}"
)
```

### Parent-Child Message Relationships

```python
# Inside a running task: fan out children that report progress to this message.
# `_imq_message_id` is how a task learns its own message id — it is placed in the
# context by the worker, and is absent when the code runs outside IMQ.
parent_msg_id = env.context.get('_imq_message_id')
for item in items:
    item.process_item.run_async(
        item,
        _imq_parent_message_id=parent_msg_id,
        _imq_target_children_count=len(items),
        _imq_message_name=f"Process item '{item.name}'"
    )
```

When a parent message has children, `get_task_status()` returns `children_summary` (per-state counters) and `children` (list of child statuses).

### Execution Stats (`_imq_stats_category`, `_imq_stats_target`)

Two optional reporting axes promoted to queryable columns on the message and
mirrored (stored + indexed) onto `imq.message_processing`, where the existing
`processing_time` measure lives (one row per attempt). They let you answer *"how
long does task X take?"* — aggregated by kind, filtered by target.

- **`_imq_stats_category`** — low cardinality, the *kind* of task. This is the
  aggregation axis (`read_group` / pivot rows). Keep it stable and generic
  (`"mpy_pg_backup"`, `"provision_app_server"`), **not** instance-specific.
- **`_imq_stats_target`** — free-form, conventional, *what* the task acted on
  (an app definition name, a host name…). This is the filter/breakdown axis.

```python
# run_async — tag both axes explicitly
record.process.run_async(
    record, data,
    _imq_stats_category="provision_app_server",
    _imq_stats_target=app_def_obj.name,
)
```

**Why the axes exist at all**: `processor_id` already tells one processor from
another, so it looks redundant. It stops being redundant as soon as an
application routes many different tasks through **one** generic processor — a
common shape for a host application that wraps IMQ in its own helper. Every
message then shares a single `processor_id`, and `stats_category` becomes the
only discriminator. If your integration layer does this, have it default
`_imq_stats_category` to the wrapped callable's name, and let an explicit
caller-supplied value win.

**Provider parity**: the values ride in the processor context, so they are set
identically for the PostgreSQL and AWS SQS providers (read back at receive time
by `store_message__pgsql` / `store_message__aws_sqs`). Untagged tasks leave the
columns empty — fall back to `processor_id` at query time.

**Querying**: group/aggregate on `imq.message_processing` — e.g.
`read_group([], ['processing_time:avg'], ['stats_category'])`, or use the
**Execution Stats** pivot view (rows: category → target; measure: avg
`processing_time`).

### Processing Notifications

Workers raise a toast at each step of a message's life. Emission is opt-in **per
processor** via five booleans on `imq.message_processor`
(`notify_message_processing_start`, `..._end`, `..._error`, `..._retry`,
`..._terminate`) — all off by default.

The workers only *raise* notifications; they never choose the recipients or
compose the body. Both are decided in one place — `imq.queue`
(`models/queue__odoo.py`) — so a change there covers every worker and every state.

**Who receives it** (`_resolve_notification_recipients`):

| Order | Candidate | Note |
|---|---|---|
| 1 | explicit `user_obj` argument | Always wins |
| 2 | `message.requesting_user_id` | Set by `_imq_requesting_user_id` at enqueue |
| 3 | `message.user_id` | Defaults to `env.user` at enqueue — names the launcher |
| 4 | IMQ admin group | Fallback: no message, or candidate inactive / share / system |

A candidate resolving to a system identity (`base.user_root`,
`inouk_message_queue.user_imq`) is rejected in favour of the admin broadcast —
notifying a daemon notifies no one.

`message_type='danger'` is special: the admin broadcast is added **on top of**
the requester, so failures keep operational visibility while routine
success/info traffic stays with whoever asked for it.

> **Escalated tasks must pass `_imq_requesting_user_id`.** A task running under a
> system identity (`sudo`, an ACL escalation user) without it falls through to
> step 3 and notifies the escalation identity itself. The fix belongs at the
> caller.

**What it says** (`_build_notification_body`): the message name on the first
line, and the worker's own text below it — the duration on success, the
exception class on failure; for an `IMQError`, the title *Finished with failures*
and the error's message, escaped and cut at 500 characters. Name a message well and the toast reads well:

```
Processing done without error
Create DB 'msa2' on cluster 'pgha-msa2'
Duration=0hours0min4s
[Open IMQ Message]
```

The body is rendered by the browser with OWL's `markup()`, so it is composed
through `markupsafe.Markup` — the message name is escaped and cannot inject HTML.

Slack and Teams have no notion of a target user and are unaffected by the
routing above.

Slack and Teams follow the same rule for the text: `send_notification()` takes a
`str` as text and a `markupsafe.Markup` as the markup the caller means. A `str` is
escaped for each channel: Slack's `&`, `<` and `>` (so a name cannot write
`<!channel>`; `*bold*` and `_italic_` keep their effect), HTML for Teams. A `Markup`
reaches the toast and Teams as HTML; for Slack its simple tags (`<b>`, `<i>`, `<code>`,
`<a>`, `<br/>`) are converted to Slack's formatting and the others are dropped. The message
name is text on every channel.

## Monitoring

### Message States

The ten states of `imq.message`, in `models/message.py`:

| State | Meaning |
|---|---|
| `new` | Created, not yet queued. May stay here indefinitely while a user fills it in — **excluded from queue depth** for that reason. |
| `pending` | Queued, waiting for a worker |
| `wip` | Currently being processed |
| `retry` | Failed but retryable; waiting for the next attempt |
| `done` | Successfully completed |
| `terminated` | The processing itself decided to stop — a deliberate, non-error end |
| `failed` | Permanently failed, no further automatic attempt |
| `archived` | Set aside by an operator. **On a FIFO queue this is what unblocks the group** — see [Failure handling in FIFO groups](#failure-handling-in-fifo-groups). |
| `reset` | Put back for a fresh attempt |
| `cancelled` | Cancelled before it ran |

**Queue depth** counts messages in `pending` or `retry` whose `planned_time` is null or
already past — that is, the backlog a worker could pick up right now.

### Viewing Messages
1. Navigate to **IMQ > Messages**
2. Filter by queue, state, or processor
3. Click on a message to see:
   - Processing history
   - Execution logs
   - Error details
   - Timing information

### Programmatic Status Check (`get_task_status`)

The `get_task_status()` model method provides a simple way to poll task status programmatically (e.g., from MCP agents or external scripts).

```python
# Single task
result = env['imq.message'].get_task_status([message_id])

# Multiple tasks
result = env['imq.message'].get_task_status([id1, id2, id3])
```

Returns a list of dicts:
```python
[
    {
        'id': 42,
        'name': 'Provision dev server...',
        'state': 'wip',
        'elapsed_seconds': 145,
        'hint': 'Executing. Poll again in 30 seconds. Typically ~120s (p95 260s, n=37). '
                'Sleep ~60s, then poll once.',
        # present when the task is tagged and has historical samples
        'expected': {'p50_seconds': 120, 'p95_seconds': 260, 'sample_count': 37},
        # ALWAYS present while pending/wip, even with no history
        'next_poll_seconds': 60,
        # present only when elapsed has passed the p95
        'overdue': True,
    }
]
```

| Key | Always? | Meaning |
|---|---|---|
| `id`, `name`, `state`, `elapsed_seconds`, `hint` | yes | Identity, current state, seconds since start, next-step guidance |
| `expected` | when tagged **and** sampled | `{p50_seconds, p95_seconds, sample_count}` from past runs sharing the same `stats_category` + `stats_target` |
| `next_poll_seconds` | while `pending`/`wip` | How long to sleep before polling again — present even with no history, so a caller never has to handle its absence |
| `overdue` | when past p95 | The task has exceeded its typical maximum and may be stuck |
| `children_summary`, `children` | when the message has children | Per-state counters, and the same shape recursively for each child |
| `outcome` | when `state` is `failed` | `finished_with_failures`: the task ran to the end and raised `IMQError`; what it did is in place and `failure_message` says what failed and what to do. `stopped`: another exception ended it where it stood |
| `failure_message` | when `outcome` is `finished_with_failures` | The message of the `IMQError` (cut at 2000 characters; the whole text is in the message's `result`) |

A message that ends in `IMQError` also raises a toast titled *Finished with failures* that shows the error's message
(escaped, cut at 500 characters); any other exception keeps the title *Processing failed* and shows its class only, never its message.
`imq.message` and `imq.message_processing` carry the outcome in `ended_with_failures` and `failure_message`.

**`expected` is the payoff of tagging.** A task with no `_imq_stats_category` /
`_imq_stats_target` gets no estimate and falls back to a fixed poll interval. See
[Execution Stats](#execution-stats-_imq_stats_category-_imq_stats_target).

**Hints by state:**
| State | Hint |
|-------|------|
| `pending` | Task queued. If still pending after 2min, IMQ worker may not be running. |
| `wip` | Executing. Poll again in 30 seconds. |
| `done` | Completed. Read the target record for results. |
| `failed` | Stopped by an error: read `imq.message_processing_log` (filter `message_id=<id>`) for details; or, when `outcome` is `finished_with_failures`, the task ran to the end (see `outcome` above). **If this task is in a FIFO queue group, subsequent pending tasks in the same group are blocked until this one is archived** — call `archive()` once you have captured the diagnostics. |
| `retry` | Will be retried automatically. |
| `terminated` | Manually terminated. |
| `cancelled` | Cancelled by user. |

While `pending` or `wip`, the hint is **extended in place** with the duration estimate and
the recommended sleep, so a caller that only reads `hint` still gets the guidance.

## Best Practices

1. **Use meaningful message names**: The first line of the docstring becomes the message name
   ```python
   @processor('default')
   def process_invoice(invoice):
       """Process invoice {invoice.name}"""
   ```

2. **IMQ Logger Propagation Pattern**:
   Methods decorated with `@processor` or `@processor_method` receive an IMQ logger when executed asynchronously. Use this pattern to ensure consistent logging:

   ```python
   import logging
   _logger = logging.getLogger(__name__)

   @processor('my_queue')
   def my_task(env, data, _imq_logger=None):
       """My task description."""
       _task_logger = _imq_logger or _logger

       _task_logger.info("Starting task...")

       # Propagate _imq_logger to dependent methods
       helper_function(data, _imq_logger=_imq_logger)

       _task_logger.info("Task completed")
       return result


   def helper_function(data, _imq_logger=None):
       """Helper that also supports IMQ logging."""
       _task_logger = _imq_logger or _logger

       _task_logger.debug("Helper processing...")
       # ... logic ...
   ```

   **Key rules:**
   - `_imq_logger=None` parameter always **last** (before kwargs)
   - `_task_logger = _imq_logger or _logger` at **method start**
   - Use `_task_logger` throughout your code
   - Pass `_imq_logger=_imq_logger` to dependent methods
   - Each dependent method implements the same pattern

   **Benefits:**
   - **Async execution**: All logs go to the IMQ task journal
   - **Sync execution**: Each method uses its own `_logger`
   - **Traceability**: Centralized logs for debugging

3. **Handle retries appropriately**:
   - Use `IMQError` for permanent failures
   - Use `IMQRetryableError` for transient issues
   - Set reasonable retry delays

4. **Monitor queue depth**: Set up alerts for queue backlogs

5. **Use FIFO queues** when message ordering matters

## Architecture

### Message Flow
1. Task decorated with `@processor` or `@processor_method`
2. `.run_async()` serializes parameters and sends to queue
3. Worker polls queue and retrieves message
4. Message stored in database with processing record
5. Task executed in isolated transaction
6. Results and logs captured and stored
7. Message marked as done/failed/retry

### Key Models
- `imq.queue`: Queue configuration
- `imq.message`: Message records
- `imq.message_processor`: Task definitions
- `imq.message_processing`: Processing history
- `imq.message_processing_log`: Execution logs

## Troubleshooting

### Messages not processing
1. Check worker cron job is active
2. Verify queue is active
3. Check for errors in worker logs

### High retry rates
1. Review error messages in processing logs
2. Check external service availability
3. Adjust retry delays if needed

### Performance issues
1. Add more workers
2. Increase visibility timeout for long tasks
3. Use multiple queues to separate workloads

## Worker Command (`imq-worker`)

The IMQ Workers v3 system provides a standalone worker command that can process messages independently of Odoo's cron system.

### Basic Usage

```bash
# Process messages from default queue
<odoo-launcher> imq-worker --database $PGDATABASE --queues default

# Process with queue pattern matching
<odoo-launcher> imq-worker --database $PGDATABASE --queues "mpy.*" --max-messages 100

# Process with memory limit and observability
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --max-rss-memory 1024M --observability-port 8080
```

**Note**: Use `--database $PGDATABASE` to automatically use the database name from your environment variables.

### Message Targeting

The `--message` parameter allows you to process a specific message by ID or MessageId. This is particularly useful for debugging, testing, or processing stuck messages:

```bash
# Process specific message by numeric ID
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --message 49737

# Process specific message by MessageId (UUID)
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --message "8f3ec366-68c8-4945-87cc-aaf2cad5dd0f"
```

#### Message Targeting Features

- **Flexible Input**: Accepts both numeric IDs and UUID MessageIds
- **State Validation**: Only processes messages in `pending` or `retry` state
- **Queue Requirement**: The queue parameter is still required for security
- **Elegant Implementation**: Uses existing polling logic with optional message filtering
- **Debug Support**: Combine with `--log-level DEBUG` to see SQL execution details

#### Message Targeting Examples

```bash
# Debug specific message processing
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --message 49737 --max-messages 1 --log-level DEBUG

# Process message and exit immediately  
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --message 49737 --max-messages 1 --worker-name "debug-worker"

# Process message with observability for monitoring
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --message 49737 --observability-port 8080
```

### Command Options

```bash
# Global
--database, -d DATABASE    # Database name to connect to (default: $PGDATABASE)

# Required arguments
--queues, -q PATTERN       # Queue name, glob, or regex pattern (e.g.,
                           #   default, "mpy.*", "(default|pack8s)")
--queue PATTERN            # [DEPRECATED] Alias for --queues

# Processing limits
--max-messages N           # Exit after processing N messages (0=unlimited)
--max-rss-memory SIZE      # Exit when RSS memory exceeds limit (e.g., 1024M)
--max-thread-delta N       # Exit when (os_threads - baseline) > N (0=disabled)
--thread-warn-percent P    # Log at INFO when delta >= P% of max-thread-delta (default: 50)
--status-summary-interval-s S  # Periodic status summary interval in seconds (default: 300, 0=off)

# Message targeting
--message, -m ID           # Process specific message by ID or MessageId

# Worker configuration  
--worker-name, -w NAME     # Worker identifier for logging
--log-level LEVEL          # Logging level: DEBUG, INFO, WARNING, ERROR, CRITICAL

# Observability
--observability-port PORT  # Port for liveness probe and metrics (0=disabled)
--metrics-path PATH        # HTTP path for Prometheus metrics (default: /metrics)
--queue-depth-caching-period-s SECONDS  # Queue depth metrics caching period (default: 30)
--metrics-export-mode MODE # network (default) | textfile — see Systemd Deployments
--textfile-dir DIR         # Where textfile mode writes .prom files
                           #   (default: /var/lib/node_exporter/textfile)

# Cache freshness
--signaling-check-period-s S  # How often the worker checks for registry/cache
                           #   invalidation from other processes (default: 5)
```

> ℹ **`--queues` vs `--queue`.** For `imq-worker`, `--queue` is a deprecated alias that
> emits a stderr warning — write `--queues`. **`imq-test` is the opposite**: there the flag
> really is `--queue` (singular) and there is no `--queues`. The two tools disagree; check
> which one you are invoking.

### Known Quirk: Exit Code is Always 0

When `imq-worker` rejects bad CLI arguments (missing `--queues`, mutually exclusive flags, unknown queue pattern, etc.), it prints a clear error to **stderr** but the shell exit code is **always `0`**.

This is an upstream Odoo behavior: [`odoo/cli/command.py`](https://github.com/odoo/odoo/blob/18.0/odoo/cli/command.py) invokes `o.run(args)` without `sys.exit()`, so any `return N` from a `Command.run()` subclass is silently discarded. It affects every `odoo.cli.Command` (not just IMQ — also `odoo shell`, `odoo populate`, etc.).

**Impact**:
- Pipelines, CI jobs, and supervisors (systemd, Kubernetes liveness probes) that check `$?` cannot detect argument errors. The worker process exits cleanly with code 0 even when it never started.
- Successful runs and signal-triggered shutdowns (SIGTERM from a supervisor) are indistinguishable from misconfiguration at the exit-code level.

**Detection strategies** (since exit codes don't work):
- Parse stderr for `Error:` / `Warning:` patterns
- Check `--logfile=` output for the expected `Starting IMQ worker` line
- Use `/healthz` endpoint when `--observability-port` is set

The same quirk applies to `imq-test` and `imq-ctl`.

## Worker Thread Consumption and Management

### Background

Long-lived IMQ workers can hit `RuntimeError: can't start new thread`, which kills the entire worker process — not just the failing task. This happens when threads accumulate over time and exhaust the OS per-user thread limit (`RLIMIT_NPROC`). Any task type that creates threads without releasing them cleanly is a potential source: third-party libraries managing connection pools, background I/O threads, or native extensions. In Muppy, Fabric/paramiko SSH connections are a known example — any unclosed SSH connection leaves behind 2–4 threads (Transport, Packetizer, Channel) per task.

This section describes IMQ's built-in thread monitoring and self-recycling feature that **contains** the issue: it detects accumulation, exposes it via metrics and logs, and recycles the worker cleanly before exhaustion occurs. It is a safety net — fixing the thread sources themselves is a separate workstream.

### How It Works

The worker measures OS thread count (`psutil.num_threads()`) at two points:

- **Baseline**: captured once at startup, after the observability server starts
- **Post-task**: after each task completes (`processed` or `failed`, not empty-poll)

The metric is **`thread_delta = os_threads - baseline_os_threads`**. A delta of 20 means the worker has accumulated 20 threads it didn't have at startup — it directly measures the leak regardless of environment.

Two independent detection signals work in parallel:

| Signal | Trigger | Action | Purpose |
|---|---|---|---|
| **Per-task leak** | `os_threads` grew since the previous task | WARNING + status summary | Identify which queue/task is leaking |
| **Cumulative delta** | `delta > --max-thread-delta` | Worker exits cleanly | Recycle before thread exhaustion |

The worker always finishes its current task before exiting. An external supervisor (K8s Deployment, systemd `Restart=always`) restarts it with a fresh thread baseline.

### CLI Flags

```bash
--max-thread-delta N          # Exit after task when (os_threads - baseline) > N.
                              # Requires supervisor restart. 0 = disabled (default).

--thread-warn-percent P       # Log post-task sample at INFO when delta >= P% of
                              # max-thread-delta. Below threshold: DEBUG. Default: 50.
                              # Ignored if --max-thread-delta=0.

--status-summary-interval-s S # Periodic status summary every S seconds (wall-clock).
                              # 0 = disable periodic. Shutdown + leak summaries always fire.
                              # Default: 300.
```

### Observability

#### Prometheus Metrics

| Metric | Description |
|---|---|
| `imq_worker_os_thread_count` | OS threads — source of truth (`psutil.num_threads()`) |
| `imq_worker_thread_delta` | `os_thread_count - baseline` — pivot metric for leak detection |
| `imq_worker_baseline_os_thread_count` | Baseline captured at startup |
| `imq_worker_thread_count` | Python threads (`threading.active_count()`) |
| `imq_worker_fd_count` | Open file descriptors |
| `imq_worker_fd_delta` | `fd_count - baseline_fds` |
| `imq_worker_max_thread_delta` | Configured `--max-thread-delta` (0 = disabled) |

Alert rule example:

```yaml
alert: IMQWorkerThreadLeak
expr: imq_worker_thread_delta > 40
for: 5m
annotations:
  summary: "IMQ worker {{ $labels.worker_name }} accumulating threads (delta={{ $value }})"
```

#### `/status` Endpoint — `threads` Block

```json
"threads": {
  "enabled": true,
  "python_threads": 3,
  "os_threads": 12,
  "thread_delta": 9,
  "baseline_os_threads": 3,
  "fds": 47,
  "fd_delta": 29,
  "baseline_fds": 18,
  "max_thread_delta": 20,
  "warn_threshold_delta": 10
}
```

#### Log Messages

**Post-task, no leak** — `DEBUG` by default, `INFO` when `delta >= warn_threshold_delta`:
```
Post-task threads: os=12 (delta=9) py=3 fds=47 (fd_delta=29) queue=muppy
```

**Per-task leak detected** — `WARNING` + full status summary:
```
Thread leak detected on last task: queue=muppy leaked=+3 (os_threads 9 -> 12, cumulative delta=9, fd_delta=29)
```

**Cumulative delta exceeded** — `WARNING` before exit:
```
Thread delta limit exceeded: os_threads=83 baseline=3 delta=+80 (max_delta=+80), exiting for recycling
```

**Periodic status summary** (every `--status-summary-interval-s` seconds and at shutdown):
```
=== Worker Status Summary ===
Threads:                os=12 (delta=+9)  py=3
FDs:                    47 (delta=+29)
System Thread Ceiling:  os_max=62498 (worker uses 0.02%)
User Thread Usage:      total=234 procs=8 (nproc_soft=31249, 0.75%)
Thread Delta Limit:     9/20 (45%)
```

### Calibration

#### Check `RLIMIT_NPROC` in Your Environment

`RLIMIT_NPROC` is **per-user and shared** across all processes of the `muppy` user (all workers + `mpy-srv` + active Fabric tasks). Verifying the real limit is the first step.

```bash
# Ubuntu host — quick check in your shell (may differ from the worker
# if systemd overrides the limit):
ulimit -u

# Ubuntu host, worker under systemd — what the unit actually enforces:
systemctl show imq-worker@<instance>.service \
    --property=LimitNPROC,LimitNPROCSoft

# Most reliable — active limit for the running process:
cat /proc/$(pgrep -f 'imq-worker')/limits | grep "Max processes"

# Ubuntu pod in K8s:
kubectl exec <pod> -- sh -c 'cat /proc/1/limits | grep "Max processes"'
```

The worker also logs the limit at startup:
```
System thread limits: os_max=62498, user_nproc=31249/31249
```

If `ulimit -u` and `/proc/<pid>/limits` diverge, `/proc/<pid>/limits` is authoritative.

#### Formula

```
max_thread_delta ≈ (RLIMIT_NPROC - cluster_baseline_threads) / (replicas × safety_factor)

  cluster_baseline_threads ≈ sum of startup threads for all user processes
  safety_factor = 3–4  (margin for simultaneous peaks + restart gap)
```

Reference table for **8 workers**:

| `RLIMIT_NPROC` | `--max-thread-delta` (recommended) |
|---|---|
| 4 096 | 80–120 |
| 8 192 | 200–300 |
| 16 384 | 400–500 |
| 65 536+ | `p95(thread_delta) × 2`, minimum 50 |

#### Activation Procedure

1. **Deploy with `--max-thread-delta=0`** (monitoring only): metrics and logs are active, no recycling.
2. **Observe 7–14 days**: collect `p95` and `max` of `imq_worker_thread_delta` per worker in Prometheus/Grafana.
3. **Activate recycling**: set `--max-thread-delta = max(p95 × 2, 50)`, capped by the formula above.
4. **Monitor recycling frequency** via WARNING logs `Thread delta limit exceeded, exiting for recycling`:
   - **< 2 recycles/h/worker** → acceptable containment
   - **> 5 recycles/h/worker** → investigate the leaking tasks via per-task WARNING logs (`queue=` field)
   - **Never triggered in 7 days** → threshold is too high, halve it

**Starting point without data** (8 workers, `RLIMIT_NPROC` unknown): `--max-thread-delta 80`.

### Orchestrator Configuration

The self-recycling pattern requires a supervisor to restart the worker after exit.

**Kubernetes** — `Deployment` with `restartPolicy: Always` (default). Set `resources.limits.pids` to control the thread budget at the cgroup level:

```yaml
spec:
  template:
    spec:
      containers:
      - name: imq-worker
        args:
        - imq-worker
        - --queues=muppy
        - --max-thread-delta=80
        - --observability-port=9000
        resources:
          limits:
            pids: 512        # cgroup pids controller — effective RLIMIT_NPROC in the container
```

**systemd**:

```ini
[Service]
Restart=always
RestartSec=5s
LimitNPROC=2048
ExecStart=<odoo-launcher> imq-worker --queues muppy --max-thread-delta 80 --observability-port 9000
```

### Troubleshooting

**Worker exits immediately: "No active queues found matching pattern: 'muppy'"**
The queue name has literal quotes. In Kubernetes YAML args, the shell does not strip them. Use `--queues=muppy`, not `--queues='muppy'`.

**Frequent per-task WARNING "Thread leak detected"**
One or more task types are not closing their Fabric/SSH connections. Check the `queue=` field in the warning to identify the processor. Inspect `finally` blocks in Fabric tasks for unclosed connections.

**Worker recycles too often (> 5/h)**
`--max-thread-delta` is too low, or the leak is severe. Check `p95(thread_delta)` in Prometheus. If the delta keeps growing session to session without bound, the leak needs fixing — raise the threshold temporarily while investigating.

**Worker never recycles despite WARNING logs**
`--max-thread-delta=0` (disabled) or the configured value is never reached. Check the `imq_worker_max_thread_delta` gauge (0 = disabled) and `imq_worker_thread_delta` trend.

---

## Advanced Observability

IMQ Workers v3 provides comprehensive observability features designed for modern container environments and operations teams. When you enable observability with `--observability-port`, the worker exposes multiple HTTP endpoints for health checking, monitoring, and debugging.

### Quick Start

```bash
# Start worker with observability on port 8080
<odoo-launcher> imq-worker --database $PGDATABASE --queues default \
  --observability-port 8080 --worker-name "production-worker"
```

This enables all observability endpoints:
- **Health Check**: http://localhost:8080/healthz
- **Readiness Probe**: http://localhost:8080/readyz  
- **Detailed Status**: http://localhost:8080/status
- **Liveness Probe**: http://localhost:8080/livez
- **Prometheus Metrics**: http://localhost:8080/metrics

### Health Check Endpoint (`/healthz`)

Provides comprehensive health assessment suitable for monitoring systems and alerting.

```bash
curl http://localhost:8080/healthz
```

**Response Format:**
```json
{
  "apiVersion": "imq/v1",
  "kind": "WorkerHealth",
  "metadata": {
    "worker_name": "production-worker",
    "timestamp": "2025-07-19T15:30:45Z",
    "database": "production_db"
  },
  "status": {
    "status": "healthy",
    "checks": {
      "database": "ok",
      "memory_usage": "ok", 
      "queue_connection": "ok",
      "message_processing": "ok"
    },
    "uptime": "2h15m30s",
    "last_activity": "2025-07-19T15:29:12Z"
  }
}
```

**Health Status Values:**
- `healthy`: All systems operating normally
- `degraded`: Minor issues detected (high memory usage, slow processing)  
- `unhealthy`: Critical issues requiring attention

**Individual Check Status:**
- **database**: `ok` | `error: <details>`
- **memory_usage**: `ok` | `warning` | `critical`
- **queue_connection**: `ok` | `no_queues` | `error`
- **message_processing**: `ok` | `slow` | `stuck` | `starting`

**HTTP Status Codes:**
- `200`: Healthy or degraded
- `503`: Unhealthy

### Readiness Probe Endpoint (`/readyz`)

Indicates whether the worker is ready to process messages. Perfect for Kubernetes readiness probes.

```bash
curl http://localhost:8080/readyz
```

**Response Format:**
```json
{
  "apiVersion": "imq/v1",
  "kind": "WorkerReadiness", 
  "metadata": {
    "worker_name": "production-worker",
    "timestamp": "2025-07-19T15:30:45Z",
    "database": "production_db"
  },
  "status": {
    "ready": true,
    "reason": "ready",
    "queue_status": {
      "connected": true,
      "queues_found": 3,
      "last_poll": "2025-07-19T15:30:45Z"
    }
  }
}
```

**Readiness Reasons:**
- `ready`: Worker can accept new messages
- `starting`: Worker still initializing (first 30 seconds)
- `shutting_down`: Graceful shutdown in progress
- `overloaded`: Memory limit exceeded

**HTTP Status Codes:**
- `200`: Ready to process messages
- `503`: Not ready

### Detailed Status Endpoint (`/status`)

Comprehensive runtime information for operations teams and debugging.

```bash
curl http://localhost:8080/status
```

**Response Format:**
```json
{
  "apiVersion": "imq/v1",
  "kind": "WorkerStatus",
  "metadata": {
    "worker_name": "production-worker", 
    "timestamp": "2025-07-19T15:30:45Z",
    "database": "production_db"
  },
  "status": {
    "worker": {
      "name": "production-worker",
      "version": "v3.0.0",
      "uptime": "2h15m30s",
      "pid": 12345,
      "started_at": "2025-07-19T13:15:15Z"
    },
    "configuration": {
      "queue_pattern": "production.*",
      "max_messages": 1000,
      "max_rss_memory": "512M",
      "database": "production_db"
    },
    "runtime": {
      "messages_processed": 247,
      "current_memory_mb": 245.6,
      "memory_usage_percent": 47.9,
      "processing_rate_per_minute": 12.3,
      "average_processing_time": "2.1s",
      "last_message_at": "2025-07-19T15:29:12Z"
    },
    "queues": [
      {
        "name": "production-orders",
        "depth": 45,
        "processed": 150,
        "failed": 2,
        "avg_duration": "1.8s"
      }
    ],
    "limits": {
      "message_limit_reached": false,
      "memory_limit_reached": false, 
      "shutdown_requested": false
    }
  }
}
```

**Always returns `200` status code**

#### Queue Depth in Status Response

The `queues[].depth` field shows the **real-time backlog** of processable messages per queue:

**Definition**: Messages where:
- `state` is in (`'pending'`, `'retry'`) 
- AND (`planned_time` IS NULL OR `planned_time` <= NOW() AT TIME ZONE 'UTC')

**Operational Significance**:
- **depth = 0**: Queue is current, no backlog
- **depth > 0**: Messages waiting for processing
- **Trending up**: Potential capacity/performance issues
- **High sustained depth**: Scaling trigger

**Example Response with Queue Depth**:
```json
{
  "status": {
    "queues": [
      {
        "name": "high-priority",
        "depth": 12,
        "processed": 1250,
        "failed": 3,
        "avg_duration": "0.8s"
      },
      {
        "name": "background-tasks",
        "depth": 0,
        "processed": 97,
        "failed": 0,
        "avg_duration": "2.1s"
      }
    ]
  }
}
```

### Liveness Probe Endpoint (`/livez`)

Simple endpoint for basic liveness checking. Returns `OK` if worker process has been operational (polling queues, processing messages, or performing normal worker operations) within 5 minutes. This indicates the worker process is alive and functioning, regardless of message availability.

```bash
curl http://localhost:8080/livez
# Response: OK (HTTP 200) or "No recent activity" (HTTP 503)
```

**Activity is updated when the worker:**
- Successfully processes a message
- Polls queues (even when empty)
- Performs periodic metrics updates  
- Executes normal operational tasks

### Prometheus Metrics Endpoint (`/metrics`)

Exports comprehensive metrics in Prometheus format for monitoring and alerting.

```bash
curl http://localhost:8080/metrics
```

**Key Metrics Available:**

**Worker Lifecycle:**
- `imq_worker_uptime_seconds` - Worker uptime
- `imq_worker_wait_time_seconds` - Time spent waiting for messages
- `imq_worker_wait_time_percent` - Percentage of time waiting

**Message Processing:**
- `imq_worker_messages_processed_total` - Total messages processed
- `imq_worker_messages_failed_total` - Total messages failed  
- `imq_worker_message_duration_seconds` - Processing duration histogram

**Memory Usage:**
- `imq_worker_rss_memory_bytes` - Current RSS memory usage
- `imq_worker_max_rss_memory_bytes` - Configured memory limit

**Per-Queue Metrics:**
- `imq_worker_queue_messages_processed_total{queue="default"}` - Messages per queue
- `imq_worker_queue_messages_failed_total{queue="default"}` - Failures per queue
- `imq_worker_queue_message_duration_seconds{queue="default"}` - Duration per queue
- `imq_worker_queue_depth{queue="default"}` - Current queue depth per queue

**Queue Depth Metrics:**
- `imq_worker_queue_depth{queue="default"}` - Current processable message count per queue

**Queue Depth Definition**: Messages where `state ∈ ('pending','retry')` AND `(planned_time IS NULL OR planned_time <= NOW() AT TIME ZONE 'UTC')`

**Note**: Queue depth metrics are cached and updated every 30 seconds by default (configurable via `--queue-depth-caching-period-s`).

### Error Handling

All endpoints provide structured error responses:

```bash
# Invalid endpoint
curl http://localhost:8080/invalid
```

```json
{
  "error": "Not Found",
  "available_endpoints": ["/livez", "/healthz", "/readyz", "/status", "/metrics"]
}
```

**Server errors return 500 with details:**
```json
{
  "error": "Internal server error",
  "details": "Specific error message"
}
```

### Kubernetes Integration

Perfect for Kubernetes deployments with standard probe configuration:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: imq-worker
spec:
  template:
    spec:
      containers:
      - name: worker
        image: myapp:latest
        command: ["<odoo-launcher>"]
        args:
          - "imq-worker"
          - "--database=$(DATABASE_NAME)"
          - "--queues=production.*"
          - "--max-messages=1000"
          - "--max-rss-memory=512M"
          - "--observability-port=8080"
        
        # Health checks
        livenessProbe:
          httpGet:
            path: /healthz
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 30
          timeoutSeconds: 5
          failureThreshold: 3
        
        readinessProbe:
          httpGet:
            path: /readyz
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 5
          timeoutSeconds: 3
          failureThreshold: 2
        
        # Resource limits
        resources:
          limits:
            memory: "768Mi"  # Higher than --max-rss-memory
          requests:
            memory: "256Mi"
            cpu: "250m"
```

#### Horizontal Pod Autoscaler (HPA)

Scale workers automatically based on queue depth using the new queue depth metrics:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: imq-worker-hpa
  namespace: default
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: imq-worker
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Pods
    pods:
      metric:
        name: imq_worker_queue_depth
      target:
        type: AverageValue
        averageValue: 20  # Scale when avg queue depth > 20 per pod
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60   # Quick scale-up for queue backlogs
      policies:
      - type: Percent
        value: 100  # Double pods when scaling up
        periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300  # Conservative scale-down
      policies:
      - type: Percent
        value: 50   # Reduce by half when scaling down
        periodSeconds: 60
```

**HPA Configuration Notes:**
- **Target Metric**: `imq_worker_queue_depth` - Uses our new queue depth metric
- **Scaling Trigger**: When average queue depth > 20 messages per pod
- **Aggressive Scale-Up**: Quick response to queue backlogs (100% increase)
- **Conservative Scale-Down**: Prevents thrashing (50% decrease, 5min stabilization)
- **Min/Max Replicas**: Always maintain 2 pods, scale up to 10 maximum

### Monitoring Setup

#### Prometheus ServiceMonitor

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: imq-worker-metrics
spec:
  selector:
    matchLabels:
      app: imq-worker
  endpoints:
  - port: observability
    path: /metrics
    interval: 30s
    scrapeTimeout: 10s
```

#### Grafana Dashboard Queries

```promql
# Worker uptime
imq_worker_uptime_seconds

# Messages processed per second
rate(imq_worker_messages_processed_total[5m])

# Average processing time
rate(imq_worker_message_duration_seconds_sum[5m]) / 
rate(imq_worker_message_duration_seconds_count[5m])

# Error rate percentage
rate(imq_worker_messages_failed_total[5m]) / 
rate(imq_worker_messages_processed_total[5m]) * 100

# Memory usage percentage
imq_worker_rss_memory_bytes / imq_worker_max_rss_memory_bytes * 100

# Wait time percentage (worker efficiency)
imq_worker_wait_time_percent

# Queue depth by queue name
imq_worker_queue_depth

# Total queue depth across all queues
sum(imq_worker_queue_depth)

# Queue depth trend (5-minute rate)
increase(imq_worker_queue_depth[5m])

# Queue utilization ratio (depth vs processing capacity)
imq_worker_queue_depth / (rate(imq_worker_messages_processed_total[5m]) * 300)
```

#### Alerting Rules

```yaml
groups:
- name: imq-worker
  rules:
  - alert: IMQWorkerDown
    expr: up{job="imq-worker"} == 0
    for: 1m
    labels:
      severity: critical
    annotations:
      summary: "IMQ Worker is down"
      
  - alert: IMQWorkerUnhealthy
    expr: probe_success{job="imq-worker-health"} == 0
    for: 2m
    labels:
      severity: warning
    annotations:
      summary: "IMQ Worker health check failing"
      
  - alert: IMQWorkerHighErrorRate  
    expr: rate(imq_worker_messages_failed_total[5m]) / rate(imq_worker_messages_processed_total[5m]) > 0.1
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "IMQ Worker error rate above 10%"
      
  - alert: IMQWorkerHighMemoryUsage
    expr: (imq_worker_rss_memory_bytes / imq_worker_max_rss_memory_bytes) > 0.9
    for: 2m
    labels:
      severity: warning
    annotations:
      summary: "IMQ Worker memory usage above 90%"
      
  - alert: IMQQueueDepthHigh
    expr: imq_worker_queue_depth > 100
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "IMQ Queue depth high: {{ $labels.queue }}"
      description: "Queue {{ $labels.queue }} has {{ $value }} pending messages"
      
  - alert: IMQQueueDepthCritical
    expr: imq_worker_queue_depth > 1000
    for: 2m
    labels:
      severity: critical
    annotations:
      summary: "IMQ Queue depth critical: {{ $labels.queue }}"
      description: "Queue {{ $labels.queue }} has {{ $value }} pending messages - immediate attention required"
      
  - alert: IMQQueueDepthTrending
    expr: increase(imq_worker_queue_depth[10m]) > 50
    for: 3m
    labels:
      severity: warning
    annotations:
      summary: "IMQ Queue depth rapidly increasing"
      description: "Queue {{ $labels.queue }} depth increased by {{ $value }} messages in 10 minutes"
```

### Operational Workflows

#### Health Check Script

```bash
#!/bin/bash
# health_check.sh - Simple health monitoring script

WORKER_URL="http://localhost:8080"
ENDPOINTS=("healthz" "readyz" "status")

for endpoint in "${ENDPOINTS[@]}"; do
  response=$(curl -s -w "%{http_code}" "${WORKER_URL}/${endpoint}")
  http_code="${response: -3}"
  
  if [[ "$http_code" =~ ^2[0-9]{2}$ ]]; then
    echo "✅ /$endpoint: OK ($http_code)"
  else
    echo "❌ /$endpoint: FAILED ($http_code)"
    exit 1
  fi
done

echo "🎉 All health checks passed!"
```

#### Status Monitoring

```bash
#!/bin/bash
# monitor_worker.sh - Real-time worker monitoring

watch -n 5 "
echo 'IMQ Worker Status:'
curl -s http://localhost:8080/status | jq '
  .status.runtime | 
  \"Messages: \(.messages_processed) | Rate: \(.processing_rate_per_minute)/min | Memory: \(.current_memory_mb)MB | Avg: \(.average_processing_time)\"
'
"
```

#### Load Testing with Observability

```bash
#!/bin/bash
# load_test.sh - Load test with monitoring

# Start monitoring in background
./monitor_worker.sh &
MONITOR_PID=$!

# Create load test messages
<odoo-launcher> imq-test --database $PGDATABASE --simple \
  --queue production --count 1000 --delay 0.1

# Monitor processing
echo "Monitoring worker performance..."
while true; do
  pending=$(curl -s http://localhost:8080/status | jq '.status.runtime.messages_processed')
  if [ "$pending" -ge 1000 ]; then
    break
  fi
  sleep 5
done

# Stop monitoring
kill $MONITOR_PID

echo "Load test completed!"
curl -s http://localhost:8080/status | jq '.status.runtime'
```

### Best Practices

1. **Always enable observability** in production environments
2. **Use readiness probes** for Kubernetes deployments
3. **Monitor error rates** and set up alerting for > 5% failure rates
4. **Track memory usage** trends to optimize resource allocation
5. **Set up dashboards** for queue depth, processing rates, and worker health
6. **Use /status endpoint** for debugging performance issues
7. **Monitor wait time percentage** to optimize worker scaling

### Troubleshooting

#### Worker Not Responding to Health Checks

```bash
# Check if observability port is accessible
nc -zv localhost 8080

# Check worker logs for startup errors
docker logs <worker-container>

# Verify worker is still running
ps aux | grep imq-worker
```

#### High Memory Usage Alerts

```bash
# Get detailed memory information
curl -s http://localhost:8080/status | jq '.status.runtime.current_memory_mb'

# Check memory limit configuration
curl -s http://localhost:8080/status | jq '.status.configuration.max_rss_memory'

# Monitor memory trend
for i in {1..10}; do
  echo "$(date): $(curl -s http://localhost:8080/status | jq '.status.runtime.current_memory_mb')MB"
  sleep 30
done
```

#### Processing Slowdown Investigation

```bash
# Check processing rate and average time
curl -s http://localhost:8080/status | jq '.status.runtime | {rate: .processing_rate_per_minute, avg_time: .average_processing_time}'

# Check queue-specific performance  
curl -s http://localhost:8080/status | jq '.status.queues[]'

# Check last activity time
curl -s http://localhost:8080/status | jq '.status.runtime.last_message_at'
```

## Systemd Deployments

When running multiple IMQ workers as systemd units, each worker would normally expose metrics on a separate port, requiring multiple Prometheus scrape targets. The **textfile export mode** solves this by writing metrics to files consumed by `node_exporter` — no HTTP ports needed, single Prometheus target.

### Textfile Collector Mode (Recommended for systemd)

```bash
# Each worker writes to /var/lib/node_exporter/textfile/imq_<worker_name>.prom
<odoo-launcher> imq-worker --database $PGDATABASE --queues=default \
  --worker-name=imq-default \
  --metrics-export-mode=textfile \
  --textfile-dir=/var/lib/node_exporter/textfile
```

`node_exporter` collects all `.prom` files automatically — Prometheus scrapes a single `node_exporter` endpoint regardless of the number of IMQ workers.

**Requirements**: `node_exporter` installed with `--collector.textfile.directory=/var/lib/node_exporter/textfile`.

### Setup: Textfile Collector Directory

The textfile directory must exist and be writable by the IMQ worker process before starting workers in textfile mode.

The directory must be readable by `node_exporter` and writable by the IMQ worker user — two different users. The simplest setup uses the sticky bit (same pattern as `/tmp`): any user can write files, but cannot delete files owned by others.

```bash
# Create the textfile directory with sticky-world-writable permissions
sudo mkdir -p /var/lib/node_exporter/textfile
sudo chmod 1777 /var/lib/node_exporter/textfile
```

Alternatively, use a shared group if you prefer stricter permissions:

```bash
sudo mkdir -p /var/lib/node_exporter/textfile
sudo chown node_exporter:node_exporter /var/lib/node_exporter/textfile
sudo chmod 775 /var/lib/node_exporter/textfile   # group can write
sudo usermod -aG node_exporter odoo              # add IMQ worker user to group
```

Ensure `node_exporter` is started with the textfile collector enabled:

```bash
# /etc/systemd/system/node_exporter.service (excerpt)
ExecStart=/usr/local/bin/node_exporter \
    --collector.textfile.directory=/var/lib/node_exporter/textfile
```

### Systemd Unit Example

```ini
[Unit]
Description=IMQ Worker - default queue
After=network.target

[Service]
User=odoo
WorkingDirectory=/opt/your-project
ExecStart=<odoo-launcher> imq-worker \
    --queues=default \
    --worker-name=imq-default \
    --metrics-export-mode=textfile \
    --textfile-dir=/var/lib/node_exporter/textfile
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

### Metrics Export Modes

| Mode | Flag | Use case |
|------|------|----------|
| `network` (default) | `--observability-port=PORT` | Kubernetes, single worker, direct Prometheus scraping |
| `textfile` | `--metrics-export-mode=textfile` | systemd multi-worker deployments with `node_exporter` |

**Cleanup on shutdown**: In textfile mode, the worker removes its `.prom` file on clean exit so stale metrics do not persist after the service stops. Metrics are written at the same cadence as internal metric updates (every 10 messages or 50 empty polls).

---

## Kubernetes Deployment (Beta)

> ⚠️ **Beta Warning**: The Kubernetes deployment examples and configurations are currently in **beta**. While they follow best practices and have been tested, they may require adjustments for your specific production environment. Please thoroughly test in non-production environments first.

### Overview

IMQ Workers v3 are designed to run natively in Kubernetes environments, providing:
- Horizontal scaling with HPA (Horizontal Pod Autoscaler)
- Native health checks and observability
- Prometheus metrics integration
- Graceful shutdown handling
- Resource management and limits

### Deployment Examples

We provide comprehensive Kubernetes manifests in the [`k8s/examples/`](k8s/examples/) directory:

- **[Basic Deployment](k8s/examples/deployment-basic.yaml)**: Simple 2-replica deployment for getting started
- **[Production Deployment](k8s/examples/deployment-production.yaml)**: Full production setup with autoscaling, monitoring, and security
- **[Multi-Queue Deployment](k8s/examples/deployment-multiqueue.yaml)**: Separate worker pools for different queue priorities
- **[Jobs & CronJobs](k8s/examples/job-examples.yaml)**: One-time and scheduled batch processing

### Quick Start

```bash
# Create namespace
kubectl create namespace muppy-workers

# Create secrets (edit the template first!)
kubectl apply -f k8s/examples/secrets-template.yaml

# Deploy basic workers
kubectl apply -f k8s/examples/deployment-basic.yaml

# Check deployment
kubectl get pods -n muppy-workers
kubectl logs -l app=imq-worker -n muppy-workers
```

### Monitoring Integration

Deploy Prometheus ServiceMonitor for automatic metrics discovery:

```bash
kubectl apply -f k8s/examples/servicemonitor.yaml
```

Available metrics endpoints:
- `/metrics` - Prometheus metrics
- `/livez` - Liveness probe
- `/readyz` - Readiness probe  
- `/statusz` - Detailed worker status

### Key Features

1. **Container-native design**: No dependency on cron, runs as long-lived processes
2. **Observability built-in**: Prometheus metrics, structured logging, health endpoints
3. **Resource aware**: Memory and CPU limits with graceful shutdown
4. **Queue flexibility**: Process multiple queues with regex patterns
5. **Security**: Non-root user, dropped capabilities, security contexts

### Documentation

For complete Kubernetes deployment documentation, see:
- 📚 **[Kubernetes Deployment Guide](k8s/README.md)** - Comprehensive guide with examples
- 🔧 **[RBAC Configuration](k8s/examples/rbac.yaml)** - Security and access control
- 📊 **[Monitoring Setup](k8s/examples/servicemonitor.yaml)** - Prometheus and alerting
- 🔐 **[Secrets Management](k8s/examples/secrets-template.yaml)** - Secure configuration

### Beta Considerations

While the Kubernetes deployment is functional and follows best practices, please note:

- Test thoroughly in your environment before production use
- Resource limits and requests may need tuning for your workload
- Network policies should be adjusted for your security requirements
- Consider using GitOps tools (Flux, ArgoCD) for production deployments
- Monitor closely during initial rollout

For questions or issues with Kubernetes deployments, please open an issue on our repository.

## IMQ Control Command (`imq-ctl`)

The `imq-ctl` command provides a kubectl-style management tool for IMQ objects, allowing you to examine messages, queues, processors, and processing records in structured YAML or JSON format.

### Basic Usage

```bash
# Describe message information in YAML format (default)
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737

# Describe message with logs in JSON format
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737 --include-logs --output json

# Describe queue information
<odoo-launcher> imq-ctl --database $PGDATABASE describe queue default

# Describe processor by selector
<odoo-launcher> imq-ctl --database $PGDATABASE describe processor TestMessage
```

### Verbs

`imq-ctl` follows kubectl's shape: `imq-ctl [--database DB] <verb> <resource> [name] [flags]`.
`--database` defaults to `$PGDATABASE`, so on a configured box it can be left out; the examples
below keep it for boxes where that variable is not set.

| Verb | Resources | Purpose |
|---|---|---|
| `get` | `queue`, `message`, `processor`, `processing` | List resources (table by default) |
| `top` | `queue` | Current backlog per queue, one column per state, with a TOTAL line |
| `describe` | `queue`, `message`, `processor`, `processing` | Full detail of one resource |
| `logs` | `processing`, `message` | Stream processing logs |
| `create` | `queue` | Create a queue |
| `delete` | `queue` | Delete a queue |

#### Listing with `get`

```bash
# List all queues (table output)
<odoo-launcher> imq-ctl --database $PGDATABASE get queue

# List messages, filtered
<odoo-launcher> imq-ctl --database $PGDATABASE get message --queue default --state failed

# Filter by group — the per-run tag shared by every message of one fan-out
<odoo-launcher> imq-ctl --database $PGDATABASE get message --group 7f3a91c2

# Machine-readable
<odoo-launcher> imq-ctl --database $PGDATABASE get message --state pending --output json
```

Flags: `--output/-o {table,yaml,json}` (default `table`), `--queue`, `--state`, `--group`,
`--since`, `--limit`.

- `--queue` and `--state` apply to `message` and `processing`; `--group` to `message`.
- `--since` takes a kubectl-style duration — `30s`, `5m`, `2h`, `3d` — and keeps only what was
  created within that window. It applies to `message` and `processing`, the two resources with
  a creation timeline, and is **refused** on `queue` and `processor` rather than ignored.
- `--limit N` caps the rows (default `50`; `0` = no limit). Before it existed every listing was
  silently cut at 50 and looked complete.

`get queue` lists each queue with its status — `READY`, `IN_PROGRESS`, `FAILED` — and the
`yaml`/`json` outputs carry the same under `status`, with the full by-state breakdown.

#### Load with `top`

`top queue` is `kubectl top` for queues: the current backlog, one column per message state,
and a TOTAL line. It lists nothing and mutates nothing.

```bash
# Backlog per queue, every imq.message state as a column
<odoo-launcher> imq-ctl top queue

# One queue
<odoo-launcher> imq-ctl top queue muppy

# For automation
<odoo-launcher> imq-ctl top queue -o json
```

```
NAME     TYPE READY NEW PENDING IN_PROGRESS RETRY DONE TERMINATED FAILED ARCHIVED RESET CANCELLED TOTAL
default  std      2   0       2           0     0   80          0      0        0     0         0    82
muppy    fifo     5   0       5           0     0 2090          0     21        8     0         0  2124
--------------------------------------------------------------------------------------------------
TOTAL             7   0       7           0     0 2170          0     21        8     0         0  2206
```

The state columns come from the live `imq.message.state` selection, so a state added here or
by a `selection_add` elsewhere appears on its own. Headers are the states' labels, upper-cased
with underscores (`IN_PROGRESS`); the JSON keys are the state **codes** (`wip`), which is what
automation should read — labels are translatable.

**`READY` is the one column that is not a state.** It is the number of messages a worker would
take *right now*, computed with the worker's own pickup predicate (`models/worker_pgsql.py`):
state `pending` or `retry`, `planned_time` not in the future, and on a **fifo** queue the
head-of-group condition — a message whose predecessor in its `group` has not finished is not
ready, whatever its state says. That clause is why `READY` can be lower than `PENDING` on a
fifo queue, and why anything that waits on the queue must wait on `READY`: an over-count would
make it wait forever for messages nobody will take.

```json
{
  "queues": [
    {"name": "muppy", "type": "fifo", "ready": 5,
     "byState": {"new": 0, "pending": 5, "wip": 0, "retry": 0, "done": 2090,
                 "terminated": 0, "failed": 21, "archived": 8, "reset": 0, "cancelled": 0},
     "total": 2124}
  ],
  "total": {"ready": 7, "byState": {"pending": 7, "done": 2170, "failed": 21, "archived": 8},
            "total": 2206}
}
```

#### Creating and deleting queues

```bash
# Create a FIFO queue on PostgreSQL with a 10-minute visibility timeout
<odoo-launcher> imq-ctl --database $PGDATABASE create queue myqueue \
  --type fifo --provider pgsql --visibility-timeout 600

# Preview without writing
<odoo-launcher> imq-ctl --database $PGDATABASE create queue myqueue --dry-run

# Delete, skipping the confirmation prompt
<odoo-launcher> imq-ctl --database $PGDATABASE delete queue myqueue --force
```

`create queue` flags: `--type {std,fifo}` (default `std`), `--provider {pgsql,aws_sqs}`
(default `pgsql`), `--visibility-timeout N` (default `30`), `--active`, `--dry-run`.
`delete queue` flags: `--force`, `--dry-run`.

### Object Types

#### Messages

Dump detailed message information including processing history and logs:

```bash
# By numeric ID
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737

# By MessageId (UUID)  
<odoo-launcher> imq-ctl --database $PGDATABASE describe message "8f3ec366-68c8-4945-87cc-aaf2cad5dd0f"

# Include processing logs
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737 --include-logs
```

#### Queues

Dump queue configuration and statistics:

```bash
# Queue information with message counts by state
<odoo-launcher> imq-ctl --database $PGDATABASE describe queue default
```

#### Processors

Dump message processor configuration:

```bash
# By numeric ID
<odoo-launcher> imq-ctl --database $PGDATABASE describe processor 1

# By selector name
<odoo-launcher> imq-ctl --database $PGDATABASE describe processor TestMessage
```

#### Processing Records

Dump individual processing attempt information:

```bash
# Processing record with logs
<odoo-launcher> imq-ctl --database $PGDATABASE describe processing 47495 --include-logs
```

#### Processing Logs

Dump processing logs in streaming format, similar to `kubectl logs`:

```bash
# Stream format - human-readable log output
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497

# JSON format - structured log data
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497 --output json

# Save logs to file for analysis
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497 --output-file processing_47497.log
```

### Output Formats

#### YAML Format (Default)

```yaml
apiVersion: imq/v1
kind: Message
metadata:
  id: 49737
  messageId: 8f3ec366-68c8-4945-87cc-aaf2cad5dd0f
  name: Message Targeting Test 2
  createdAt: '2025-07-19T10:45:02.508176'
spec:
  queue:
    id: 1
    name: default
    provider: pgsql
    type: std
  processor:
    id: 1
    name: TestMessage
    selector: TestMessage
    function: SimpleMessage_processor
status:
  state: done
  attempt: 1
  startTime: '2025-07-19T10:45:16.272511'
  endTime: '2025-07-19T10:45:21.301887'
  processing:
  - id: 47495
    workerType: sa-workerv3
    state: done
    result: '"processor returned string"'
```

#### JSON Format

```bash
# Output in JSON format
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737 --output json
```

```json
{
  "apiVersion": "imq/v1",
  "kind": "Message",
  "metadata": {
    "id": 49737,
    "messageId": "8f3ec366-68c8-4945-87cc-aaf2cad5dd0f",
    "name": "Message Targeting Test 2"
  },
  "status": {
    "state": "done",
    "workerType": "sa-workerv3"
  }
}
```

#### Processing Logs Format

The `--logs` command provides a specialized streaming format for processing logs:

```bash
# Stream format output
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497
```

```
# Processing Logs for ID: 47497
# Message: Run atask #imq.test_launcher(10,) (ID: 49739)
# Worker Type: sa-workerv3
# State: done
# Attempt: 1
# Start Time: 2025-07-19T10:58:08.090016
# End Time: 2025-07-19T10:58:10.134718
# Result: "a_task = test_param @ 2025-07-19 10:58:10.115141\n"
# Total Log Entries: 3
#
# Log Stream:
# -----------
2025-07-19 10:58:08.090 IMQ_message_49739 INFO Task started with param=test_param
2025-07-19 10:58:08.500 IMQ_message_49739 INFO Processing iteration #1
2025-07-19 10:58:09.200 IMQ_message_49739 INFO Task completed successfully
```

```bash
# JSON format provides structured data
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497 --output json
```

```json
{
  "apiVersion": "imq/v1",
  "kind": "ProcessingLogs", 
  "metadata": {
    "processingId": 47497,
    "messageId": 49739,
    "messageName": "Run atask #imq.test_launcher(10,)",
    "workerType": "sa-workerv3"
  },
  "spec": {
    "processing": {
      "state": "done",
      "attempt": 1,
      "startTime": "2025-07-19T10:58:08.090016",
      "endTime": "2025-07-19T10:58:10.134718"
    }
  },
  "logs": [
    {
      "id": 12345,
      "timestamp": "2025-07-19T10:58:08.090016",
      "loggerName": "IMQ_message_49739",
      "level": "20",
      "message": "Task started with param=test_param"
    }
  ]
}
```

### Command Options

```bash
# Global
--database, -d NAME       # Database to connect to (default: $PGDATABASE)
--verbose, -v             # Verbose output with debug information

# top queue [name]
--output, -o FORMAT       # table (default) | yaml | json

# get <queue|message|processor|processing> [name]
--output, -o FORMAT       # table (default) | yaml | json
--queue NAME              # Filter messages / processing records by queue name
--state STATE             # Filter messages / processing records by state
--group TAG               # Filter messages by group (per-run tag)
--since DURATION          # Only what was created within 30s | 5m | 2h | 3d (message, processing)
--limit N                 # Max rows (default 50, 0 = no limit)

# describe <queue|message|processor|processing> <name>
--output, -o FORMAT       # yaml (default) | json
--output-file, -f FILE    # Write to file (default: stdout)
--include-logs            # Include processing logs for messages/processing

# logs <processing|message> <id>
--output, -o FORMAT       # stream (default) | json
--output-file, -f FILE    # Write to file (default: stdout)

# create queue <name>
--type TYPE               # std (default) | fifo
--provider PROVIDER       # pgsql (default) | aws_sqs
--visibility-timeout N    # Seconds (default: 30)
--active                  # Create as active (default: true)
--dry-run                 # Show what would be created

# delete queue <name>
--force                   # Skip confirmation
--dry-run                 # Show what would be deleted
```

> ⚠ **There is no `--json` flag.** Use `--output json`. And the flag that writes to a file
> is `--output-file` / `-f`, not `--output` — `--output` selects the *format*.

### Use Cases

#### Debugging Message Processing

```bash
# Check message state and processing history
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737

# Examine detailed logs
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737 --include-logs

# Stream processing logs for detailed debugging
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497

# Check what processor handles the message
<odoo-launcher> imq-ctl --database $PGDATABASE describe processor TestMessage
```

#### Monitoring and Operations

```bash
# Export message data for analysis
<odoo-launcher> imq-ctl --database $PGDATABASE describe message 49737 --output json \
  --output-file message_49737.json

# Backlog across all queues — READY is what a worker would take now
<odoo-launcher> imq-ctl --database $PGDATABASE top queue

# Check one queue in depth
<odoo-launcher> imq-ctl --database $PGDATABASE describe queue default

# What ran in the last ten minutes, and how it ended
<odoo-launcher> imq-ctl --database $PGDATABASE get processing --since=10m --limit=0

# Audit processing attempts
<odoo-launcher> imq-ctl --database $PGDATABASE describe processing 47495 --include-logs

# Tail processing logs for monitoring
<odoo-launcher> imq-ctl --database $PGDATABASE logs processing 47497 --output /var/log/imq/processing_47497.log
```

#### CI/CD Integration

```bash
#!/bin/bash
# Verify message processing in pipeline

MESSAGE_ID=$(<odoo-launcher> imq-test --database $PGDATABASE --simple --json-output | jq -r '.[0].id')

# Process the message
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --message $MESSAGE_ID --max-messages 1

# Verify it completed successfully
FINAL_STATE=$(<odoo-launcher> imq-ctl --database $PGDATABASE describe message $MESSAGE_ID --output json | jq -r '.status.state')

if [ "$FINAL_STATE" != "done" ]; then
  echo "Message processing failed: $FINAL_STATE"
  <odoo-launcher> imq-ctl --database $PGDATABASE describe message $MESSAGE_ID --include-logs
  exit 1
fi

echo "Message processed successfully!"
```

## Testing

### IMQ Test CLI Command (`imq-test`)

The `imq-test` command provides a powerful CLI interface for creating and testing IMQ messages. It offers complete feature parity with the GUI test launcher and is perfect for debugging, automation, and load testing.

#### Quick Start

```bash
# List available test processors
<odoo-launcher> imq-test --database $PGDATABASE --list-processors

# Create a simple test message
<odoo-launcher> imq-test --database $PGDATABASE --simple --queue default --verbose

# Create an RPC method test with custom parameters
<odoo-launcher> imq-test --database $PGDATABASE --rpc-method --queue default --param "test_data" --duration 10

# Create multiple messages with JSON output
<odoo-launcher> imq-test --database $PGDATABASE --simple --queue default --count 5 --json-output
```

#### Command Syntax

```bash
<odoo-launcher> imq-test [OPTIONS] TEST_TYPE
```

#### Required Arguments

- `--database`, `-d`: Database name to connect to
- **Test Type** (choose one):
  - `--simple`: Create simple message test using SimpleMessage_processor
  - `--rpc-method`: Create RPC message test using a_task_method
  - `--rpc-function`: Create RPC message test using a_task_procedure  
  - `--fifo-test`: Create FIFO test sequence
  - `--list-processors`: List available test processors

#### Message Configuration Options

```bash
--queue QUEUE, -q QUEUE          # Queue name (default: default)
--count COUNT, -c COUNT          # Number of messages to create (default: 1)
--name NAME, -n NAME             # Custom message name (auto-generated if not provided)
--selector SELECTOR, -s SELECTOR # Processor selector for simple messages (default: TestMessage)
--payload PAYLOAD, -p PAYLOAD    # JSON payload for simple messages (default: {})
```

#### RPC Test Options

```bash
--param PARAM                    # Parameter for RPC test methods (default: test_param)
--duration DURATION              # Processing duration in seconds (default: 5)
```

#### Exception Testing Options

```bash
--raise-exception                # Make test raise an exception
--exception-type TYPE            # Type of exception to raise:
                                # - exception: Python Exception
                                # - usererror: Odoo UserError  
                                # - imqerror: IMQError
                                # - imqretryable: IMQRetryableError
                                # - imqterminate: IMQTerminateException
--exception-step STEP            # Step name for FIFO test exceptions (e.g., fifo_step3)
--delay-param DELAY              # Delay in seconds for IMQRetryableError (default: 0)
--pass-imqerror-value           # Pass a value to IMQError/IMQRetryableError
```

#### FIFO Queue Options

```bash
--message-group GROUP            # Message group ID for FIFO queues (auto-generated if not provided)
```

#### Advanced Options

```bash
--debug-mode                     # Run in debug mode (synchronous execution)
--enable-logging                # Enable logging for test messages
--enable-console                # Enable console capture for test messages
--user-id USER_ID               # User ID to run test as (default: system user)
--context CONTEXT               # Additional context for message (JSON format)
--delay DELAY                   # Delay between creating messages in seconds
```

#### Output Options

```bash
--verbose, -v                   # Verbose output showing progress
--json-output                   # Output results in JSON format
--log-level LEVEL               # Log level: DEBUG, INFO, WARNING, ERROR
```

#### Examples

##### Basic Simple Message Test

```bash
# Create a simple test message
<odoo-launcher> imq-test --database $PGDATABASE --simple --queue default --verbose

# Output:
# Created simple message 1/1: ID=49682, MessageID=f2f1b01a-8559-4058-9e69-e16b8ec288fa
# Successfully created 1 simple message(s) in queue 'default'
#   - Message ID: 49682, Name: 'CLI Test Simple 1'
```

##### RPC Method Test with Custom Parameters

```bash
# Test RPC method with 30-second duration and custom parameter
<odoo-launcher> imq-test --database $PGDATABASE --rpc-method \
  --queue default --param "production_data" --duration 30 --verbose
```

##### Exception Testing

```bash
# Test IMQRetryableError with 60-second delay
<odoo-launcher> imq-test --database $PGDATABASE --rpc-method \
  --queue default --raise-exception --exception-type imqretryable \
  --delay-param 60 --pass-imqerror-value
```

##### FIFO Test Sequence

```bash
# Create FIFO test sequence with exception on step 3
<odoo-launcher> imq-test --database $PGDATABASE --fifo-test \
  --queue fifo_queue --raise-exception --exception-step fifo_step3 \
  --exception-type usererror --message-group "test-batch-001"
```

##### Batch Message Creation

```bash
# Create 10 simple messages with 2-second delay between each
<odoo-launcher> imq-test --database $PGDATABASE --simple \
  --queue default --count 10 --delay 2 --json-output > test_results.json
```

##### Custom Payload Testing

```bash
# Test with custom JSON payload
<odoo-launcher> imq-test --database $PGDATABASE --simple \
  --queue default --payload '{"customer_id": 12345, "action": "process_order"}' \
  --selector "OrderProcessor" --name "Order Processing Test"
```

##### Load Testing

```bash
# Create 100 messages quickly for load testing
<odoo-launcher> imq-test --database $PGDATABASE --simple \
  --queue default --count 100 --json-output | jq '.[].id'
```

#### JSON Output Format

When using `--json-output`, the command returns structured data:

```json
[
  {
    "id": 49684,
    "message_id": "131da109-9290-4a7d-b480-ce4cc62029ce", 
    "name": "CLI Test Simple 1",
    "queue": "default",
    "selector": "TestMessage",
    "sequence": 1
  },
  {
    "id": 49685,
    "message_id": "87748c3a-0853-4fc7-8214-7d919f13a56b",
    "name": "CLI Test Simple 2", 
    "queue": "default",
    "selector": "TestMessage",
    "sequence": 2
  }
]
```

#### Integration with Testing Workflows

##### CI/CD Pipeline Testing

```bash
#!/bin/bash
# test_imq_pipeline.sh

# Create test messages
RESULT=$(<odoo-launcher> imq-test --database $PGDATABASE --simple --count 5 --json-output)
MESSAGE_IDS=$(echo "$RESULT" | jq -r '.[].id')

# Start worker to process them
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --max-messages 5 &
WORKER_PID=$!

# Wait for processing and check results
sleep 30
kill $WORKER_PID

# Verify all messages processed successfully
for id in $MESSAGE_IDS; do
  STATUS=$(<odoo-launcher> shell --database $PGDATABASE -c "
    msg = env['imq.message'].browse($id)
    print(msg.state)
  ")
  if [ "$STATUS" != "done" ]; then
    echo "Message $id failed: $STATUS"
    exit 1
  fi
done

echo "All test messages processed successfully!"
```

##### Performance Testing

```bash
# Create load test with timing
time <odoo-launcher> imq-test --database $PGDATABASE --simple \
  --queue performance_test --count 1000 --verbose

# Monitor queue depth during test  
while true; do
  PENDING=$(<odoo-launcher> shell --database $PGDATABASE -c "
    count = env['imq.message'].search_count([('state', '=', 'pending')])
    print(count)
  ")
  echo "Pending messages: $PENDING"
  sleep 5
done
```

#### Troubleshooting

##### Common Issues

1. **Database Connection Errors**
   ```bash
   # Verify database name and access
   echo $PGDATABASE
   <odoo-launcher> shell --database $PGDATABASE -c "print('Connected successfully')"
   ```

2. **Queue Not Found**
   ```bash
   # List available queues
   <odoo-launcher> shell --database $PGDATABASE -c "
   queues = env['imq.queue'].search([])
   for q in queues:
       print(f'{q.name} ({q.provider}, {q.q_type})')
   "
   ```

3. **Permission Issues**
   ```bash
   # Test with specific user ID
   <odoo-launcher> imq-test --database $PGDATABASE --simple \
     --queue default --user-id 1 --verbose
   ```

##### Debug Mode

```bash
# Run in debug mode for immediate execution
<odoo-launcher> imq-test --database $PGDATABASE --rpc-method \
  --queue default --debug-mode --enable-logging --verbose
```

### Running the Unit Tests

The `tests/` directory holds ordinary Odoo `TransactionCase` tests. Run them the way you run
any Odoo module's tests:

```bash
# Generic
<odoo-launcher> --test-enable --stop-after-init -u inouk_message_queue

# On Muppy, from the repo root
make test ADDONS=inouk_message_queue TAGS=/inouk_message_queue
```

> ⚠ **`tests/__init__.py` imports each test module explicitly.** A test file that is not
> added there **never runs — silently**, which is indistinguishable from a passing test.
> Whenever you add a file to `tests/`, add its `from . import …` line in the same commit.

### `run_tests.sh` is a smoke script, not the test suite

Despite its name, `./run_tests.sh` runs **none** of the files in `tests/`. It says so itself
while running ("Unit tests require proper Python path configuration — running basic import
tests instead"). It is a **workers-v3 smoke script**: it boots a server and a worker and
checks that the CLI is wired up.

It is also **not portable as shipped** — it hard-codes an absolute checkout path and a
developer's database name, and invokes a launcher that only exists on one machine. Adapt
those three values before expecting it to run anywhere else.

What it actually checks:

1. **Module Loading**: the module loads without errors in Odoo
2. **CLI Command Registration**: the `imq-worker` command is registered
3. **CLI Help**: the command-line help system works
4. **Worker Initialization**: worker startup and database connection
5. **Import smoke test**: basic imports and utility functions — *not* the `tests/` suite
6. **CLI Argument Validation**: invalid arguments are rejected
7. **Database Connection**: database connectivity through the worker

### Manual Testing

#### Test CLI Command
```bash
# Test command registration
<odoo-launcher> help | grep imq-worker

# Test help system
<odoo-launcher> imq-worker --help

# Test worker with non-existent queue (should exit gracefully)
<odoo-launcher> imq-worker --database $PGDATABASE --queues test_queue --max-messages 1
```

#### Test Worker Functionality
```bash
# Test with existing queue
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --max-messages 5

# Test with memory limit
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --max-rss-memory 512M

# Test with regex pattern
<odoo-launcher> imq-worker --database $PGDATABASE --queues "mpy.*" --max-messages 10

# Test with observability (metrics and health checks)
<odoo-launcher> imq-worker --database $PGDATABASE --queues default --observability-port 8080
```

### Test Results

The test script provides colored output and a summary:
- 🎉 **All tests passed**: Green success message
- ❌ **Some tests failed**: Red error message with details

### Continuous Integration

The test script is designed to work in CI/CD environments:
- Returns exit code 0 on success
- Returns exit code 1 on failure
- Uses timeout mechanisms to prevent hanging
- Provides detailed error messages

## License

This module is licensed under the Functional Source License, Version 1.1, MIT
Future License (FSL-1.1-MIT) — see the [LICENSE](LICENSE) file. FSL is a
source-available license: use is permitted for any purpose other than a
Competing Use, and each version converts to the MIT license two years after its
release.

## Credits

Created by Cyril MORISSE (@cmorisse)

## Development Documentation

For developers working on IMQ Workers v3, comprehensive development documentation is available in [`./docs/dev/`](./docs/dev/):

- **Analysis**: Codebase analysis and improvement opportunities
- **Implementation**: Progress tracking and milestone documentation  
- **Specifications**: Technical specs and implementation plans

## Contributing

Contributions are welcome! Please submit pull requests or issues on the project repository.

When contributing:
1. Review the development documentation in `./docs/dev/`
2. Run the unit tests — see [Running the Unit Tests](#running-the-unit-tests). Do **not**
   rely on `run_tests.sh`; it does not run them.
3. If you add a file under `tests/`, add its import to `tests/__init__.py` in the same commit
4. Follow the existing code patterns and conventions

## Support

For questions or support, please contact the author @cmorisse.

When reporting a problem, include:

1. The IMQ version (`__manifest__.py`) and the queue's provider and type (`pgsql`/`aws_sqs`, `std`/`fifo`)
2. The message id, and the output of
   `<odoo-launcher> imq-ctl --database $PGDATABASE describe message <id> --include-logs`
3. Whether a worker was running at the time — the single most common cause of a task that
   "never runs" is that no `imq-worker` process is consuming its queue