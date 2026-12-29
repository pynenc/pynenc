# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.2] - 2026-12-29

### Fixed

- **SQLite with runners that use processes, on Linux.** `MultiThreadRunner` and
  `ProcessRunner` start workers by forking. A worker started while another thread
  of the runner was using SQLite could wait for ever for a lock that nobody held
  ("database is locked"), or damage the database file ("disk I/O error",
  "database disk image is malformed"). The start of a worker now waits until
  the other threads have closed their connections.
- **Runners stop in order after SIGTERM or Ctrl-C.** They did the whole stop
  inside the signal handler. If the signal came during a database write, the
  runner waited for workers that waited for the lock of that same write, killed
  them after 10 seconds, and their runs were not handed back at once. The signal
  now only asks the main loop to stop.
- **SQLite connections are closed at the end of each operation**, and listings no
  longer keep one open while the caller goes through them.

## [0.4.1] - 2026-12-29

### Fixed

- **Package name of the MongoDB plugin.** The error for a missing builder method
  and the error page of Pynmon said to install `pynenc-mongodb`. The package is
  `pynenc-mongo`.
- **Shared plugin tests with new versions of jsonpickle.** The shared test of a
  stored result (`pynenc_tests`) stored plain text instead of serialized data,
  and failed with jsonpickle 5. Only plugin test suites are affected.

### Changed

- **Documentation.** The quickstarts in the README and the docs run as written,
  the builder page lists the real methods, and dead links are fixed.
- **New logo** in the README, the docs, and Pynmon.

## [0.4.0] - 2026-08-31

### Added

- **Monitoring occupancy histograms.** Invocation timelines, workflow details,
  and the Log Explorer now visualize registered, pending, and running occupancy
  with status selectors, task-colored stacks and legends, aligned SVG buckets,
  hover details, and filtered invocation drill-down links.

- **Named broker queues.** Broker configuration can now declare queues, tasks
  can route invocations with `@app.task(queue="payments")`, and runners can
  consume all queues or selected queues through config/env overrides.
- **Broker priority rules.** Broker config can define wildcard `priority_rules`
  by task id, and tasks define a concrete priority with
  `@app.task(priority=75.0)`. Matching rules override the task value; tasks
  without a matching rule use their configured priority, defaulting to `0.0`.
- **Queue observability in Pynmon.** Active runner heartbeats now include the
  queues they consume. The dashboard shows pending counts, active consumers,
  and queues with pending work but no consumer.

### Changed

- Broker storage now records queue and priority metadata. Existing applications
  without explicit queue configuration continue to use the `default` queue.
- Task priority is a finite float from `-100.0` through `100.0` and defaults to
  `0.0`. Broker rules are policy overrides; no configuration-provenance sentinel
  is used.
- Broker batch routing now queues a sequence of invocation IDs to one validated
  queue with one validated priority, keeping broker implementations minimal
  while preserving optimized batch paths.
- Broker routing and consumption apply the configured queue mismatch warning or
  error policy. Explicit undeclared runner queues appear as `not configured` in
  Pynmon.

## [0.3.1] - 2026-07-04

### Fixed

- Import discovery now registers modules before execution and scans module
  dictionaries directly, which makes app detection resilient to dataclass
  module execution and lazy `__getattr__` side effects.
- Pynmon status rendering now uses one shared status palette for badges,
  timeline markers, and status history, so the status views stay visually consistent.

## [0.3.0] - 2026-07-01

### Added

- Explicit workflow tasks through `@app.workflow`, with `WorkflowTask`,
  workflow-defining invocations, and root-only workflow orchestration APIs under
  `wf.root`.
- `DeterministicOperationScopeError` for attempts to call deterministic
  workflow orchestration APIs outside workflow-defining invocations.

### Changed

- Ordinary `@app.task` calls are standalone task invocations unless they are
  called from inside a workflow. They no longer implicitly define workflow
  roots.
- Deterministic workflow values and child replay are now exposed through
  `wf.root.uuid()`, `wf.root.random()`, `wf.root.utc_now()`, and
  `wf.root.execute_task(...)`.
- Pynmon timeline views visually outline workflow-defining invocations.

### Removed

- `force_new_workflow` from the public task configuration model. Define
  workflow roots and sub-workflow roots with `@app.workflow`.

## [0.2.4] - 2026-05-10

### Added

- **Trigger event monitoring.** `emit_event` now persists a full `EventRecord`
  (matched/valid condition ids, emitter task and invocation, payload, timestamp).
  Trigger runs link back to their source events, and the backend purges them
  together — deleting an event cascades to every trigger run that referenced it.
  Auto-purge runs at the end of each trigger-loop iteration when enabled; age
  and capacity policies are applied independently.
- **`ConfigTrigger` purge fields:** `event_retention_days` (default `7`),
  `event_auto_purge_enabled` (default `True`), `event_max_records` (default `0`,
  unlimited), `trigger_run_max_records` (default `0`),
  and age retention for trigger runs now reuses `event_retention_days`.
  All accept the standard `PYNENC__*` env-var override.
- **Pynmon events area.** New `/events` section with a paginated list filterable
  by event code, time range, matched outcome and triggered outcome; an event
  detail page; JSON endpoints `GET /events/{event_id}/api` and
  `GET /events/{event_id}/trigger-runs`; and a `POST /events/auto-purge` action
  that runs the configured policy on demand. The sidebar gets an _Events_
  entry.
- **Invocation detail surfaces trigger context.** The detail page and its JSON
  API now expose `triggered_by` (the trigger run that produced this invocation),
  `emitted_events` (events emitted during execution), and `triggered_runs_caused`
  (downstream trigger runs caused by this invocation). The timeline overlays
  event markers that fall in the queried window.
- **Timeline range zoom.** A magnifying-glass tool on the invocation timeline.
  Drag across the SVG to draw a selection rectangle; releasing the pointer
  reloads the timeline scoped to the selected `start_date` / `end_date`.
- **Dashboard event indicators.** Counters for recorded events, matched events,
  triggered events, distinct event codes, and trigger runs.
- **Configuration liveness validation.** Runner startup now validates the
  atomic-service schedule so invalid timing fails before the runner loop starts,
  with warnings for tight but possible atomic-service windows. Trigger config is
  also validated when the trigger component first caches its config so settings
  that prevent trigger processing from making progress fail early.

### Changed

- **Synchronous invocation history writes.** State backends now persist status
  history before `add_history()` or `add_histories()` returns. This removes the
  per-record background threads, guarantees immediate history visibility,
  prevents background write reordering, and lets persistence failures reach the
  caller. History-thread tracking and test shutdown waits have been removed.
- **Trigger-run detail clarity.** Pages show the full trigger-run id and each
  participant explains the matched `TriggerCondition`, the concrete
  `ConditionContext`, and the generated `ValidCondition` id rather than opaque
  hashes. Participant records keep a display snapshot so the page still reads
  well after transient valid conditions are cleared. Valid-condition ids link
  only while the backend still retains them. Per-participant event/source
  columns appear only when they add information beyond the outcome summary.
- **Invocation detail layout.** Detail pages use the full row width. The
  related-events panel collapses empty halves so the populated side fills the
  row. Timeline selected-invocation details now show trigger origin, downstream
  trigger runs (as responsive cards), and emitted events in a full-width band
  between the invocation summary and the status history.
- **Event list links.** Event ids are real links to the detail page; the
  emitter column is labelled _Emitter invocation_ and shows the full invocation
  id as the link text.
- **Timeline filter layout.** Desktop filters now fit on two balanced rows;
  collapsed invocation-scope chips include an inline _clear_ link.
- **Timeline zoom URLs.** Generated query strings omit the UTC `+00:00`
  suffix to avoid double form-submission parsing issues.
- **Timeline relations are causal only.** The SVG no longer draws inferred
  atomic-service-to-event origin lines. Atomic-service executions remain
  visible as runner-lane windows; relation lines are reserved for explicit
  causal links (direct calls, event origins, event triggers, status/result/cron
  trigger participants).
- **Atomic-service routes in Pynmon.** All `/runners/atomic-service/*` endpoints
  are served by the atomic-service view module; runner pages stay focused on
  runner list/detail concerns.
- **Log parser trigger vocabulary.** `pynmon` now imports trigger entity kinds
  from `pynenc.trigger.log_messages` so log producers and parsers share one
  source of truth.

### Fixed

- **Log Explorer mini-timeline clipping.** When a pasted log line referenced a
  trigger-run event, the emitter invocation was often outside the log-timestamps
  window and its bar was not visible. The mini-timeline now widens its bounds to
  include all referenced emitters before rendering.
- **Log Explorer hover fan-out.** Hovering an event marker highlighted every
  marker sharing the same trigger id instead of only the hovered one. Hover
  wiring now resolves to the most specific entity attribute on the target element.
- **Log Explorer "open full" zoom mismatch.** The link to the full timeline was
  built from raw log timestamps rather than the expanded mini-timeline bounds,
  so the full view opened at a different zoom level. Both now use the same
  computed range. Generated dates also drop the `+00:00` UTC offset that
  prevented the timeline filter form from accepting them.
- **Family-tree load-more regression.** Nodes were sometimes marked as
  truncated when their "missing" children had actually been rendered elsewhere
  in the tree through another event or trigger path. `load more` badges now
  appear only for real unrendered children.
- **Atomic-service purge safety.** Execution retention now keeps runs that are
  still referenced by trigger-run history (age and capacity purges), preventing
  dangling references in monitoring views.
- **Setting parent always as waiting_for_result** DistInvocation result was
  always setting the parent_invocation_id as callee, that was not true when
  parent forward registered invocation to a third invocation to wait.

### Removed

- **`InvocationStatus.RESUMED`.** After `SIGCONT` the runner sets the
  invocation back to `RUNNING` directly, so `PAUSED -> RESUMED` becomes
  `PAUSED -> RUNNING`. This restores symmetry with the rest of the running
  lifecycle — a resumed invocation can again reach `RUNNING_RECOVERY` if its
  runner becomes inactive.

## [0.2.3] - 2026-05-09

### Added

- **Invocation status state machine renderer** (`pynenc/invocation/status_graph.py`,
  `pynenc/cli/status_cli.py`): New `pynenc status render` CLI command that produces a
  text or SVG diagram of the invocation status state machine directly from
  `pynenc.invocation.status`. The diagram is now committed to the repository at
  `docs/_static/invocation_state_machine.svg` and embedded in the README, the docs
  landing page, and the invocation status guide.
- **CLI app auto-discovery** (`pynenc/util/import_app.py`, `pynenc/cli/main_cli.py`):
  When `--app` is omitted, the CLI scans top-level Python files in the current
  directory and uses the only `Pynenc()` instance it finds. Multiple matches still
  require an explicit `--app`. The discovery scanner skips dunder/setup/conftest
  files, prefers `tasks.py`/`app.py`/`pynenc_app.py`, and only imports files whose
  source mentions `Pynenc` to avoid executing unrelated scripts. The same flow also
  fuels `pynenc monitor` when a local app exists.
- **CLI namespace `requires_app` flag** (`pynenc/cli/namespace.py`): Subcommands now
  declare whether they need an app instance via
  `parser.set_defaults(requires_app=...)` instead of relying on `getattr` fallbacks.
  `status render` opts out so it can run without any user app.
- **Tests**: Added unit coverage for monitor auto-discovery
  (`pynenc_tests/unit/cli/test_main_cli.py`), the runner CLI auto-discovered label
  (`pynenc_tests/unit/cli/test_runner_cli.py`), and the new auto-discovery branches
  in `pynenc_tests/unit/util/test_find_app_instance.py` and
  `test_import_app_filepath.py`.

### Changed

- **Removed `PENDING -> FAILED` transition** (`pynenc/invocation/status.py`):
  The legacy "cycle-control fail without running" transition was removed.
- **`distribute_calls` type narrowing** (`pynenc/task.py`): The helper now creates a
  `ConcurrentInvocationGroup` or `DistributedInvocationGroup` via explicit branches
  with `isinstance` checks, replacing the previous truthy filter and dynamic class
  selection. Mismatches now raise `TypeError` instead of silently producing the
  wrong invocation group.
- **Documentation refresh** (`README.md`, `docs/getting_started/index.md`,
  `docs/cli/index.md`, `docs/usage_guide/invocation_status.md`, `docs/index.md`):
  Examples now show `pynenc runner start` / `pynenc monitor` (auto-discovery) and
  fall back to `--app` only when more than one app exists. The invocation status
  guide and landing page embed the new state machine SVG. The `KILLED` row and the
  ownership-release description were rewritten to match the current state machine.
- **Sphinx intersphinx mapping** (`docs/conf.py`): Renamed the `pynenc-mongodb`
  entry to `pynenc-mongo` to match the published plugin name.

### Fixed

- **Hardened multi-thread shutdown** (`pynenc/runner/multi_thread_runner.py`):
  The worker SIGTERM handler now installs `SIG_IGN` for SIGTERM as its first
  action so a second termination signal cannot re-enter shutdown logging while it
  is collecting process information.

## [0.2.2] - 2026-05-03

### Fixed

- **Concurrency control argument resolution** (`pynenc/call.py`): Renamed `serialized_args_for_concurrency_check` to `serialized_args_for_concurrency_control(mode)`
  and made it accept an explicit `ConcurrencyControlType` argument. Previously, running-concurrency checks inadvertently used the `registration_concurrency`
  config instead of `running_concurrency`, causing incorrect key filtering when the two modes were configured differently.
- **Monitoring timeline crash** (`pynmon/util/svg/builder.py`): Added `KeyError` to the `add_history_batch` exception handler so history entries that reference
  a `runner_context_id` outside the queried time window are skipped silently instead of crashing the timeline endpoint with a 500 error.
- **Concurrency-blocked log level** (`pynenc/orchestrator/base_orchestrator.py`):
  Downgraded the "invocation deferred by concurrency control" message from `ERROR` to `DEBUG`. Blocking a same-key invocation is expected behaviour, not an error condition.
- **Worker shutdown signal hardening** (`pynenc/runner/persistent_process_runner.py`, `pynenc/runner/multi_thread_runner.py`):
  Added `signal.signal(SIGTERM, SIG_IGN)` at the start of the worker `finally` cleanup block in both
  `PersistentProcessRunner` and `MultiThreadRunner` worker processes. Previously, a second SIGTERM from
  the parent's `_terminate_all_processes` (sent when `process.join(timeout=5)` expired) could interrupt
  `_kill_and_reroute` mid-execution via a re-entrant `KeyboardInterrupt`, leaving the invocation
  stranded in RUNNING status. This was a pre-existing race condition unrelated to the concurrency changes.

### Added

- **`KEYS` concurrency documentation** (`docs/usage_guide/use_case_003_concurrency_control.md`):
  New section explaining `ConcurrencyControlType.KEYS` with `key_arguments`, covering
  both `running_concurrency` and `registration_concurrency` modes, with a runnable
  reference to the `concurrency_demo` sample.
- **Integration tests** (`pynenc_tests/integration/orchestrator/test_invocation_running_concurrency.py`):
  New tests covering per-key running concurrency behaviour.
- **Test fix** (`pynenc_tests/integration/combinations/test_app_combinations.py`):
  `test_runner_kills_and_reroutes_running_invocation_on_stop` now waits for `RUNNING` to appear
  in the state backend history table (not just in the orchestrator status table) before calling
  `stop_runner_loop()`. This eliminates a race where `SIGKILL` arrived between the two writes in
  `set_invocation_status()` — after `_atomic_status_transition()` committed but before
  `add_history()` persisted — causing the test to fail with a missing `RUNNING` history entry.

### Changed

- **Rewritten use_case_003 concurrency control page** (`docs/usage_guide/use_case_003_concurrency_control.md`):
  Full rewrite with 4-scope comparison table, per-key worked example, all four concurrency_demo
  scenario logs and timeline images, `PynencBuilder` defaults reference, and roadmap section.

## [0.2.1] - 2026-04-19

### Fixed

- **Fix pynmon Starlette 1.x template rendering crash**: migrated all `TemplateResponse` calls from the deprecated `(name, context_dict)` convention to the request-first `(request, name, context={...})` API. The old calling style was removed in Starlette 1.0, causing `TypeError: unhashable type: dict` on the home page and all other pynmon views. The new API is supported by Starlette 0.28+ so no minimum version bump is needed.

- **Fix `pynenc monitor` crash during app hydration**: broadened exception handling in `import_app.py` module scanning so that lazy-loading modules (e.g. `six.moves` raising `ModuleNotFoundError` for `_gdbm`) no longer crash the entire discovery flow. Expected exceptions (`ImportError`, `AttributeError`, `TypeError`) are silently skipped; unexpected ones are logged at debug/warning level so they surface for debugging without crashing the monitor. This allows `Pynenc.from_info()` config-based fallback to execute when direct import fails. Improved `pynenc monitor` CLI output with actionable error hints.

- **Fix `pynenc monitor` invocations tab crash**: `extract_module_info` was using `app.__module__` which always resolves to `"pynenc.app"` (where the class is defined) instead of the user module where `app = Pynenc()` was written. This caused `AppInfo` to store the wrong module name in the database, making `_import_app_from_module` fail when the monitor later tried to deserialize invocations. Rewrote `extract_module_info` to scan loaded user modules by identity and return a 3-tuple `(module_name, module_filepath, app_variable)`. Updated `AppInfo.from_app` to use the discovered module name. Also ensured CWD is on `sys.path` in `start_monitor_command` so user task modules are importable when running via the `pynenc` entry point.

### Changed

- **CI: unlocked-deps test job**: added a CI job that resolves dependencies without the lock file (`uv sync --no-lock`) to catch transitive dependency breakage before downstream users do
- **Updated `uv.lock`**: upgraded FastAPI 0.118.3 → 0.136.0 and Starlette 0.48.0 → 1.0.0
- **Dependency bumps**: black 23.11.0 → 26.3.1, sphinx `>=8.0,<9` → `>=8.0,<10`

## [0.2.0] - 2026-04-08

### Breaking

- **Dropped Python 3.11 support**: `requires-python` bumped from `>=3.11.6` to `>=3.12`

### Changed

- **cistell dependency**: updated from `cistell>=0.0.7` to `cistell>=0.1.2`
- **ConfigTask**: simplified task-specific config resolution using cistell 0.1.2's `extra_qualifiers` and `extra_env_keys` hooks

### Fixed

- **test_add_and_get_ordered_histories**: fixed flaky timestamp collision by using explicit timestamps

### CI/Testing

- **Parallel test execution**: added `pytest-xdist` and `pytest-cov`, integration tests now run with `-n auto --dist loadfile`
- **Slow test markers**: tagged 7 performance/pynmon tests with `@pytest.mark.slow`; main CI runs `-m "not slow"` for faster feedback
- **Slow tests job**: added a separate parallel CI job that runs slow tests and merges coverage into the combined report
- **Pynmon fixture optimization**: reduced server startup sleep and increased retry count for faster CI
- **Dropped Python 3.11 from compatibility matrix**: `test_compatibility.yml` now tests 3.12+ only
- **New unit tests**: added `test_combination_validity.py` and `test_error_hierarchy.py`

## [0.1.1] - 2026-03-21

### Added

- **Pynmon CSRF protection**: added an HTTP middleware that validates the `Origin`/`Referer` header on all state-changing requests (`POST`, `PUT`, `DELETE`, `PATCH`), rejecting cross-origin submissions with `403 Forbidden`

- **Documentation — Monitoring section overhaul**:

  - Expanded `docs/monitoring/index.md` with feature screenshots (dashboard, timeline, family tree, invocation details, log explorer) and prose descriptions of each Pynmon capability
  - Extracted all HTTP endpoint tables into a dedicated `docs/monitoring/api.md` reference page; the page is now a sidebar submenu under "Monitoring with Pynmon"
  - Added a "Built-in Monitoring" grid with screenshots to `docs/index.md`

- **Documentation — FAQ expansion**: added eleven new Q&A entries covering runner selection (with timeline screenshot), sync vs. memory-stack testing, development-to-production scaling, serializer trade-offs, debugging stuck tasks, runner crash recovery, mixing plugins, workflow necessity, trigger vs. workflow choice, large argument handling, and common configuration mistakes

- **Documentation — README overhaul**: replaced bullet-list Pynmon section with four illustrated subsections (Execution Timeline, Family Tree & Invocation Details, Log Explorer), added Pynmon screenshots, condensed Requirements and Contact sections, added Contributing and Community & Support sections

- **Documentation — Lightbox**: added `docs/_static/lightbox.js` — a lightweight image lightbox that opens on click and closes via overlay click, `×` button, or `Escape` key; respects `prefers-reduced-motion`

### Changed

- **Documentation — Logo path fix**: `docs/_static/logo-animations.js` now derives the logo URL from `document.currentScript.src` so floating logo animations work on subdirectory pages (e.g. `monitoring/index.html`, `getting_started/index.html`) instead of only at the root

- **Documentation — Runners reference**: moved the "Choosing a Runner" section from the end of `docs/reference/runners.md` to immediately after "Common Configuration", so readers see guidance before diving into runner-specific details; added a Pynmon timeline screenshot to the section

- **Documentation — Makefile**: merged `docs-serve` and `docs-preview` targets into a single `docs-serve` target that always rebuilds before serving

- **Code quality sweep**: modernized type hints (`Optional`/`Union` → `X | None`), trimmed marketing docstrings, removed debug prints from tests, renamed mutating properties to methods, extracted helpers to reduce deep nesting, removed dead code, and moved module-level side effects to lazy initialization

- **Runner Initialization Architecture**:

  - Moved all runner instance attributes from class-level annotations and `_on_start()` to `__init__()` with safe defaults, following the pattern already established by `ThreadRunner`
  - `PersistentProcessRunner`: added `num_processes`, `manager`, `stop_event`, `_process_id_counter` to `__init__`; removed 3 `hasattr` guards
  - `ProcessRunner`: added `wait_invocation`, `inv_id_to_runner_id`, `max_processes`, `manager` to `__init__`; removed `hasattr` guard; added `None` check on manager in `_on_stop`
  - `MultiThreadRunner`: added `shared_status`, `max_processes`, `manager` to `__init__`; added `None` check on manager in `_on_stop`
  - `ThreadRunner`: removed bare class-level annotations (already had `__init__`), added explicit type annotations to `threads` and `waiting_invocation_ids`
  - Test fixtures cleaned up to remove manual attribute injection now handled by `__init__`

- **Documentation Landing Pages**:

  - Redesigned `docs/index.md` with improved layout and visual styling
  - Expanded `docs/usage_guide/index.md` with more detailed content
  - Added `docs/_static/custom.css` for custom Sphinx theme styling
  - Updated `docs/conf.py` with new configuration options

### Fixed

- **Thread-safe sync invocation context**: `sync_inv_context` in `pynenc/context.py` was a module-level dict shared across threads; replaced with thread-local storage via `_get_sync_inv_context_storage()` to eliminate data races when multiple threads run concurrent invocations

- **MemBlockingControl thread safety and performance**: added an `RLock` around all mutations to `waiting_for`/`waited_by`, and introduced a maintained `_ready` set so `get_blocking_invocations` performs an O(1) lookup instead of scanning all `waited_by` keys on every orchestrator loop iteration

- **MemStateBackend app-info registry**: moved `_APP_INFO_REGISTRY` from module-level to a class-level dict (`_app_info_registry`) protected by a `threading.Lock`, preventing test cross-pollution from the module-global and making concurrent access safe

- **Ensure app ID Isolation for all Backends**:

  - Added unit and integration tests for app_id isolation across all backends
  - SQLite components now prefix all table names with a sanitized `app_id`, ensuring full data isolation when multiple apps share the same database file (matching Redis behavior)
  - Added `sanitize_table_prefix()` utility in `pynenc/util/sqlite_utils.py`
  - Updated all 5 SQLite components: `SQLiteBroker`, `SQLiteClientDataStore`, `SQLiteOrchestrator`, `SQLiteStateBackend`, `SQLiteTrigger`
  - `purge()` methods now only drop tables belonging to the calling app
  - `discover_app_infos()` scans across all app-prefixed tables

- **Runner Shutdown Safety**:

  - Prevented `AttributeError` crashes when shutdown signals arrive before `_on_start()` completes, by ensuring all attributes exist after `__init__`
  - Added new tests to validate shutdown paths are safe before initialization: `test_terminate_all_processes_before_on_start`, `test_on_stop_runner_loop_before_on_start`, `test_on_stop_before_on_start`

- **Runner process lifecycle TOCTOU races**: guarded all `process.kill()`, `os.kill(SIGSTOP/SIGCONT)`, and Manager proxy access in `ProcessRunner` and `MultiThreadRunner` with `try/except OSError` to prevent crashes when a child process exits between a liveness check and the subsequent signal delivery

- **CI/CD Pipeline**:

  - Upgraded `dawidd6/action-download-artifact` from v3 to v4 in `smokeshow.yml`
  - Added `dependabot[bot]` skip condition to `pr_test_release.yml` to prevent unnecessary TestPyPI deploys

## [0.1.0] - 2025-11-15

### Added

- **Plugin System Architecture**:

  - Introduced a plugin system to support multiple backend implementations
  - Created plugin interface for state backends, brokers, and orchestrators
  - Enabled modular architecture for extending Pynenc with different storage and messaging systems
  - Added automatic plugin loading at startup to ensure subclass discovery works without builder usage
  - Added test coverage for plugin loading functionality

- **Enhanced PynencBuilder Plugin Integration**:

  - Extended `PynencBuilder` with plugin method registration system via `register_plugin_method()`
  - Added plugin validator registration through `register_plugin_validator()`
  - Implemented dynamic method resolution for plugin-provided builder methods
  - Enhanced error handling with helpful messages for missing plugin methods
  - Added comprehensive test coverage for plugin system functionality

- **Invocation Status System Refactor**:

  - Refactored invocation status management into a declarative, type-safe state machine.
  - Added `InvocationStatusRecord` dataclass to encapsulate status, ownership, and timestamp.
  - Created `StatusDefinition` for declarative status rules (final, available_for_run, ownership, transitions).
  - Added `StatusConfiguration` for centralized status and transition configuration.
  - Implemented state machine functions: `validate_transition`, `validate_ownership`, `compute_new_owner`, and `transition`.
  - New invocation status `PENDING_RECOVERY` for handling stuck PENDING invocations that exceed timeout, allowing recovery without ownership validation.

- **Runner Heartbeat Tracking and Recovery Service**:

  - Implemented runner heartbeat tracking and invocation recovery service for stuck PENDING invocations
  - Added distributed atomic service coordination using time-slot allocation to prevent race conditions
  - Enhanced with execution time validation and history-aware scheduling to detect configuration issues
  - New invocation status `RUNNING_RECOVERY` for recovering RUNNING invocations owned by inactive runners

- **Pynenc Core Task**

  - Adding the `pynenc/core_tasks.py` module with pynenc core functionalities
  - Task for recover pending invocations that exceed `ConfigPynenc.max_pending_seconds`
  - Task to recover invocations from dead runners (exceed `ConfigPynenc.runner_considered_dead_after_minutes`)

- **Plugin Test Infrastructure**:

  - Added `all_tests.py` pattern for centralized test exports to plugins
  - Created `all_tests_validator` utility to ensure test completeness
  - Central validation in `test_all_tests_for_plugins.py` validates all `all_tests.py` files
  - Plugins import from `all_tests.py` to automatically receive new tests without manual updates

- **Pynmon Runner Monitoring Interface**:

  - Added dedicated /runners page in pynmon for monitoring active runners
  - Displays runner details: ID, class, hostname, PID, creation time, last heartbeat, and age
  - Integrated runner statistics into orchestrator overview page

- **Pynmon Family Tree Visualization**:

  - Interactive invocation family tree with time-ordered grid layout and parent-child hierarchies
  - Floating draggable panel with resize, collapse, and zoom controls
  - Progressive tree expansion with "load more" badges for large trees
  - Cross-highlighting between timeline and family tree on selection

- **Pynmon Log Explorer**:

  - Added a page to analyze pynenc logs and add context to them.
  - Check for runners, invocations and tasks and add links to the details pages.
  - Added a small timeline of the logs, including all the invocations, runners during the logs period.

- **Logging**:

  - Enhanced Pynmon logging with colored timestamps and uvicorn integration
  - Shortened context logs with ID truncation and compacted class names when `compact_log_context` is enabled
  - Added `log_use_colors`, `log_stream`, and `log_format` config options to control ANSI colours, output stream, and structured JSON output.

- **Pynmon UI Enhancements**:

  - Global loading overlay for slow page navigation
  - Inline spinners for HTMX-loaded sections
  - Re-run call functionality to spawn independent invocations
  - Workflow information display on invocation detail pages
  - Enhanced timeline detail panels with status history and runner context
  - Improved pagination and filter state persistence

- **Builder System Improvements**:

  - Enhanced builder test coverage with comprehensive unit tests
  - Added validation for enum synchronization between builder and configuration classes
  - Added `PynencBuilder.logging()`, `logging_colors()`, `logging_stream()`, and `logging_format()` methods for configuring logging options via the builder.
  - Added robust plugin method chaining and cleanup mechanisms

- **Enhanced Invocation History and Context Tracking**:

  - Made `RunnerContext` mandatory for all status transitions, introducing `ExternalRunner` to track invocations registered outside Pynenc
  - Added parent runner tracking in `RunnerContext` for hierarchical execution visibility
  - Enhanced `InvocationHistory` to include parent invocation references and runner context
  - Added efficient time-range iteration methods (`iter_invocations_in_timerange`, `iter_history_in_timerange`) for timeline visualization
  - Improved logging context to display runner, task, and invocation information when available
  - Added `compact_log_context` configuration option to reduce lenght of logging messages (default: True)

- **Test Coverage for ArgCache Implementations**:

  - Added `test_arg_cache_all_instances.py` to directly test abstract methods (`_store`, `_retrieve`, `_purge`) for all arg_cache implementations using the `app_instance` fixture.

- **Improved Argument String Representation**:

  - Enhanced argument string formatting for better debugging and logging of task parameters.

- **New Exception: InvocationOnFinalStatusError**:

  - Introduced `InvocationOnFinalStatusError` exception, raised when attempting to modify the status of an invocation that is already in a final state within the orchestrator.

- **New Invocation Status: Resumed**:

  - Added `Resumed` status to explicitly track the PAUSED-RESUME cycle in runners like the process runner, where processes executing invocations that wait for other invocations can be paused and resumed.

- **Concurrency Control Task Saturation Prevention**:

  - Added safeguards to prevent unbounded task accumulation when tasks are repeatedly triggered while blocked by running concurrency limits (e.g., cron jobs triggering tasks faster than they can execute).
  - Introduced `CONCURRENCY_CONTROLLED_FINAL` status for invocations permanently blocked by concurrency control, preventing continuous rerouting.
  - Added `reroute_on_concurrency_control` configuration option (defaults to `False`) to control whether concurrency-blocked tasks should be rerouted or marked as final.
  - Updated orchestrator logic to check task configuration before rerouting concurrency-controlled invocations.
  - Added comprehensive tests validating both rerouting and non-rerouting behavior for concurrency-controlled tasks.

- **Retry Logic for SQLite Connection**:

  - Implemented retry logic in SQLite connection handling to improve reliability and handle transient connection issues.

- **Multiton Pattern for Cross-Process App Consistency**:

  - Introduced `Pynenc._instances: ClassVar[dict[str, Pynenc]]` multiton registry to ensure a single app instance per `app_id` within each process.
  - Added `_new_pynenc` as the pickle reconstructor: pre-registers the instance in `_instances` and performs minimal initialisation _before_ returning to pickle for state deserialisation, preventing module re-imports from creating a second instance with a different configuration.
  - `__setstate__` re-registers the fully restored instance via `ConfigPynenc` resolution so the multiton entry is always up-to-date after unpickling.

- **Migration from Poetry to UV**:

  - **BREAKING CHANGE**: The project has migrated from Poetry to [UV](https://github.com/astral-sh/uv) for dependency management, versioning, and builds.
  - All workflows, Makefile targets, and development instructions now use UV.
  - The `pyproject.toml` format is now PEP 621-compliant and compatible with UV.
  - See updated documentation for new development and release commands.

- **Pynmon Invocations Pagination and UI Improvements**:

  - Added pagination to invocations list route to handle large numbers of tasks efficiently
  - Added refresh functionality to Apply Filters button on timeline
  - Added "Zoom to Timeline" button on invocation details page
  - Added comprehensive tests for pagination functionality

- **JsonSerializable Protocol for Custom JSON Serialization**:

  - Introduced `JsonSerializable` protocol for lightweight, explicit JSON serialization of domain objects
  - Added `to_json()` and `from_json()` methods for full round-trip serialization without external dependencies

### Changed

- **Redis Extraction to Plugin**:

  - **BREAKING CHANGE**: Redis is no longer included in the core Pynenc package
  - Redis functionality has been extracted to a separate `pynenc-redis` plugin package
  - Existing Redis-based applications will need to install `pynenc-redis` separately
  - Redis configuration and functionality remains unchanged once the plugin is installed

- **Orchestrator Architecture Optimization**:

  - **BREAKING CHANGE**: Orchestrator now works exclusively with invocations, call and task IDs
  - Objects are only serialized in the state backend to keep orchestrator lightweight
  - Runners are now more lightweight as they retrieve invocations from state backend only when necessary
  - Reduced memory consumption throughout Pynenc by using invocation_id in control structures
  - Removed state backend dependencies from orchestrator integration tests

- **Serializer**:

  - Default serializer changed from JSON to `jsonpickle` to preserve Python object types (e.g., NamedTuple) when persisting state and results.
  - Added `JsonPickleSerializer` implementation using the `jsonpickle` library.
  - Security note: `jsonpickle` can reconstruct arbitrary Python objects on deserialization — use it only for trusted, internal persistence (local state backends).

- **Plugin-Based Backend Selection**:

  - Backend selection now uses plugin discovery mechanism
  - Enhanced `PynencBuilder` to support plugin-based backend configuration
  - Improved error messages when required plugins are missing

- **Move Redis to a plugging**:

  - The Redis-related backend implementations were moved out of the core repository into plugin packages to simplify core distribution.
  - For testing process-compatible (non-memory) runners we recommend using a shared SQLite-backed state backend to enable cross-process coordination without adding external dependencies to the core.

- **Builder Architecture**:

  - Modified builder to support dynamic method registration from plugins
  - Added validation system for plugin-provided configuration
  - Enhanced builder to gracefully handle missing plugin dependencies

- **Removed set_invocations_status Method**:

  - Removed `set_invocations_status` to handle only one invocation at a time, as individual checks are required and not suitable for batch processing.

- **Removed Pause-Resume for ThreadRunner Invocations**:

  - Eliminated pause-resume functionality for invocations in ThreadRunner, as threads are not subprocesses and cannot be truly paused; this prevented issues where final invocations were incorrectly overwritten with `Resumed` status due to timing mismatches between waiting threads and status updates.

- **Simplified MockPynenc for Testing**:

  - Streamlined `MockPynenc` by removing manual definitions and automatically mocking only the abstract methods of Pynenc base classes, improving test maintainability and reducing boilerplate.
  - Component properties (`orchestrator`, `broker`, `state_backend`, `client_data_store`, `trigger`, `serializer`) are overridden in `MockPynenc` to return `Any`, allowing tests to call `.return_value`, `.side_effect`, and `.assert_called_*` without `# type: ignore` noise.

- **Lazy Property Initialization for App Components**:

  - Replaced `@cached_property` with explicit `@property` backed by private `_field: Type | None` attributes for all app components (`orchestrator`, `broker`, `state_backend`, `serializer`, `client_data_store`, `trigger`, `runner`).
  - Added `_reset_cached_components()` to clear all component references atomically, called on construction and after pickle restoration, simplifying test isolation and multiton semantics.

- **Consistent `ConfigPynenc` Resolution in Pickle Methods**:

  - `__reduce__`, `__getstate__`, and `__setstate__` no longer inject `app_id` manually into `config_values`; `ConfigPynenc` is the single source of truth, resolving `app_id` from `config_values`, `config_filepath`, or environment variables consistently throughout the pickle round-trip.

- **Add Pr validation, fix release drafter, improve release workflow**

  - PR validation workflow to ensure PR descriptions meet quality standards for automated release notes
  - Validates conventional commit format with minimum description length
  - Warns about missing labels for better release notes categorization
  - Commit message validation via pre-commit hooks to enforce conventional commit format
  - Release Drafter integration for automated release note generation from merged PRs

- **Broker handles invocation_ids instead of entire invocations**:

  - Broker do not deal with serialization of Invocations, it only distributed invocation_ids
  - The orhcestrator will ensure the invocation is stored in the state backend
  - On Future implementations of queues and priorities, the orchestrator will forward the required data to the broker,
    instead of the broker using an instance of an invocation to get data relevant for queueing and priorizing.

- **Core Task Refactor and Lazy Trigger Registration**:

  - Refactored core task registration to support lazy loading and ensure proper initialization in distributed runners.
  - Improved `Task.from_id` to dynamically register core tasks when resolving `CoreTaskFunction`.
  - Added lazy trigger registration mechanism to defer backend operations until runner startup.
  - Enhanced `BaseRunner` to import trigger modules and register deferred triggers during initialization.
  - Updated `Pynenc.__getstate__` and `__setstate__` to handle deferred trigger tasks properly.
  - Improved test coverage for core task registration and lazy trigger loading.

- **Logging**:

  - Introduced `contextvars`-based logging context that automatically injects `runner_id`, `task_id`, and `invocation_id` into log messages without requiring explicit logger adapters
  - Unified context display showing `[runner:id task:id inv:id]` prefix when context is available

- **Cycle detection**: Simplified cycle handling — `CycleDetectedError.from_cycle` now accepts a list of call ids and orchestrators return call-id lists (reduces coupling with `Call` objects).

### Fixed

- **MemBroker FIFO Fix**:

  - Fixed MemBroker to use FIFO (First In, First Out) ordering instead of FILO (First In, Last Out), ensuring correct task processing order.

- **ProcessRunner Retry Status Error Handling**:

  - Fixed a bug in `ProcessRunner._on_stop` where attempting to set an invocation to `RETRY` would raise an error if the invocation was already in a final status.
  - Now safely ignores errors when killing processes and updating invocation status, ensuring clean shutdown and preventing unnecessary exceptions.

- **Multiprocessing Initialization Consistency**:

  - Centralized multiprocessing start method configuration in a shared utility module.
  - Ensured all runners (`MultiThreadRunner`, `ProcessRunner`, `PersistentProcessRunner`) use a single, idempotent setup for the `spawn` method.
  - Prevented duplicate or missing multiprocessing configuration, improving cross-platform reliability (especially on macOS and under debuggers).

- **Cross-Process Config Propagation with Spawn-Based Runners**:

  - Fixed a bug where child processes spawned by `ProcessRunner` or `PersistentProcessRunner` created new `Pynenc` instances with a fresh SQLite DB path instead of reusing the one from the parent process.
  - Root cause: during pickle deserialisation `Task.__setstate__` triggered a module re-import; because the multiton was empty at that point, the re-imported module-level `PynencBuilder` call created a second instance with a different temp path.
  - The fix is the early registration of the reconstructed instance in `_instances` inside `_new_pynenc`, before pickle restores the state dict, so the re-import finds the correct instance and returns it unchanged.

- **DisabledTrigger**: Triggering it's a core functionality and cannot be disabled, the option has been removed.

- **Triggering cron**: Fixed a bug on the Cron Trigger validation and execution that prevented some valid cron triggers to run.

- **ArgCache size handling**: Added `max_size_to_cache` configuration and enforcement in `BaseArgCache` to avoid storing oversized arguments in backends (default `0` = no limit). Tests were added to validate behavior and prevent backend document-size errors.

- **State Backend Serialized Arguments Regression Tests**:

  - Added regression tests for empty and non-empty serialized arguments round-trips in invocation storage
  - Guards against plugins that incorrectly handle missing `arguments` field (e.g., MongoDB plugin KeyError bug)
  - Ensures all state backend implementations properly preserve task arguments on store and retrieve

- **Log Explorer Improvements**:

  - Fixed HTML corruption in bracket-linked runner IDs by preventing regex matches inside HTML attributes
  - Added `data-runner-id` attributes to runner chips for consistent hover-based lane highlighting across all timeline views
  - Redesigned REFERENCES panel as compact entity cards grouped by invocation/runner with status badges and detail labels
  - Added batch fetching of extra invocation details from message body entity refs for complete status/task information
  - Fixed SVG mini-timeline to use native pixel width (2000px) instead of responsive scaling, matching main timeline aspect ratio
  - Added task ID display in invocation detail panel when clicking SVG invocation bars

- **Updated Documentation**

  - Revised Use Case 7 documentation to focus on `JsonSerializable` protocol for custom JSON serialization instead of generic extensibility

- **For Redis Users**: Install the Redis plugin to maintain existing functionality:

  ```bash
  pip install pynenc-redis
  ```

- **For MongoDB Users**: Install the new MongoDB plugin:

  ```bash
  pip install pynenc-mongo
  ```

- **Code Changes**: No changes required to existing code once appropriate plugins are installed

### Technical

- **Backward Compatibility**: Existing code remains functional with appropriate plugin installation
- **Plugin Interface**: Standardized interface for all backend implementations
- **Discovery Mechanism**: Automatic plugin discovery and registration system
- **Builder Extensions**: Plugin methods can extend builder functionality seamlessly

## [0.0.24] - 2025-06-07

### Added

- **Comprehensive Pynmon Design Guidelines**:

  - Created detailed HTML/CSS instructions document to prevent UI issues from recurring
  - Established anti-duplication patterns and template structure rules
  - Defined compact typography hierarchy and spacing classes
  - Added validation checklist for template development
  - Workflow hierarchy visualization in Pynmon interface
  - Sub-workflow monitoring and parent-child relationship mapping
  - Unified button and typography system across all templates

- **Workflow Monitoring System**:

  - Added workflow information storage when tasks run
  - Implemented `get_all_workflow_types()`, `get_all_workflow_runs()`, and `get_workflow_runs()` methods in state backends
  - Created workflow views for pynmon monitoring interface with list, detail, and runs pages
  - Complete Pynmon UI coherence with consistent styling

- **Enhanced Pynmon Monitoring Interface**:
  - Replaced timeline with SVG-based visualization showing invocations and state transitions across runners
  - Added "View in Timeline" functionality with timeline icon links across invocation views
  - Refactored codebase for improved readability and maintainability
  - Enhanced call detail view with cleaner UX, full invocation IDs, and improved metadata display
  - Complete visual redesign with minimalist, professional aesthetic
  - Dark navigation menu with light content area for optimal contrast and readability
  - Material Design Icons integration replacing emoji icons for consistency

### Improved

- **User Interface Enhancements**:

  - Redesigned filter forms with compact, horizontal layouts and improved visual hierarchy
  - Enhanced table layouts with tighter row spacing and optimized column widths
  - Improved status badge system with distinct colors for all invocation states
  - Responsive grid layouts using Bootstrap for better mobile experience

- **HTMX Integration**:

  - Added partial template refresh for invocation tables to improve performance
  - Enhanced real-time updates without full page reloads
  - Better user experience with targeted content updates

- **Testing Infrastructure**:
  - Comprehensive integration test suite for pynmon web interface
  - Unit tests for view components and routing logic
  - Test fixtures and utilities for reliable UI testing
  - Browser debugging capabilities for development workflow

### Fixed

- **Critical Configuration Isolation Bug**: Fixed `ConfigTask` constructor that was mutating the original app configuration dictionary instead of creating a copy. This prevented task-specific configuration options from contaminating the global app configuration for subsequent tasks.

- **Redis Builder Configuration Logic**: Fixed `PynencBuilder.redis()` method to properly handle conflicting configuration parameters. Now raises `ValueError` when both `url` and `db` parameters are specified, and ensures `redis_url` takes precedence over individual connection parameters as documented.

- **Date Serialization**: Fixed serialization of workflow dates

- **Template Issues**:

  - Resolved duplicate headers in orchestrator overview
  - Fixed Material Icons implementation (replaced unsupported outlined variants)
  - Fixed title duplication in workflow detail views (title appearing twice)
  - Eliminated duplicate columns in workflow runs table (Workflow ID and Invocation ID showing same value)
  - Fixed invocation detail title duplication and empty arguments display
  - Fixed task detail title duplication and improved layout structure

- **Typography and Spacing**:

  - Reduced oversized title font sizes globally in Pynmon (from 1.5rem to 1.1rem)
  - Implemented comprehensive spacing reduction throughout Pynmon interface
  - Removed uppercase text transformations from table headers for better readability
  - Added compact CSS classes for consistent design system
  - Improved timeline styling with compact spacing for status displays

- **User Experience**:

  - Made invocation IDs clickable in workflow runs table for better navigation
  - Enhanced empty state handling with descriptive text instead of empty containers
  - Improved page title structure to avoid duplication between browser tab and content
  - Corrected filter tile background colors for proper visual differentiation
  - Improved status badge color mapping for better state distinction

- **Pynmon UI Simplification**:
  - Replaced custom pynmon typography and button systems with standard Bootstrap components
  - Removed complex unified design system (pynmon-btn-nav, pynmon-btn-toggle, pynmon-link-primary) in favor of consistent btn-sm Bootstrap classes
  - Simplified template structure by removing over-engineered workflow hierarchy displays
  - Streamlined navigation with standardized action buttons across all views
  - Removed sub-workflow monitoring views and complex workflow context displays
  - Eliminated custom CSS classes that duplicated Bootstrap functionality

### Technical

- **Code Quality**:
  - Structured CSS organization with CSS variables for maintainable theming
  - Improved template organization with reusable partial components
  - Enhanced error handling and user feedback in web interface

## [0.0.23] - 2025-04-19

### Added

- **Workflow System for Task Orchestration**:

  - Added `WorkflowIdentity` class for immutable workflow context tracking
  - Enhanced `BaseInvocation` to maintain workflow association for all tasks
  - Introduced `force_new_workflow` task option to always start a new workflow
  - Implemented parent-child workflow relationship tracking

- **Added workflow data and deterministic execution**:

  - Implemented `get_workflow_data` and `set_workflow_data` methods for key-value storage
  - Added `DeterministicExecutor` for managing deterministic operations in workflows
  - Introduced deterministic random, UUID, and time functions that replay consistently
  - Implemented deterministic task execution with result recording and replay

- **Workflow Context Propagation**:

  - Tasks now inherit workflow context from parent invocations
  - Integration with existing task serialization and execution infrastructure

- **App Discovery and Registration**:

  - Added `store_app_info` and `get_app_info` methods to state backends
  - Implemented `discover_app_infos` to discover registered apps in the system
  - Enhanced `AppInfo` class with module path and variable name information

- **Improved Monitoring Interface**:

  - Enhanced pynmon to support discovering apps without requiring direct app instance
  - Added app switching capabilities in the monitoring UI
  - Improved error handling with helpful configuration guidance
  - Added state backend configuration support via environment variables

- **Enhanced Task API**:

  - Added `wf` property to tasks for workflow context access
  - Implemented `WorkflowContext` class for workflow state management
  - Added methods for deterministic operations in workflows

- **Enhanced Task Configuration**:
  - Added `force_new_workflow` option in `ConfigTask` to create new workflows regardless parent
  - Maintained backward compatibility with existing task definitions

### Fixed

- **Critical Trigger System Bug Fixes**:

  - Fixed OR logic bug in `trigger_loop_iteration()` method where `break` statement was preventing OR triggers from executing multiple times
  - Improved trigger system integration with multiple runners to prevent race conditions
  - Enhanced trigger execution consistency across distributed environments

- **Enhanced Test Coverage**:
  - Added comprehensive test suites for trigger behavior validation
  - Created integration tests for OR/AND logic execution patterns
  - Improved test coverage for workflow deterministic operations and replay scenarios

## [0.0.22] - 2025-04-17

### Added

- **New Trigger System for Task Orchestration**:

  - Introduced a comprehensive trigger framework for declarative task scheduling and event-driven execution
  - Created `BaseTrigger` abstract class defining core trigger functionality
  - Implemented memory-based (`MemTrigger`), Redis-based (`RedisTrigger`), and disabled (`DisabledTrigger`) trigger backends
  - Added `TriggerBuilder` to construct triggers using a fluent API
  - Extended `PynencBuilder` to support configuring trigger backends with `trigger(mode)` method

- **Diverse Trigger Conditions**:

  - **Cron-based Scheduling**: Schedule tasks using standard cron expressions
  - **Event-driven Execution**: Trigger tasks in response to system events
  - **Task Status Changes**: React to task transitions between states (pending, running, completed)
  - **Result-based Triggers**: Execute tasks based on the output of other tasks
  - **Exception Handling**: Trigger recovery or fallback tasks when exceptions occur
  - **Composite Conditions**: Combine multiple conditions with AND/OR logic

- **Argument Handling for Triggered Tasks**:

  - Added `ArgumentProvider` system to dynamically generate parameters for triggered tasks:
    - Support for static argument values defined as dictionaries
    - Support for callable providers that generate arguments based on trigger context
    - Context-aware generation using source task arguments, results, and status
  - Implemented conditional argument filtering mechanisms:
    - `ArgumentFilter`: Filter task execution based on original task arguments
    - `ResultFilter`: Conditionally trigger tasks based on specific result values
    - Event payload filtering for selective event-based execution
  - Each filter supports both static dictionary matching and dynamic callable functions:
    - Dictionary filters check for exact value matches in arguments/results/payloads
    - Callable filters support complex logic (e.g., pandas DataFrame operations)
  - Developed context-aware argument extraction from events and task results

- **Configuration Infrastructure**:

  - Added `config_trigger.py` with comprehensive trigger-related settings
  - Created trigger-specific Redis key management in `redis_keys.py`
  - Extended application configuration to support trigger backends
  - Integrated trigger system with existing runner and orchestrator components

- **Comprehensive Test Coverage**:

  - Unit tests for each condition type and the trigger base classes
  - Integration tests validating end-to-end trigger functionality with Redis
  - Tests for multi-runner scenarios and complex trigger chains
  - Validation tests for argument extraction and transformation

- **Documentation**:

  - Added comprehensive usage guide for Trigger System (Use Case 10)
  - Detailed examples of cron-based scheduling, event-driven task execution, result-based triggers

### Changed

- Enhanced `BaseOrchestrator` to integrate with trigger system
- Updated runner classes to process trigger-initiated tasks
- Extended core `Pynenc` app class to support trigger registration and management
- Improved utility functions in `import_tools.py` and `subclasses.py` for better type handling

## [0.0.21] - 2025-03-24

### Added

- **New Web-Based Monitoring System**:

  - Introduced a comprehensive web interface for monitoring Pynenc applications.
  - Provides real-time visibility into tasks, invocations, calls, orchestration, and broker status.
  - Detailed views for task configuration, invocation history, arguments, and results.
  - Status-based filtering for invocations with color-coded indicators.
  - Interactive dashboard with HTMX-powered dynamic updates.

- **CLI Monitor Command**:

  - Added `pynenc monitor` subcommand to start the monitoring web application.
  - Automatic dependency checking to ensure required packages are installed.

- **Task Registry and Lookup**:

  - Added `app.tasks` property to access all registered tasks in a Pynenc application.
  - Implemented `app.get_task(task_id)` method for efficient task lookup by ID.
  - Tasks are now automatically registered when decorated with `@app.task`.
  - Serialization support for task registry to maintain state across process boundaries.

- **Enhanced PynencBuilder**:

  - Added missing `app_id()` method to PynencBuilder for more complete configuration options.
  - Improved documentation and example usage in method docstrings.

- **Optional Dependencies**:

  - Added monitoring extras to package dependencies for easier installation.
  - Web monitoring functionality requires additional dependencies: fastapi, jinja2, uvicorn, and python-multipart.
  - These can be installed via `pip install pynenc[monitor]` or `poetry install --with monitor`.

- **Enhanced Redis Connection Management**:

  - Added robust connection handling with automatic reconnection capability
  - Implemented configurable retry mechanism with exponential backoff
  - Added socket timeouts and health check intervals for connection stability
  - Created connection manager that properly handles connection resets and errors
  - Improved resilience against "Connection reset by peer" errors

- **Batch Processing for Task Parallelization**:

  - Added batch processing for `parallelize()` operations
  - Implemented batch routing in orchestrator via new `route_calls()` method
  - Added Redis pipeline-based batch operations for significant performance improvements
  - Added configurable `parallel_batch_size` for tuning performance
  - Reduced Redis network operations when parallelizing many tasks
  - Optimized registration and routing of large numbers of tasks
  - Added modular batch processing throughout the stack (broker, orchestrator, state backend)
  - Improved performance for high-volume task creation
  - Added cache key passthrough in arg_cache to prevent re-serialization of already cached values

- **Enhanced Redis Performance and Reliability**:

  - New Redis connection pool to efficiently reuse connections
  - Added InvocationIdentity for BaseInvocation to freeze only critical parameters and enable efficient caching
  - Implemented ThreadPoolExecutor in RedisOrchestrator to process pending status updates asynchronously
  - Added orchestrator methods `filter_final` and `filter_by_status` to efficiently filter invocations in batches
  - Improved DistributedInvocation with status caching to reduce Redis queries

- **Performance Testing and Analysis**:
  - Added Redis degradation tests to verify runner performance under high load conditions
  - Enhanced Redis debug client with summaries, tables, and call stack tracing for slow operations

### Changed

- **Redis Configuration Parameters**:

  - Added new configuration options: `socket_timeout`, `socket_connect_timeout`,
    `health_check_interval`, and `max_connection_attempts`
  - Enhanced docstrings with detailed parameter descriptions
  - Existing Redis connections now use connection pooling and health checks by default

- **Task Parallelization Performance**:

  - Improve task parallelization to use batch processing when possible
  - Optimized Redis operations to minimize network round-trips during task parallelization

- **Optimized Parallel Processing with Common Arguments**:

  - Added pre-serialization for common arguments in `Task.parallelize()` to improve performance with shared data
  - New `PreSerializedCall` class for optimized batch operations with shared and large arguments
  - Modified `direct_task` to support common argument optimization
  - Improved Redis key management with batched purge operations
  - Added `redis_debug_client` for performance analysis of Redis operations

- **Changes on StateBackend**:

  - Modified `upsert_invocation` to be synchronous, ensuring completion before routing new invocations

- **Fixes on Runners**:
  - Improved thread runner performance with optimized polling mechanisms
  - Fixed race conditions in process waiting and synchronization
  - Enhanced PersistentProcessRunner shutdown process for cleaner termination

### Fixed

- Fixed issue with Redis connections being reset during high traffic periods
- Improved error handling in views to gracefully handle connection failures
- Added timeouts to prevent operations from hanging indefinitely on connection issues
- Fixed serialization issue with JsonSerializer converting tuples to lists in args/kwargs
- Fixed `filter_by_key_arguments` in the memory orchestrator for serialized tasks

## [0.0.20] - 2025-03-21

### Added

- **New `PynencBuilder` for Enhanced Configuration**:
  - Introduced a fluent, chainable builder pattern for configuring Pynenc applications, replacing direct `Pynenc()` instantiation in examples and documentation.
  - Supports configuration of Redis/memory backends via `redis(url, db)` and `memory()`.
  - Offers multiple runner types: `multi_thread_runner(min_threads, max_threads, enforce_max_processes)`, `persistent_process_runner(num_processes)`, `thread_runner(min_threads, max_threads)`, `process_runner()`, and `dummy_runner()`.
  - Configures serializers with `serializer(name)` supporting shortnames (`json`, `pickle`) and full class names.
  - Adds fine-grained argument logging control with `hide_arguments()`, `show_argument_keys()`, `show_full_arguments()`, and `show_truncated_arguments(truncate_length=32)`, underpinned by `argument_print_mode(mode, truncate_length)`.
  - Enhances concurrency management with `concurrency_control(running_concurrency, registration_concurrency)`, accepting both strings and `ConcurrencyControlType` enums.
  - Includes additional utilities: `dev_mode(force_sync_tasks)`, `logging_level(level)`, `runner_tuning(...)`, `task_control(...)`, `max_pending_seconds(seconds)`, and `custom_config(**kwargs)`.
  - Validates memory component compatibility with runners via `_validate_memory_compatibility()`.
  - Comprehensive test suite covering all builder methods, including edge cases and enum validations.

## [0.0.19] - 2025-03-19

### Added

- **New `direct_task` Decorator**:
  - Introduced a new decorator `direct_task` in `Pynenc` that wraps the existing `task` decorator to provide a simpler interface for task execution.
  - Unlike `task`, which returns an invocation object, `direct_task` returns the result directly:
    - For synchronous functions, it waits and returns the result immediately.
    - For async functions, it returns an awaitable that resolves to the result.
  - Supports parallel execution with optional `parallel_func` (generates arguments for parallel tasks) and `aggregate_func` (combines results into a single value).
  - Inherits all options from `task` (e.g., `max_retries`, `retry_for`, `call_result_cache`), ensuring full compatibility with existing task configuration.
  - Example usage:

```python
    @app.direct_task
    def add(x, y):
        return x + y
    result = add(1, 2)  # Returns 3 directly

    @app.direct_task(parallel_func=lambda _: [(i, i+1) for i in range(5)], aggregate_func=sum)
    async def parallel_add(x, y):
    return x + y
    result = await parallel_add(0, 0)  # Returns 25 (sum of parallel results)
```

- **Comprehensive Tests for `direct_task`**:
- Added a new test file `tests/unit/task/test_direct_task.py` with full coverage for the `direct_task` decorator.

### Changed

- **Enhanced `ConcurrentInvocation` to Support Async Tasks**:
- Updated the `run` method in `ConcurrentInvocation` to use `run_task_sync`.
- Previously, async tasks were called directly without awaiting, returning a coroutine object. Now, `run_task_sync` detects async functions and runs them in a new event loop, ensuring the result is returned correctly.
- This fix ensures that `direct_task` and `task` decorators work seamlessly with async tasks in development environments (when `dev_mode_force_sync_tasks` is enabled), aligning its behavior with `DistributedInvocation`.

- Increased test coverage for `pynenc.util.import_app`.
- Increased test coverage for `pynenc.runner.persistent_process_runner`.

### Fixed

- **Corrected Async Task Execution in `ConcurrentInvocation`**:
- Fixed an issue where async tasks in a `ConcurrentInvocation` (used in dev mode) returned coroutine objects instead of results, breaking the `direct_task` decorator's promise of direct result return.
- The fix ensures compatibility with both sync and async tasks, improving reliability in test and development scenarios.

## [0.0.18] - 2025-03-06

### Added

- **Full support for asynchronous task execution and result retrieval**:

  - Introduced `async_result()` for **awaiting individual task results**.
  - Introduced `async_results()` for **awaiting multiple task results in parallel**.
  - Enabled **async group invocations** using `parallelize().async_results()`.

- **File Path Support in `find_app_instance`**: Enhanced `pynenc.util.import_app.find_app_instance` to support loading a `Pynenc` instance from a file path (e.g., `path/to/app.py`) in addition to module paths. The function now detects file paths using `os.path.sep` or `.py` extension, loads the module with `spec_from_file_location`, and adjusts `sys.path` for relative imports.
- **Enhanced `sys.path` Handling in `find_app_instance`**: For file paths, now adds the inferred project root (three levels up from the file) to `sys.path`, enabling nested imports (e.g., `from core.params.config_helpers import load_settings`) to resolve correctly, aligning with tools like Uvicorn.
- **Comprehensive Tests for File Path Loading**: Added `tests/unit/util/test_import_app_filepath.py` with full test coverage for `find_app_instance` file path functionality, including:
  - Successful loading with and without `.py` extension.
  - Error handling for nonexistent files, invalid module specs, and missing `Pynenc` instances.
  - Type hints for static type checking with `mypy`.
- **CLI Test for File Path Config**: Added `test_cli_show_config_with_file_path` to `tests/unit/cli/test_config_cli.py` to verify the CLI command `pynenc --app <file_path> show_config` loads and displays configuration from a file path.

- **PersistentProcessRunner**:
  - Introduced a new runner that maintains a fixed pool of persistent worker processes which continuously poll for invocations and execute them sequentially.
  - Workers receive shared communication arguments (via a managed dictionary passed in `runner_args`) to report waiting states, allowing the parent process to signal processes with SIGSTOP/SIGCONT.
  - This design reduces process startup overhead under heavy load and provides a more celery-like worker model for CPU-bound tasks.

### Tests

- **New unit tests for async result handling**:

  - Verified that `async_waiting_for_results()` correctly delegates to `_waiting_for_results()`.
  - Ensured that external invocations in `DummyRunner` use `time.sleep()` as expected.
  - Added tests for `async_result()` and `async_results()` behavior with **delayed and failing invocations**.

- **New integration tests for async execution**:

  - Full coverage of async task execution including:
    - **Simple async tasks**
    - **Async sleep-based tasks**
    - **Tasks raising exceptions**
    - **Tasks with async dependencies**
    - **Cycle detection in async tasks**
  - Group invocation tests verifying **async parallel execution**.

- **Enhanced test isolation in `conftest.py`:**

  - **Before**: Mocks were defined at the class level, leading to **state sharing** across tests.
  - **Now**: Each mock method is encapsulated **within the instance**, preventing **unexpected state persistence** in parallel test runs.
  - **Improved MockPynenc instantiation** to ensure each test gets **a fresh, isolated instance**.

- **Renamed `SynchronousInvocation` to `ConcurrentInvocation`:**

  - **Why?** The term _Synchronous_ was misleading since the class is designed for **concurrent execution**, not strictly _blocking synchronous_ execution.
  - **What changed?**
    - All references to `SynchronousInvocation` have been **replaced** with `ConcurrentInvocation`.
    - Code, documentation, and tests **updated accordingly** to reflect the new naming.
    - Ensured backward compatibility by **aliasing** `SynchronousInvocation` to `ConcurrentInvocation` (this will be removed in a future version).

- Added a unit test (`test_thread_start_failure`) that forces thread creation to fail and verifies that the invocation is correctly rerouted.
- Updated integration tests to cover asynchronous task execution, waiting, failure, dependency, and parallel performance.
- Added comprehensive performance tests to measure and validate task distribution efficiency.
- Implemented specific tests for the orchestrator's task acquisition mechanism.
- Added dedicated tests for the blocking control functionality to ensure proper invocation limits.
- Benchmarked runner performance under various load conditions.

### Changed

- Optimized `async_result()` to **improve polling efficiency** and reduce unnecessary orchestrator calls.
- Updated `async_waiting_for_results()` to **respect configurable sleep time** for better performance in distributed runners.

- Improved ThreadRunner error handling:

  - Wrapped thread creation in `runner_loop_iteration()` in try/except; on failure (RuntimeError), the offending invocation is requeued via `reroute_invocations`.
  - Enhanced cleanup of finished threads in the `available_threads` property by joining and removing them.
  - Clarified the use of `daemon=True` for threads (daemon threads won’t block process exit).
  - Slight adjustments to `_waiting_for_results` to continue polling the local final cache for dependency resolution.

- Updated ProcessRunner and MultiThreadRunner integration to support retrieving a shared cache when uninitialized.
- Improved argument cache purge logic to handle Manager.dict() shutdown cases gracefully.

- **Optimized `ThreadRunner` to poll local cache instead of pausing threads**:
  - **Before**: Used `threading.Condition` to pause threads in `_waiting_for_results`, relying on Redis status checks and condition notifications.
  - **Now**: Polls a local `OrderedDict` (`final_invocations`) to check for completed dependencies, reducing Redis queries and eliminating thread suspension overhead.
  - **Details**:
    - Removed `wait_conditions` and simplified `wait_invocation` to a `set` of collective dependencies.
    - Introduced `final_invocations` with a max size of 10,000 entries, evicting oldest entries when full.
    - Centralized status checks in `runner_loop_iteration`, populating the local cache and removing finalized invocations from `wait_invocation`.
    - Updated `_waiting_for_results` to poll the cache with a configurable sleep time (`invocation_wait_results_sleep_time_sec`), resuming tasks when all dependencies are final.
  - **Impact**: Improves performance by avoiding context switches, though it may slightly increase CPU usage due to polling. Memory is bounded by the cache size limit.

### Fixed

- **RedisOrchestrator Blocking Control**: Fixed an issue where the orchestrator was processing more invocations than requested, causing some runners to receive tasks they weren't executing. This improves resource allocation and prevents task queue overflow.

- **Fixed runner reference update in subprocesses:**

  - When a MultiThreadRunner spawns a ThreadRunner in a subprocess, the ThreadRunner now explicitly resets `app.runner` to itself.
  - This ensures that tasks executed within the subprocess use the correct runner instance, eliminating spurious warnings from `waiting_for_results`.

## [0.0.17] - 2025-03-04

### Fixed

- Handle broken pipe errors during MultiThreadRunner shutdown
- Prevent crashes when cleaning up shared state after manager shutdown
- Add safe removal of process state from manager dictionary

### Added

- Argument caching system for large serialized arguments:

  - Configurable size threshold for caching (default 1KB)
  - Multiple caching strategies: identity, hash, fingerprint, and content
  - Storage implementations:
    - Redis-based for distributed caching
    - Memory-based for development/testing
    - Disabled option for bypassing caching
  - LRU cache with configurable size for local caches

- New task configuration options:

  - `call_result_cache`: Enable reuse of previous results
  - `disable_cache_args`: Specify arguments to exclude from caching

- Runner-level shared cache:

  - Process-safe managed dictionary for sharing data
  - Automatic fallback to local cache when runner isn't available
  - Shared storage across all invocations in same machine
  - Optimized for large serialized arguments

- Configurable argument string representation:
  - Multiple display modes (FULL, KEYS, TRUNCATED, HIDDEN)
  - Configurable truncation length
  - Security-focused option to hide argument values
  - Per-application configuration control

### Changed

- Enhanced argument serialization with caching
- Improved memory efficiency by sharing cache across processes
- Optimized large argument handling in distributed tasks
- Improved Redis broker efficiency using BLPOP with configurable timeout
- Reduced CPU usage in message queue polling by eliminating continuous polling

### Documentation

- Added Use Case 9: Argument Caching guide with:
  - Basic usage examples with numpy arrays
  - Configuration options in pyproject.toml
  - Cache control mechanisms per task
  - Backend selection guidelines
  - Performance optimization tips
  - Cache sharing explanations
  - LRU cache management details

## [0.0.16] - 2025-03-02

### Added

- Millisecond precision to log timestamps.
- Colored output for logs using ANSI color codes.
- Comprehensive performance testing framework:
  - Support for different runner types (Thread, Process, MultiThread).
  - Automated test configuration based on runner type.
  - Performance metrics collection and analysis.
  - Environment-aware test parameters.
- Automated PR test releases to TestPyPI:
  - Version format: `{version}rc{run_number}.pr{pr_number}`.
  - Automatic deployment on PR creation and updates.
  - PR comments with installation instructions.
  - Skip existing versions to handle multiple PR updates.
- Direct log testing with `capture_logs` utility in tests
  - Support for colored output in test assertions
  - No dependency on pytest's caplog fixture
  - Automatic cleanup with context manager

### Changed

- Improved logging format with colored level names and prefixes.
- Restructured performance tests for better maintainability.
- Enhanced test assertions with detailed performance data.

## [0.0.15] - 2025-02-28

### Added

- Comprehensive Makefile for development tasks.
  - Test execution, coverage reporting, and Docker Redis container management.
- Updated CONTRIBUTING.md with development workflow details.

### Fixed

- Redundant orchestrator notification in `DistributedInvocationGroup.results` to avoid unnecessary Redis calls.

## [0.0.14] - 2025-02-28

### Added

- Centralized `redis_client` utility for consistent Redis connection handling.
  - Support for both URL-based and parameter-based connections.
  - Comprehensive test coverage for Redis client creation.

### Fixed

- Handling of empty Redis credentials now properly treats them as `None`.

## [0.0.13] - 2025-02-28

### Added

- `MultiThreadRunner` class to manage multiple `ThreadRunner` instances across processes.
  - Process-level task distribution and dynamic scaling.
  - Process lifecycle management including idle detection and cleanup.
  - Configuration options:
    - `max_threads`: Override default threads per process (default: 4).
    - `min_processes`: Minimum number of processes (default: 1).
    - `max_processes`: Maximum processes (defaults to CPU count).
    - `idle_timeout_process_sec`: Time before terminating idle processes (default: 4s).
    - `enforce_max_processes`: Flag to maintain max processes count (default: False).
- Broker enhancements:
  - Added `count_invocations()` to `BaseBroker` for efficient queue size checking.
- ThreadRunner improvements:
  - Configurable `min_threads` and `max_threads` settings.
  - Optimized thread management when running under `MultiThreadRunner`.

## [0.0.12] - 2025-02-25

### Changed

- Relaxed dependency version pins for redis and pyyaml to improve compatibility.

## [0.0.11] - 2025-02-25

### Changed

- Relaxed dependency version pins (redis and pyyaml) and adjusted constraints in `pyproject.toml` for better integration.

## [0.0.10] - 2024-03-15

### Changed

- Refactored the configuration module to use the external package `pynenc.cistell`.

## [0.0.9] - 2024-02-07

### Changed

- Specified available options in the task decorator for improved code clarity.
- Added unit tests to ensure synchronization between `ConfigTask` and task decorator parameters.

## [0.0.8] - 2024-02-05

### Changed

- Added tests to verify changelog sync with the pynenc version.
- Made minimal changes in the documentation.

## [0.0.7] - 2024-02-04

### Changed

- Improved documentation and updated README.md.

## [0.0.6] - 2024-02-02

### Changed

- Use autodoc2 for automatic documentation using Sphinx and Myst markdown formats
- Refactor all the docstrings in markdown and sphinx syntax
- Improve README.md adding detailed informatino
- Adding Pynenc logo to the docs
- Move all the docs files to md format
- Using absolute imports (required by autodoc2)
- Adding new tests for get_subclasses (requires imports in module `__init__`)

## [0.0.5] - 2024-01-12

### Changed

- Enhanced exception handling for tasks in the `__main__` module.
  - Now raises a RuntimeError for tasks defined in `__main__`.
  - Updated serialization/deserialization in test/dev environments.
  - Revised task configuration arguments and logging in `dist_invocation`.

### Added

- New tests for exception handling and task ID generation.
- Documentation updates to reflect these changes.

## [0.0.4] - 2024-01-06

### Added

- Added a scripts section to `pyproject.toml` for the CLI executable.

## [0.0.3] - 2024-01-06

### Changed

- Renamed `MemRunner` to `ThreadRunner`.
- Implemented a command line interface for starting runners.

### Added

- Added configuration options for specifying subclasses.
- Introduced automatic task retry functionality.

## [0.0.2] - 2023-12-10

### Changed

- Fixed GitHub Actions configuration.
- Resolved bug in runners when only one thread was used globally.
- Fixed config inheritance issues and class/instance variables.

### Added

- Added timeouts to integration tests.

## [0.0.1] - 2023-12-10

### Added

- Initial development of GitHub Actions for testing and building the package.

The changelog documents the history of changes and version releases for Pynenc.
