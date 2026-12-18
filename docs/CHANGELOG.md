# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
the project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

- [0.7.0 — 2026-12-18](#v070)
  - [Added](#v070-added)
- [0.6.1 — 2026-12-16](#v061)
  - [Fixed](#v061-fixed)
- [0.6.0 — 2026-12-16](#v060)
  - [Added](#v060-added)
  - [Changed](#v060-changed)
- [0.5.0 — 2026-09-04](#v050)
  - [Added](#v050-added)
- [0.4.0 — 2026-08-19](#v040)
  - [Added](#v040-added)
  - [Fixed](#v040-fixed)
  - [Changed](#v040-changed)
- [0.3.0 — 2026-05-05](#v030)
  - [Added](#v030-added)
- [0.2.0 — 2026-05-05](#v020)
  - [Added](#v020-added)
  - [Changed](#v020-changed)
- [0.1.0 — 2026-05-04](#v010)
  - [Added](#v010-added)
  - [Changed](#v010-changed)
  - [Fixed](#v010-fixed)

## [0.7.0] — 2026-12-18 {#v070}

### Added {#v070-added}

- Added optional `Graph.run(output_sink=...)` streaming for terminal output
  tuples, so applications can persist or release items without accumulating
  them in `Graph.output`. Sinks may be callbacks or `GraphOutputSink`
  implementations.
- Added the neutral `ArtifactRef` type for sink-produced references. A sink
  can return references to include them in `GraphResult.output`, or return
  nothing to keep the result output empty.
- Added a stable `run_id` to each run and its `GraphProgress` and
  `GraphResult` snapshots. Progress output counts include streamed items,
  and sink errors are recorded as terminal-node errors.

## [0.6.1] — 2026-12-16 {#v061}

### Fixed {#v061-fixed}

- Custom and automatically derived node labels are now copied into
  `Graph.labels`, so `Graph.step`, progress snapshots, and observer updates
  consistently use the same human-readable text.
- Automatically derived labels no longer contain a leading space for
  private-style function names such as `_extract`.

## [0.6.0] — 2026-12-16 {#v060}

### Added {#v060-added}

- Added immutable, UI-independent `GraphProgress`, `NodeProgress`,
  `GraphError`, and `GraphResult` dataclasses for inspecting live and final
  execution state.
- Added thread-safe `Graph.snapshot()` polling with lifecycle status, current
  step, overall progress, terminal output count, per-node counters, timings,
  and structured node errors.
- Added `Graph.result`, exposing an immutable final snapshot and output after
  successful, failed, or cancelled runs.
- Added `GraphObserver.on_progress(progress)` for push-based status updates.
  The callback is emitted at run, node, consumed-item, produced-item, and
  error transitions.
- Added comprehensive public API docstrings and tests for waiting, running,
  completed, failed, and cancelled states in sequential and threaded mode.

### Changed {#v060-changed}

- `Graph.succeeded` now returns `False` for cancellation and node-level errors,
  in addition to graph-level failures.
- Existing observer callbacks remain backward compatible; progress snapshots
  are an optional additional callback.

## [0.5.0] — 2026-09-04 {#v050}

### Added {#v050-added}

**Convergent nodes — fan-in / batch aggregation step**

- New `yieldgraph.job.convergent` decorator marks a job function so the
  `Node`/`Graph.add_chain` machinery runs it **once for the entire
  upstream batch** (as a single `list[tuple[...]]` argument) instead of
  once per item — useful for a final aggregation node (e.g. grouping and
  writing out results) that needs to see every upstream item first.
- `Node` gained a `convergent: bool` constructor param/attribute and a
  `_run_convergent` helper; both `process()` (sequential) and
  `process_streaming()` (threaded) branch on it — sequential mode drains
  the whole input edge before calling the job once, threaded mode blocks
  until the upstream edge is closed.
- `Graph.add_chain` detects the marker on each job function and wires
  the corresponding `Node` as convergent automatically.
- Documented in the "Convergent nodes" guide (`docs/guides/patterns.md`)
  and the API reference (`docs/api/index.md`).
- New tests: `TestConvergent` (`test_job.py`), `TestConvergentProcess` /
  `TestConvergentProcessStreaming` (`test_node.py`), `TestConvergentChain`
  (`test_graph.py`, sequential + threaded end-to-end).

## [0.4.0] — 2026-08-19 {#v040}

### Added {#v040-added}

**`Graph.from_chain` — one-step construction for single-chain pipelines** (`315adb2`)

- New `Graph.from_chain(*job_functions, labels=(), initial_input=())` classmethod
  that builds a `Graph` and calls `add_chain` in one step, for the common case of
  a graph consisting of a single linear chain.
- 11 new tests in `TestFromChain` (`test_graph.py`) covering node/terminal
  creation, custom labels, `initial_input` forwarding, empty-args behavior, run
  output, and equivalence with manual `add_chain` construction (`1b97864`).
- `Graph` class docstring gained an "Examples" section showing `from_chain` as
  a shortcut for `Graph()` + `add_chain()`; the getting-started guide documents
  the same shortcut (`1b97864`).

### Fixed {#v040-fixed}

**Identity check in `add_chain`** (`315adb2`)

- `add_chain` now checks whether the graph instance was already prepended to
  `initial_input` using an identity check (`any(item is self for item in
  initial_input)`) instead of `self not in initial_input`. The previous `in`
  check invoked `__eq__` on every `initial_input` item, which raised
  `ValueError` for array-like items (e.g. pandas `DataFrame`/`Series`, numpy
  arrays) whose `__eq__` returns an array instead of a bool.
- Fixed a module docstring typo in `node.py` ("Edge  ueues" → "Edge queues").

### Changed {#v040-changed}

**Typing and lint cleanup** (`6365176`)

- Removed unused `List`, `Tuple`, and `Dict` imports from `typing` across the
  package.
- Reordered imports and `__all__` entries; fixed miscellaneous ruff warnings.

---

## [0.3.0] — 2026-05-05 {#v030}

### Added {#v030-added}

**`GraphObserver` — push-model callback interface** (`db61b14`)

- New `GraphObserver` base class in `graph.py` with four no-op methods:
  - `on_run_start(total_nodes)` — fired once before the first node starts.
  - `on_node_start(node_name, step, node_index, total_nodes)` — fired just
    before each node begins processing.
  - `on_node_end(node_name, step, node_index, total_nodes)` — fired just after
    each node finishes.
  - `on_run_end(succeeded, error)` — fired once after the entire run completes.
- `Graph.observer` attribute (`None` by default). Assign any `GraphObserver`
  subclass instance before calling `run()` to receive callbacks.
- Observer callbacks are wired into `_reset`, `_run_sequential`,
  `_run_threaded`, and `run()`. In threaded mode, node name and index are
  captured via default arguments so each thread reports correctly.
- `GraphObserver` exported from `graph.__all__` and the top-level package
  `__init__`.
- 16 new tests in `TestGraphObserver` (`test_graph.py`) covering callback
  order, correct arguments, threaded mode, and base-class no-ops (`7816dc5`).
- "Observer (push model)" subsection added to *Patterns & Recipes* guide with
  a full `LogObserver` example and a thread-safety note (`7816dc5`).

---

## [0.2.0] — 2026-05-05 {#v020}

### Added {#v020-added}

**`ENV` — live boolean properties** (`8d3c2de`, `201a3a7`)

- `ENV.THREADED` — boolean property; `True` when `YIELDGRAPH_THREADED` is set
  to a truthy value (`1`, `true`, `yes`). Evaluated at call time, so changes to
  `os.environ` are reflected immediately (important for tests).
- `ENV.LOG_TRACEBACK` — boolean property replacing the removed `LOG.TRACEBACK`
  field; reads `YIELDGRAPH_LOG_TRACEBACK` at access time.
- `ENV.LOG_DISABLED` — new boolean property; set `YIELDGRAPH_LOG_DISABLED=1` to
  suppress all library logging output. When `True`, `LoggingBehavior.log()`
  returns immediately without emitting anything.
- `ENV.THREADED_KEY`, `ENV.LOG_TRACEBACK_KEY`, `ENV.LOG_DISABLED_KEY` — class
  attributes exposing raw key strings for direct `os.environ` manipulation
  (e.g. in tests).
- `ENV.TRUEISH_VALUES` — tuple `('1', 'true', 'yes')` centralising the
  truthy-string logic used by all three properties.
- `LOG.__getitem__` — dictionary-style level lookup: `LOG['DEBUG']` → `10`,
  `LOG['TRACE']` → `5`. Raises `KeyError` for unknown names.
- `LOG.__call__` — reverse lookup by integer: `LOG(10)` → `'DEBUG'`.
  Raises `KeyError` for unknown numbers.
- `LOG.*_LEVEL` numeric constants — `LOG.TRACE_LEVEL` (5), `LOG.DEBUG_LEVEL`
  (10), `LOG.INFO_LEVEL` (20), `LOG.WARNING_LEVEL` (30), `LOG.ERROR_LEVEL`
  (40), `LOG.CRITICAL_LEVEL` (50).

**Documentation** (`70a07f5`)

- `node.py` module docstring: `.. warning::` block documenting that `async def`
  generators silently produce zero output and `async def` plain functions yield
  the coroutine object as a value. Points to threaded mode as the correct
  alternative for I/O concurrency.
- `job.py` module docstring: `.. note::` listing supported callable types and
  the two distinct async failure modes.
- *Patterns & Recipes* guide: new **"Async / asyncio — not supported"** section
  explaining both failure modes with code-level detail, the recommended
  `YIELDGRAPH_THREADED=1` workaround, and an `asyncio.run_in_executor` hint for
  callers already inside an event loop.

### Changed {#v020-changed}

- `_ENV_` converted from a `@dataclass(frozen=True)` of string constants to a
  plain class with `@property` accessors. All properties read `os.environ` on
  every access.
- `LOG.TRACEBACK` field removed; use `ENV.LOG_TRACEBACK` instead.
- `Graph._reset()`: `self._threaded = ENV.THREADED` replaces the inline
  `os.environ.get(…).lower() in (…)` expression.
- `node.py`: `LOG.TRACEBACK` → `ENV.LOG_TRACEBACK`; removed now-unused `LOG`
  import.
- `LoggingBehavior.log()` gains an early-return guard: `if ENV.LOG_DISABLED: return`.
- `LoggingBehavior.name_to_level()` removed; level resolution now done via
  `LOG.__getitem__`.
- `test_config.py` rewritten: dropped `TestNameToLevel`; added `TestLogGetItem`,
  `TestLogCall`, `TestENV` (all three properties, truthy/falsy, runtime changes),
  and `TestLoggingBehavior.test_log_disabled_silences_all_output`.
  Test count: 27 → 43.
- `test_graph.py`: `os.environ[ENV.THREADED]` → `os.environ[ENV.THREADED_KEY]`
  throughout.
- All stale `THREADED_ENV_VAR` and `LOG.TRACEBACK` cross-references removed from
  docstrings in `config.py`, `graph.py`, and `docs/guides/configuration.md`.
- *Configuration* guide `ENV` section rewritten to describe properties and key
  constants; added quick-reference table.

---

## [0.1.0] — 2026-05-04 {#v010}

First public release. The library was extracted from a monolithic `main.py` and
restructured as an installable package under `src/yieldgraph/`.

### Added {#v010-added}

**Core library**

- `Graph` — directed graph that owns and executes an ordered collection of
  `Node` objects. Supports sequential and threaded execution, cooperative
  cancellation, and fan-out branching via `add_chain`.
- `Node` — single processing step that pulls items from incoming `Edge` queues,
  runs its `Job`, and fans results to all outgoing edges. Exposes per-run counters
  (`n_consumed`, `n_produced`, `n_queued`), a `progress` fraction, and a
  caught-exception list (`errors`).
- `Job` — execution wrapper around any callable. Normalises plain functions and
  generator functions into a uniform, cancellable generator protocol via the
  module-level helpers `_as_generator` and `_wrap`.
- `Edge` — `deque`-based directed queue connecting two nodes. Added thread-safe
  `put`, `get`, and `close` methods backed by a `threading.Condition` for use
  in threaded pipelines.
- `LoggingBehavior` — mixin class providing consistent `log`, `log_trace`,
  `log_debug`, `log_info`, `log_warning`, `log_error`, `log_critical`, and
  `log_exception` methods. Automatically switches to `loguru` when available.
- `LOG` — frozen dataclass with typed constants for all log levels (`TRACE`,
  `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`) and the `TRACEBACK` flag.
- `ENV` — frozen dataclass exposing environment variable name constants
  (`YIELDGRAPH_THREADED`, `YIELDGRAPH_LOG_TRACEBACK`).
- `START_NODE_NAME` — sentinel string `'__START__'` that identifies the implicit
  pipeline entry edge.
- Custom `TRACE` log level (numeric `5`) registered with the standard `logging`
  module.

**Threaded execution mode**

- `Graph._run_threaded` — executes all nodes as concurrent daemon threads; seed
  edges are pre-filled and closed before threads start.
- `Node.process_streaming` — streaming variant of `Node.process` used in threaded
  mode; blocks on `Edge.get` until upstream data arrives then closes output edges
  on completion.
- `Edge.put` / `Edge.get` / `Edge.close` — thread-safe producer/consumer API.
- `YIELDGRAPH_THREADED` environment variable controls execution mode at runtime.

**Test suite** (168 tests across 4 modules)

- `tests/test_config.py` — 27 tests for `LOG`, `LoggingBehavior`, and
  `START_NODE_NAME`.
- `tests/test_job.py` — 27 tests for `Job`, `_as_generator`, and `_wrap`
  including cancellation and `running` flag behaviour.
- `tests/test_node.py` — 59 tests for `Node` construction, properties,
  `process`, `_run_one`, `_fan_out`, error collection, and cancellation.
- `tests/test_graph.py` — 55 tests for `Graph` construction, `add_chain`,
  sequential run, threaded run, fan-out, cancellation, and output collection.

**Documentation**

- MkDocs + Material site with GitHub Pages deployment via CI.
- Landing page with feature grid, Mermaid architecture diagram, and annotated
  quick-start.
- *Getting Started* guide — sources, transforms, tuple model, multi-step chains,
  output consumption.
- *Patterns & Recipes* guide — fan-out, `attach_to`, `initial_input`, error
  handling, cooperative cancellation, progress monitoring, threaded mode, node
  labelling, graph reuse.
- *Configuration* guide — environment variables, log levels, `LoggingBehavior`
  mixin, `ENV` and `LOG` constant objects.
- Full API reference auto-generated from docstrings via `mkdocstrings`.
- CI workflow (`.github/workflows/ci.yml`) — runs pytest and deploys docs to
  GitHub Pages on every push to `main`.

### Changed {#v010-changed}

- Restructured from a single `main.py` into a proper Python package under
  `src/yieldgraph/` with `__init__.py`, `config.py`, `edge.py`, `job.py`,
  `node.py`, and `graph.py`.
- Renamed internal symbols across `Node` and `Job` for clarity (e.g.
  `THREADED_ENV_VAR` -> `ENV.THREADED`).
- All docstrings rewritten to NumPy style with full parameter, return, and
  example sections.
- `Node.process` now accepts explicit `edges_in` / `edges_out` lists instead of
  reading from graph-level attributes.

### Fixed {#v010-fixed}

- `_ensure_tuple` helper extracted from `Node` so it can be tested and used
  independently; fixed edge case where a bare tuple value was double-wrapped.
- `Node._run_one` now correctly sets `graph.cancelled` on `KeyboardInterrupt`
  instead of re-raising, allowing the pipeline to exit cleanly.
- `Edge.get` correctly returns `None` when the edge is closed and empty,
  preventing consumer threads from blocking indefinitely.

---

[0.3.0]: https://github.com/j4ggr/yieldgraph/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/j4ggr/yieldgraph/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/j4ggr/yieldgraph/releases/tag/v0.1.0
