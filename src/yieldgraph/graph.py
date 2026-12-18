"""ETL pipeline graph that connects and runs a sequence of nodes.

A :class:`Graph` holds an ordered collection of
:class:`~yieldgraph.node.Node` objects connected by
:class:`~yieldgraph.edge.Edge` queues. Calling :meth:`Graph.run` 
(or the graph itself) drives each node in order: outputs of one node are
automatically routed to the inputs of the next.

Multiple independent chains can be attached to the same graph to create
fan-out or parallel branches.

Typical usage
-------------

```python
from yieldgraph import Graph

def source(graph):
    for item in [1, 2, 3]:
        yield item

def double(x):
    yield x * 2

g = Graph()
g.add_chain(source, double)
g.run()
print(g.output)   # → [(2,), (4,), (6,)]
```
"""

import threading
import uuid
from collections import defaultdict
from collections.abc import Callable
from time import monotonic
from typing import Any, Protocol

from .config import ENV, START_NODE_NAME, LoggingBehavior
from .edge import Edge
from .job import CONVERGENT_ATTR
from .node import Node
from .progress import ArtifactRef, GraphError, GraphProgress, GraphResult, NodeProgress


class GraphOutputSink(Protocol):
    """Protocol for objects that consume terminal graph output.

    Implement :meth:`write` to use an object as the ``output_sink`` of
    :meth:`Graph.run`. It is called once for every output tuple from a
    terminal node. The item is passed directly to the sink, so the sink
    may persist it and release its reference when ``write`` returns.

    A sink may return an :class:`~yieldgraph.progress.ArtifactRef` to
    include that reference in :attr:`Graph.result`. Other return values
    are ignored. Exceptions are recorded as errors on the terminal node
    and cause the graph result to be unsuccessful.

    In threaded mode, ``write`` may be called concurrently by multiple
    worker threads. Implementations that share mutable state must provide
    their own synchronization.

    """

    def write(
            self,
            item: Any,
            *,
            node_name: str,
            sequence: int,
            run_id: str,
            ) -> Any:
        """Consume one terminal output tuple.

        Parameters
        ----------
        item
            Normalized output tuple emitted by the terminal node.
        node_name
            Internal name of the terminal node.
        sequence
            One-based sequence number assigned to this output in the run.
            With threaded execution, sequence assignment is synchronized,
            but callbacks may finish in a different order.
        run_id
            Stable identifier shared by all progress and result snapshots
            for this run.
        """
        ...


class GraphObserver:
    """Base class for observing :class:`Graph` execution events.

    Subclass and override only the methods you need.  Every method has a
    no-op default, so partial implementations are safe.

    .. note::
        In threaded mode (``YIELDGRAPH_THREADED=1``),
        :meth:`on_node_start`, :meth:`on_node_end`, and
        :meth:`on_progress` are called from worker threads. Ensure your
        implementation is thread-safe and marshal UI updates onto the
        UI thread.

    Examples
    --------
    ```python
    from yieldgraph import Graph, GraphObserver

    class PrintObserver(GraphObserver):
        def on_node_start(self, node_name, step, node_index, total_nodes):
            print(f'[{node_index}/{total_nodes}] {step} …')

        def on_run_end(self, succeeded, error):
            print('Done!' if succeeded else f'Failed: {error}')

    g = Graph()
    g.add_chain(source, transform, load)
    g.observer = PrintObserver()
    g.run()
    ```
    """

    def on_run_start(self, total_nodes: int) -> None:
        """Called once before the first node starts.

        Parameters
        ----------
        total_nodes : int
            Total number of nodes in the graph.
        """

    def on_node_start(
            self,
            node_name: str,
            step: str,
            node_index: int,
            total_nodes: int) -> None:
        """Called immediately before a node begins processing.

        Parameters
        ----------
        node_name : str
            Internal name of the node (the job function's ``__name__``).
        step : str
            Human-readable label (see :attr:`~yieldgraph.graph.Graph.step`).
        node_index : int
            1-based position of this node in the graph.
        total_nodes : int
            Total number of nodes in the graph.
        """

    def on_node_end(
            self,
            node_name: str,
            step: str,
            node_index: int,
            total_nodes: int) -> None:
        """Called immediately after a node finishes processing.

        Parameters
        ----------
        node_name : str
            Internal name of the node.
        step : str
            Human-readable label for the node.
        node_index : int
            1-based position of this node in the graph.
        total_nodes : int
            Total number of nodes in the graph.
        """

    def on_run_end(self, succeeded: bool, error: str) -> None:
        """Called once after the entire run completes.

        Parameters
        ----------
        succeeded : bool
            ``True`` when the run finished without errors.
        error : str
            Non-empty error description if the run failed; empty string
            on success.
        """

    def on_progress(self, progress: GraphProgress) -> None:
        """Called whenever the graph publishes a progress snapshot.

        Parameters
        ----------
        progress
            Immutable snapshot of graph and node state at the point of
            notification. Notifications occur at run start and end,
            node start and end, and after consumed/produced/error
            counter changes.

        Notes
        -----
        Notifications do not contain live references to graph internals.
        In threaded mode the callback can run concurrently for different
        nodes; observers that aggregate state must synchronize access.
        """


class Graph(LoggingBehavior):
    """Directed graph of :class:`~yieldgraph.node.Node` objects forming 
    an ETL pipeline.

    Nodes are added via :meth:`add_chain` and executed in insertion
    order by :meth:`run`.  The graph manages all 
    :class:`~yieldgraph.edge.Edge` queues between nodes and exposes the
    final outputs through :attr:`output`. Each invocation of
    :meth:`run` receives a new :attr:`run_id`, also included in
    :class:`~yieldgraph.progress.GraphProgress` and
    :class:`~yieldgraph.progress.GraphResult`.

    Examples
    --------
    ```python
    from yieldgraph import Graph

    g = Graph()
    g.add_chain(source, double)
    g.run()

    # equivalent shortcut for a single linear chain
    g = Graph.from_chain(source, double)
    g.run()
    ```

    Attributes
    ----------
    nodes : dict[str, Node]
        Ordered mapping of node name → :class:`~yieldgraph.node.Node`.
    edges : defaultdict[str, list[Edge]]
        All edge queues keyed by the name of the *source* node (or
        :data:`~yieldgraph.config.START_NODE_NAME` for the pipeline 
        entry).
    terminal_nodes : list[str]
        Names of the last node in each chain; their edges feed 
        :attr:`output`.
    cancelled : bool
        Set to ``True`` to request cancellation of a running pipeline.
        Also set automatically on :exc:`KeyboardInterrupt`.
    finished : bool
        ``True`` once :meth:`run` has completed (successfully or not).
    error : str
        Non-empty string describing the first error that halted the run.
    labels : dict[str, str]
        Optional display labels keyed by node name, used by :attr:`step`.
    observer : GraphObserver or None
        Optional observer that receives callbacks at the start and end of
        each node and at the start and end of the whole run.  Assign any
        :class:`GraphObserver` subclass instance before calling
        :meth:`run`.
    run_id : str
        Unique identifier for the most recent run. It is empty before the
        first run and stable across that run's progress snapshots/result.
    """

    # --- public state -------------------------------------------------

    nodes: dict[str, Node]
    """Ordered mapping of node name → :class:`~yieldgraph.node.Node`.

    Nodes are inserted in the order :meth:`add_chain` is called and
    executed in that same order by :meth:`run`."""

    run_id: str
    """Identifier for the most recent run, or an empty string before the
    first run. A run's identifier is shared with its sink calls,
    :class:`~yieldgraph.progress.GraphProgress` snapshots, and
    :class:`~yieldgraph.progress.GraphResult`."""

    edges: defaultdict[str, list[Edge]]
    """All edge queues, keyed by the name of the *source* node.

    The special key :data:`~yieldgraph.config.START_NODE_NAME` holds the
    seed edges for chains that do not attach to an existing node."""

    terminal_nodes: list[str]
    """Names of the last node in each chain.

    Their outgoing edges are collected into :attr:`output` after the
    run."""

    cancelled: bool
    """Set to ``True`` to request early termination of a running
    pipeline.

    Checked by each node before and after every yielded value.  Also set
    automatically when a :exc:`KeyboardInterrupt` is raised inside a
    node."""

    finished: bool
    """``True`` once :meth:`run` has returned, regardless of outcome."""

    error: str
    """Non-empty description of the first error that halted the run.

    Empty string when the run succeeded.  Check :attr:`succeeded` as a
    convenient boolean alternative."""

    labels: dict[str, str]
    """Optional display labels keyed by node name.

    Used by :attr:`step` and :meth:`_node_label` to produce
    human-readable step names for progress displays.  If a node name is
    absent the label is derived automatically by uppercasing each 
    ``_``-separated token."""

    observer: GraphObserver | None
    """Optional :class:`GraphObserver` instance.

    Assign before calling :meth:`run` to receive push callbacks at the
    start/end of each node and at the start/end of the whole run::

        g.observer = MyObserver()
        g.run()

    ``None`` by default (no callbacks fired)."""

    # --- private state ------------------------------------------------

    _output: list[tuple[Any, ...]]
    """Cached flat list of all outputs collected from 
    :attr:`terminal_nodes`."""

    _current_node_name: str
    """Name of the node currently being processed by :meth:`run`."""

    _node_index: int
    """1-based index of the node currently being processed."""

    _threaded: bool
    """``True`` when the graph runs nodes as concurrent threads.

    Set automatically from :attr:`~yieldgraph.config._ENV_.THREADED`
    (i.e. the ``YIELDGRAPH_THREADED`` environment variable) at the start
    of each :meth:`run`. Override by setting the variable before the
    run::

        YIELDGRAPH_THREADED=1 python my_pipeline.py
    """

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    def __init__(self) -> None:
        self.nodes = {}
        self.edges = defaultdict(list)
        self.terminal_nodes = []
        self._output = []
        self._artifact_refs: list[ArtifactRef] = []
        self._output_sink: Callable[..., Any] | GraphOutputSink | None = None
        self._terminal_sequence = 0
        self.run_id = ''
        self._current_node_name = ''
        self._node_index = 0
        self._threaded = False
        self.cancelled = False
        self.finished = False
        self.error = ''
        self.labels = {}
        self.observer: GraphObserver | None = None
        self._progress_lock = threading.Lock()
        self._started_at: float | None = None
        self._finished_at: float | None = None
        self._running_nodes: set[str] = set()
        self._completed_nodes: set[str] = set()
        self._node_started_at: dict[str, float] = {}
        self._node_finished_at: dict[str, float] = {}

    @classmethod
    def from_chain(
            cls,
            *job_functions: Callable,
            labels: tuple[str, ...] = (),
            initial_input: tuple[Any, ...] = ()
            ) -> 'Graph':
        """Construct a new `Graph` with a single chain already added.

        Equivalent to `Graph()` followed by `add_chain(...)`, for the
        common case of a graph consisting of one linear chain.

        Parameters
        ----------
        *job_functions : Callable
            Forwarded to `add_chain`.
        labels : tuple[str, ...], optional
            Forwarded to `add_chain`.
        initial_input : tuple, optional
            Forwarded to `add_chain`.

        Returns
        -------
        Graph
            The newly constructed graph, with the chain already wired.
        """
        graph = cls()
        graph.add_chain(
            *job_functions, labels=labels, initial_input=initial_input)
        return graph
    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def succeeded(self) -> bool:
        """``True`` if the run completed successfully (read-only).

        A successful graph is finished, not cancelled, has no graph-level
        error, and has no exceptions in any node.
        """
        return (
            self.finished
            and not self.cancelled
            and not self.error
            and not any(node.errors for node in self.nodes.values()))

    @property
    def has_output(self) -> bool:
        """Whether retained terminal output is available (read-only).

        This becomes true after terminal output has been collected through
        :attr:`output`. It remains false when a sink is configured because
        streamed items are not retained in the graph.
        """
        return bool(self._output) and self.finished

    @property
    def current_node(self) -> Node:
        """The :class:`~yieldgraph.node.Node` currently being executed
        (read-only)."""
        return self.nodes[self._current_node_name]

    @property
    def output(self) -> list[tuple[Any, ...]]:
        """Return terminal output tuples, or an empty list when streaming.

        Collected lazily on first access after :meth:`run` completes.
        Each item is a normalized tuple emitted by the last node of a
        chain. Without a sink, values are retained on terminal edges and
        collected here, preserving the standard ``graph.run().output``
        workflow.

        If :meth:`run` was called with ``output_sink``, terminal output
        is sent to the sink instead of being retained and this property
        returns an empty list. Use :attr:`result` to inspect any
        :class:`~yieldgraph.progress.ArtifactRef` values returned by the
        sink.

        ```python
        g.run()
        for row in g.output:
            print(row)
        ```
        """
        if self._output_sink is not None:
            return []
        if self._output:
            return self._output

        for node_name in self.terminal_nodes:
            for edge in self.edges[node_name]:
                self._output.extend(list(edge))
        self.log_trace(f'{len(self._output)} outputs found')
        return self._output

    @property
    def at_first_node(self) -> bool:
        """``True`` when :attr:`current_node` is the very first node
        added to the graph (read-only)."""
        node_names = list(self.nodes.keys())
        if not node_names:
            return False
        return self._current_node_name == node_names[0]

    @property
    def step(self) -> str:
        """Human-readable label of the currently executing node
        (read-only).

        Returns an empty string when cancelled, ``'ETL Prozess Ende'``
        when finished, or the node label during execution.  Intended for 
        progress displays.
        """
        label = self._node_label(self._current_node_name)
        if self.cancelled:
            return ''
        if self.finished:
            return 'ETL Prozess Ende'
        return label

    @property
    def progress(self) -> float:
        """Progress as a float between 0.0 and 1.0 (read-only).
        
        Returns 0.0 when cancelled, 1.0 when finished, or the average
        progress of all nodes currently in progress. Each node's 
        progress is weighted equally.
        """
        if self.cancelled or not self.nodes:
            return 0.0
        
        if self.finished:
            return 1.0
        
        progress_sum = sum(node.progress for node in self.nodes.values())
        return progress_sum / max(len(self.nodes), 1)

    def snapshot(self) -> GraphProgress:
        """Return an immutable, UI-independent progress snapshot.

        The method is safe to poll while a graph runs, including when
        :envvar:`YIELDGRAPH_THREADED` enables concurrent nodes. Values
        are copied while holding the graph's progress lock. Node error
        objects are converted to :class:`~yieldgraph.progress.GraphError`
        strings.

        Returns
        -------
        GraphProgress
            Snapshot of lifecycle state, timing, aggregate progress,
            terminal output count, node counters, failures, and the
            current run's ``run_id``. ``output_count`` counts items
            produced by terminal nodes regardless of whether they are
            retained in :attr:`output` or streamed to a sink.

        Notes
        -----
        A snapshot created by a running graph is not a promise that the
        same state still exists when the caller renders it. This is
        intentional: subsequent snapshots can be polled or consumed via
        :meth:`GraphObserver.on_progress`.
        """
        with self._progress_lock:
            now = monotonic()
            if self.finished:
                if self.cancelled:
                    status = 'cancelled'
                elif self.error or any(n.errors for n in self.nodes.values()):
                    status = 'failed'
                else:
                    status = 'completed'
            elif self.cancelled:
                status = 'cancelling'
            elif self._started_at is None:
                status = 'waiting'
            else:
                status = 'running'

            nodes = []
            for index, (name, node) in enumerate(
                    self.nodes.items(), start=1):
                errors = tuple(
                    GraphError(name, type(error).__name__, str(error))
                    for error in list(node.errors))
                if errors:
                    node_status = 'failed'
                elif name in self._completed_nodes:
                    node_status = 'completed'
                elif name in self._running_nodes:
                    node_status = 'running'
                else:
                    node_status = 'waiting'
                started_at = self._node_started_at.get(name)
                finished_at = self._node_finished_at.get(name)
                nodes.append(NodeProgress(
                    name=name,
                    label=self._node_label(name),
                    index=index,
                    status=node_status,
                    queued=node.n_queued,
                    consumed=node.n_consumed,
                    produced=node.n_produced,
                    progress=node.progress if node_status != 'waiting' else 0.0,
                    errors=errors,
                    started_at=started_at,
                    finished_at=finished_at,
                    elapsed=max(0.0, (finished_at or now) - started_at)
                    if started_at is not None else 0.0))

            all_errors = tuple(
                error for node in nodes for error in node.errors)
            output_count = sum(
                node.n_produced for node in self.nodes.values()
                if node.last)
            current_node = self._current_node_name if status == 'running' else ''
            elapsed = (
                max(0.0, (self._finished_at or now) - self._started_at)
                if self._started_at is not None else 0.0)
            return GraphProgress(
                status=status,
                step=self._node_label(current_node) if current_node else '',
                current_node=current_node,
                completed_nodes=len(self._completed_nodes),
                total_nodes=len(nodes),
                progress=(
                    1.0 if status in ('completed', 'failed')
                    else 0.0 if status == 'cancelled'
                    else self.progress),
                output_count=output_count,
                nodes=tuple(nodes),
                errors=all_errors,
                error=self.error,
                started_at=self._started_at,
                finished_at=self._finished_at,
                elapsed=elapsed,
                run_id=self.run_id)

    @property
    def result(self) -> GraphResult | None:
        """Immutable final result (read-only).

        Returns
        -------
        GraphResult or None
            Final snapshot and immutable output after :meth:`run` returns,
            otherwise ``None``.

        Notes
        -----
        A cancelled or failed graph also has a result. Inspect
        :attr:`GraphResult.succeeded` or the nested progress status to
        distinguish its outcome. Without a sink, ``output`` contains the
        retained terminal output tuples. With a sink, it contains only
        :class:`~yieldgraph.progress.ArtifactRef` objects returned by
        that sink; if it returned none, the result output is empty.
        ``run_id`` matches the final progress snapshot.
        """
        if not self.finished:
            return None
        return GraphResult(
            progress=self.snapshot(),
            output=tuple(
                tuple(row) for row in self.output
            ) if self._output_sink is None else tuple(self._artifact_refs),
            run_id=self.run_id)

    def _notify_progress(self) -> None:
        """Publish a progress snapshot when an observer is configured."""
        if self.observer is not None:
            self.observer.on_progress(self.snapshot())

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def add_chain(
            self,
            *job_functions: Callable,
            labels: tuple[str, ...] = (),
            initial_input: tuple[Any, ...] = (),
            attach_to: str = '') -> None:
        """Add an ordered sequence of callables to the graph as a chain.

        Each function's outputs are automatically routed as inputs to
        the next function in the sequence. If *attach_to* is given the
        chain is spliced in as a parallel branch starting from the named
        node's output edge.

        Parameters
        ----------
        *job_functions : Callable
            The callables that form the chain, in execution order.
        labels : tuple[str, ...], optional
            Human-readable display labels for each node, in the same 
            order as *job_functions*.  Defaults to auto-derived labels.
        initial_input : tuple, optional
            Seed arguments passed to the first node of a *new* chain 
            (i.e. when *attach_to* is not given). The graph instance is 
            prepended automatically if not already present.
        attach_to : str, optional
            Name of an existing node whose output edge this chain should
            tap into, creating a parallel branch.

        Notes
        -----
        The first function of a new (non-attached) chain receives the
        graph instance as its first argument so it can inspect
        :attr:`output`, react to :attr:`cancelled`, etc.

        Any job function marked with :func:`~yieldgraph.job.convergent`
        becomes a convergent node: instead of running once per upstream
        item, it waits for its entire upstream batch and runs once with
        the full list of items.

        Examples
        --------
        ```python
        g = Graph()
        g.add_chain(source, transform, load)

        # parallel branch from transform onwards
        g.add_chain(alternate_load, attach_to='transform')

        # fan-in: wait for every `transform` output before writing
        from yieldgraph import convergent

        @convergent
        def write_all(items):
            for state, df in items:
                ...
                yield result

        g2 = Graph()
        g2.add_chain(source, transform, write_all)
        ```
        """
        n_nodes = len(job_functions)
        if not n_nodes:
            return

        if not attach_to:
            if not any(item is self for item in initial_input):
                initial_input = (self,) + initial_input
            self.edges[START_NODE_NAME].append(Edge([initial_input]))
            self.log_trace(f'Initial input = {initial_input}')

        edge_in = attach_to if attach_to else START_NODE_NAME
        if not labels:
            labels = tuple('' for _ in job_functions)

        for i, (fn, label) in enumerate(zip(job_functions, labels)):
            node = Node(
                graph=self,
                job_function=fn,
                inputs_from=edge_in,
                label=label,
                first=(i == 0),
                last=(i == n_nodes - 1),
                convergent=getattr(fn, CONVERGENT_ATTR, False),
            )
            self.nodes[node.name] = node
            self.labels[node.name] = node._job.label
            if edge_in == attach_to:
                self.edges[attach_to].append(Edge())
            if node.last:
                self.terminal_nodes.append(node.name)
            self.edges[node.name].append(Edge())
            self.log_trace(f'Added node {node}')
            edge_in = node.name

    def run(
            self,
            output_sink: Callable[..., Any] | GraphOutputSink | None = None,
            ) -> None:
        """Execute all nodes — sequentially or in parallel threads.

        Reads :attr:`ENV.THREADED` to decide the execution mode, then
        delegates to :meth:`_run_sequential` or :meth:`_run_threaded`.
        Sets :attr:`finished` to ``True`` when done regardless of
        outcome.

        Parameters
        ----------
        output_sink
            Optional callback or :class:`GraphOutputSink` instance.
            When omitted or ``None``, terminal output is retained as
            before and can be collected through :attr:`output`. When a
            sink is provided, each normalized output tuple from a
            terminal node is passed to it immediately and is not retained
            in :attr:`output`. A plain callable is invoked as
            ``output_sink(item, terminal_node=..., sequence=...,
            run_id=...)``; an object with a callable ``write`` method is
            invoked as ``output_sink.write(item, node_name=...,
            sequence=..., run_id=...)``.

            Return an :class:`~yieldgraph.progress.ArtifactRef` to
            include it in :attr:`result`; any other return value,
            including ``None``, is ignored. The sink is responsible for
            persisting or releasing the item. Its exceptions are handled
            like terminal-node errors and make the result unsuccessful.
            In threaded mode, sink calls may happen concurrently.

        Notes
        -----
        Each run gets a new stable :attr:`run_id`. That identifier is
        supplied to the sink and included in progress and result objects.
        Terminal output counts continue to be reported in progress when
        streaming is enabled, even though the items are not retained.
        Cancellation and node or sink failures still result in a final
        :attr:`result`; inspect its progress status and errors to
        distinguish those outcomes. Exceptions raised by nodes or sinks
        are recorded on the node rather than propagated from ``run``.

        Examples
        --------
        Stream items to a callback without keeping them in graph output::

            def persist(item, *, terminal_node, sequence, run_id):
                storage.write(run_id, terminal_node, sequence, item)

            graph.run(output_sink=persist)

        To retain references to persisted items, return an
        :class:`~yieldgraph.progress.ArtifactRef` from the callback.

        Raises
        ------
        Nothing — node-level exceptions are stored in
        :attr:`~yieldgraph.node.Node.errors`.  Graph-level errors are
        recorded in :attr:`error`.
        """
        self._reset(output_sink)
        if self._threaded:
            self._run_threaded()
        else:
            self._run_sequential()
        with self._progress_lock:
            self.finished = True
            self._finished_at = monotonic()
        self._notify_progress()
        if self.observer is not None:
            self.observer.on_run_end(self.succeeded, self.error)
        self.log_info(
            'ETL process done:\n' + '\n'.join(repr(n)
            for n in self.nodes.values()))

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _emit_terminal(self, item: Any, terminal_node: str) -> None:
        """Send one terminal output tuple to the configured sink.

        Assigns a synchronized, run-wide sequence number before invoking
        the callback. Returned :class:`ArtifactRef` values are retained
        for the final :class:`GraphResult`; other values are ignored.
        """
        with self._progress_lock:
            self._terminal_sequence += 1
            sequence = self._terminal_sequence
            sink = self._output_sink

        if sink is None:
            return

        write = getattr(sink, 'write', None)
        if callable(write):
            artifact = write(
                item,
                node_name=terminal_node,
                sequence=sequence,
                run_id=self.run_id,)
        elif callable(sink):
            artifact = sink(
                item,
                terminal_node=terminal_node,
                sequence=sequence,
                run_id=self.run_id,)
        else:
            raise TypeError(
                'output_sink must be callable or provide a write() method')

        if isinstance(artifact, ArtifactRef):
            with self._progress_lock:
                self._artifact_refs.append(artifact)

    def _run_sequential(self) -> None:
        """Execute all nodes one at a time in insertion order.

        Each node fully drains its input edges before the next node 
        starts. This is the default execution mode.
        """
        for i, (name, node) in enumerate(self.nodes.items()):
            if self.cancelled:
                self.error = 'ETL Auftrag abgebrochen'
                self.log_warning('ETL job cancelled')
                break

            self._node_index = i + 1
            edges_in = self.edges[node.inputs_from]
            if not any(edges_in) and node.inputs_from != START_NODE_NAME:
                self.error = f'Keine Eingangsdaten für Knoten: {node.name}'
                self.log_error(f'No inputs for {name}, edges = \n{edges_in}')
                break

            self._current_node_name = name
            node.reset()
            self._mark_node_started(name)
            if self.observer is not None:
                self.observer.on_node_start(
                    name, self._node_label(name), self._node_index, len(self.nodes))
            node.process(edges_in, self.edges[name])
            self._mark_node_finished(name)
            if self.observer is not None:
                self.observer.on_node_end(
                    name, self._node_label(name), self._node_index, len(self.nodes))
            self.edges[node.inputs_from] = node._inputs
            self.edges[name] = node.outputs

    def _run_threaded(self) -> None:
        """Execute all nodes concurrently in daemon threads.

        Each node starts immediately and blocks in
        :meth:`~yieldgraph.node.Node.process_streaming` until its
        upstream edge delivers data.  When a node finishes it closes all
        its output edges, which unblocks the downstream nodes.

        The seed edges (keyed by 
        :data:`~yieldgraph.config.START_NODE_NAME`) are pre-filled
        before threads start and are closed immediately so first-chain
        nodes know when the initial input is exhausted.

        Notes
        -----
        Fan-out pipelines with multiple chains attached to the same node
        work as long as each downstream branch reads from a distinct
        edge. The graph populates one output edge per attached chain in
        :meth:`add_chain`; in threaded mode :meth:`_run_threaded` passes
        each node only the single edge that belongs to it.
        """
        # Close pre-filled seed edges so first-chain nodes don't block forever.
        for edge in self.edges[START_NODE_NAME]:
            edge.close()

        threads: list[threading.Thread] = []

        for i, (name, node) in enumerate(self.nodes.items()):
            self._node_index = i + 1
            node.reset()

            # Determine which single output edge from inputs_from belongs to
            # this node. In a linear chain there is exactly one; in a
            # fan-out chain add_chain appended one per branch.
            all_in_edges = self.edges[node.inputs_from]
            # Count how many nodes upstream of this one share the same source.
            branch_index = sum(
                1 for n in self.nodes.values()
                if n.inputs_from == node.inputs_from and list(self.nodes.keys()).index(n.name) < i
            )
            edge_index = min(branch_index, len(all_in_edges) - 1)
            edges_in = [all_in_edges[edge_index]]
            edges_out = list(self.edges[name])

            def _target(
                    n: Node = node,
                    ei: list[Edge] = edges_in,
                    eo: list[Edge] = edges_out,
                    _name: str = name,
                    _idx: int = i + 1) -> None:
                with self._progress_lock:
                    self._current_node_name = _name
                if self.observer is not None:
                    self.observer.on_node_start(
                        _name, self._node_label(_name), _idx, len(self.nodes))
                self._mark_node_started(_name)
                n.process_streaming(ei, eo)
                self._mark_node_finished(_name)
                if self.observer is not None:
                    self.observer.on_node_end(
                        _name, self._node_label(_name), _idx, len(self.nodes))
                for edge in eo:
                    edge.close()

            t = threading.Thread(target=_target, name=name, daemon=True)
            threads.append(t)
            self.log_trace(f'Created thread for node {name}')

        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def _reset(
            self,
            output_sink: Callable[..., Any] | GraphOutputSink | None = None,
            ) -> None:
        """Prepare the graph for a new run.

        Reads :attr:`ENV.THREADED` to set :attr:`_threaded`, clears
        cached output and run counters, assigns the sink, creates a new
        :attr:`run_id`, aligns node column widths, and sets the
        current-node cursor.
        """
        self._output = []
        self._artifact_refs = []
        self._output_sink = output_sink
        self._terminal_sequence = 0
        self.run_id = str(uuid.uuid4())
        self.finished = False
        self.error = ''
        self.cancelled = False
        with self._progress_lock:
            self._started_at = monotonic()
            self._finished_at = None
            self._running_nodes.clear()
            self._completed_nodes.clear()
            self._node_started_at.clear()
            self._node_finished_at.clear()
        self._threaded = ENV.THREADED
        self._adjust_col_widths()
        self._current_node_name = next(iter(self.nodes.keys())) if self.nodes else ''
        mode = 'threaded' if self._threaded else 'sequential'
        self.log_info(f'Run ({mode}) following graph\n{self!r}')
        if self.observer is not None:
            self.observer.on_run_start(len(self.nodes))
        self._notify_progress()

    def _mark_node_started(self, name: str) -> None:
        """Record and publish the start of a node."""
        with self._progress_lock:
            self._running_nodes.add(name)
            self._node_started_at[name] = monotonic()
        self._notify_progress()

    def _mark_node_finished(self, name: str) -> None:
        """Record and publish completion of a node."""
        with self._progress_lock:
            self._running_nodes.discard(name)
            self._completed_nodes.add(name)
            self._node_finished_at[name] = monotonic()
        self._notify_progress()

    def _adjust_col_widths(self) -> None:
        """Align the ``_col_width`` of all nodes to the longest node 
        name.

        Ensures :meth:`~yieldgraph.node.Node.__repr__` columns line up
        when the graph summary is logged.
        """
        if not self.nodes:
            return
            
        col_width = max(len(n) for n in self.nodes)
        for node in self.nodes.values():
            node._col_width = col_width

    def _node_label(self, node_name: str) -> str:
        """Return the display label for *node_name*.

        Looks up :attr:`labels` first; falls back to uppercasing each
        ``_``-separated token of the node name.

        Parameters
        ----------
        node_name : str
            The internal name of the node (``function.__name__``).
        """
        label = self.labels.get(node_name, '')
        if not label:
            label = ' '.join(
                token.upper() for token in node_name.split('_') if token)
        return label

    # ------------------------------------------------------------------
    # Dunder methods
    # ------------------------------------------------------------------

    def __repr__(self) -> str:
        arrow = ' -> '
        parts = ['START']
        for name, node in self.nodes.items():
            if node.first and node.inputs_from != START_NODE_NAME:
                parts.append(f'\n\t\t...{arrow}{node.inputs_from}')
            parts.append(f'{arrow}{name}')
            if node.last:
                parts.append(f'{arrow}END')
        if self.cancelled:
            parts.append('\nETL PROCESS WAS INTERRUPTED BY USER!')
        return ''.join(parts)

    def __call__(self) -> None:
        """Execute the pipeline — equivalent to calling :meth:`run`."""
        self.log_trace('Start ETL process')
        self.run()


__all__ = ['Graph', 'GraphObserver']
