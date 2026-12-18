"""Immutable execution snapshots for YieldGraph pipelines."""

from dataclasses import dataclass
from typing import Any, Literal


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    """Neutral reference to an item persisted by an output sink.

    YieldGraph stores and returns these references but does not inspect,
    validate, or resolve their URI. Applications may use ``uri`` for any
    addressing scheme, such as a file, database row, object store, or
    in-memory object.

    Parameters
    ----------
    kind
        Application-defined label describing the referenced artifact.
    uri
        Opaque application-defined identifier or location.
    size_bytes
        Optional size of the persisted artifact, in bytes.
    checksum
        Optional checksum string. Its algorithm and encoding are defined
        by the application.
    metadata
        Optional string-to-string metadata supplied by the application.

    Notes
    -----
    The dataclass is frozen, but ``metadata`` is not deep-copied or made
    immutable. Avoid mutating a metadata dictionary after constructing
    the reference if stable snapshot contents are required.
    """

    kind: str
    uri: str
    size_bytes: int | None = None
    checksum: str | None = None
    metadata: dict[str, str] | None = None


GraphStatus = Literal[
    'waiting',
    'running',
    'cancelling',
    'completed',
    'cancelled',
    'failed',
]

NodeStatus = Literal[
    'waiting',
    'running',
    'completed',
    'failed',
]


@dataclass(frozen=True, slots=True)
class GraphError:
    """Serializable description of one exception raised by a node.

    Parameters
    ----------
    node_name
        Internal graph node name that raised the exception.
    exception_type
        Python exception class name, for example ``ValueError``.
    message
        Human-readable exception message.

    Notes
    -----
    Storing strings instead of exception objects keeps snapshots safe to
    transfer across threads and simple to serialize for logs or UIs.
    The original exception remains available on
    :attr:`yieldgraph.node.Node.errors`.
    """

    node_name: str
    exception_type: str
    message: str


@dataclass(frozen=True, slots=True)
class NodeProgress:
    """Immutable counters, state, and timing for one graph node.

    Parameters
    ----------
    name
        Internal node name, normally the wrapped function's name.
    label
        Human-readable node label supplied to :meth:`Graph.add_chain`,
        or the automatically derived label.
    index
        One-based node position in graph iteration order.
    status
        One of ``waiting``, ``running``, ``completed``, or ``failed``.
    queued
        Number of input items discovered when the node started.
    consumed
        Number of inputs consumed so far, including failed items.
    produced
        Number of output tuples emitted so far.
    progress
        Fraction from 0.0 to 1.0, based on the node's current counters.
    errors
        Structured exceptions raised while processing this node.
    started_at, finished_at
        Monotonic timestamps. ``None`` means the corresponding event
        has not occurred.
    elapsed
        Runtime captured when the snapshot was created. For a completed
        node this is stable; for a running node it is time since start.
    """

    name: str
    label: str
    index: int
    status: NodeStatus
    queued: int
    consumed: int
    produced: int
    progress: float
    errors: tuple[GraphError, ...]
    started_at: float | None
    finished_at: float | None
    elapsed: float

    @property
    def duration(self) -> float | None:
        """Elapsed node duration in monotonic seconds."""
        if self.started_at is None:
            return None
        return self.elapsed


@dataclass(frozen=True, slots=True)
class GraphProgress:
    """Thread-safe, UI-independent snapshot of a graph run.

    A snapshot is immutable and contains copied scalar values, tuples of
    :class:`NodeProgress`, and serialized :class:`GraphError` values.
    It does not expose mutable :class:`Graph`, :class:`Node`, or queue
    objects.

    Parameters
    ----------
    status
        Lifecycle state: ``waiting``, ``running``, ``cancelling``,
        ``completed``, ``cancelled``, or ``failed``.
    step, current_node
        Human-readable and internal names of the active node. Both are
        empty once execution is no longer running.
    completed_nodes, total_nodes
        Number of completed nodes and nodes in the graph.
    progress
        Graph-wide progress fraction from 0.0 to 1.0.
    output_count
        Number of items produced by terminal nodes so far. This count is
        independent of whether output is retained or streamed to a sink.
    nodes
        Ordered immutable snapshots for all graph nodes.
    errors
        Flattened structured node errors, in node iteration order.
    error
        Graph-level error description, distinct from node errors.
    started_at, finished_at
        Monotonic graph timestamps. ``None`` means the event has not
        occurred.
    elapsed
        Runtime captured when the snapshot was created.
    run_id
        Stable identifier for this execution, shared by every snapshot
        and the final result from the run. It is an empty string before
        the graph's first run.

    Notes
    -----
    Monotonic timestamps are only meaningful for duration comparisons.
    Use :attr:`duration` for display rather than interpreting the
    timestamp values as wall-clock dates.
    """

    status: GraphStatus
    step: str
    current_node: str
    completed_nodes: int
    total_nodes: int
    progress: float
    output_count: int
    nodes: tuple[NodeProgress, ...]
    errors: tuple[GraphError, ...]
    error: str
    started_at: float | None
    finished_at: float | None
    elapsed: float
    run_id: str = ''

    @property
    def duration(self) -> float | None:
        """Elapsed graph duration in monotonic seconds."""
        if self.started_at is None:
            return None
        return self.elapsed


@dataclass(frozen=True, slots=True)
class GraphResult:
    """Immutable final outcome of a completed graph run.

    Parameters
    ----------
    progress
        Final :class:`GraphProgress` snapshot.
    output
        Immutable sequence of final output values. Without a sink, each
        value is a terminal output tuple. With a sink, the sequence
        contains only :class:`ArtifactRef` values returned by the sink;
        it is empty if the sink returned no references.
    run_id
        Stable identifier for the run, matching ``progress.run_id``.

    Notes
    -----
    Output values and artifact metadata are not deep-copied. A producer
    that yields mutable objects retains normal Python mutability; only
    the surrounding result and output sequence are immutable.
    """

    progress: GraphProgress
    output: tuple[Any, ...]
    run_id: str = ''

    @property
    def succeeded(self) -> bool:
        """Whether the graph completed without cancellation or errors."""
        return self.progress.status == 'completed'
