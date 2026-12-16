"""Immutable execution snapshots for YieldGraph pipelines."""

from dataclasses import dataclass
from typing import Any, Literal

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
    """A serializable description of an exception raised by a node."""

    node_name: str
    exception_type: str
    message: str


@dataclass(frozen=True, slots=True)
class NodeProgress:
    """Immutable counters and state for one graph node."""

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
    """Thread-safe, UI-independent snapshot of a graph run."""

    status: GraphStatus
    step: str
    current_node: str
    completed_nodes: int
    total_nodes: int
    progress: float
    output_count: int
    nodes: tuple[NodeProgress, ...]
    errors: tuple[GraphError, ...]
    started_at: float | None
    finished_at: float | None
    elapsed: float

    @property
    def duration(self) -> float | None:
        """Elapsed graph duration in monotonic seconds."""
        if self.started_at is None:
            return None
        return self.elapsed


@dataclass(frozen=True, slots=True)
class GraphResult:
    """Final immutable result of a completed graph run."""

    progress: GraphProgress
    output: tuple[tuple[Any, ...], ...]

    @property
    def succeeded(self) -> bool:
        """Whether the graph completed without cancellation or errors."""
        return self.progress.status == 'completed'
