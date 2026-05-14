"""
Propagates trust signals (PII tags, quality scores, compliance flags)
downstream through the lineage graph.

Implements the pattern from Euno Research (2025):
  "Once tagged, these signals propagate downstream through the lineage graph,
   so AI agents always know which data is safe to use."

BFS guarantees each entity receives the signal exactly once, even in
fan-in topologies (table C downstream of both A and B).
"""

import logging
from collections import deque
from datetime import datetime

from governa.models import TrustSignal

logger = logging.getLogger(__name__)


class TrustPropagator:
    """
    om_client must implement:
        get_downstream_entities(fqn: str) -> list[str]
        apply_trust_signal(signal: TrustSignal) -> None
    """

    def __init__(self, om_client):
        self.om = om_client

    def propagate(
        self,
        origin_fqn: str,
        signal: TrustSignal,
        max_depth: int = 5,
    ) -> list[TrustSignal]:
        """
        BFS from origin_fqn. Applies signal to each downstream entity once.
        Returns the list of all propagated TrustSignals (not including origin).

        Fan-in safety: visited set is checked before applying the signal,
        so a node reachable via multiple paths receives the signal exactly once.
        """
        visited: set[str] = {origin_fqn}
        queue: deque[tuple[str, int]] = deque()

        # Seed queue with origin's direct downstream
        for downstream_fqn in self.om.get_downstream_entities(origin_fqn):
            if downstream_fqn not in visited:
                queue.append((downstream_fqn, 1))

        propagated: list[TrustSignal] = []

        while queue:
            current_fqn, depth = queue.popleft()

            if current_fqn in visited or depth > max_depth:
                continue

            visited.add(current_fqn)

            propagated_signal = TrustSignal(
                entity_fqn=current_fqn,
                signal_type=signal.signal_type,
                value=signal.value,
                propagated_from=signal.entity_fqn if depth == 1 else _find_upstream(propagated, current_fqn),
                propagation_depth=depth,
                created_at=datetime.now(),
            )
            self.om.apply_trust_signal(propagated_signal)
            propagated.append(propagated_signal)
            logger.debug(
                "Propagated %s to %s (depth=%d)", signal.signal_type, current_fqn, depth
            )

            for downstream_fqn in self.om.get_downstream_entities(current_fqn):
                if downstream_fqn not in visited:
                    queue.append((downstream_fqn, depth + 1))

        logger.info(
            "Propagated %s signal from %s to %d entities",
            signal.signal_type,
            origin_fqn,
            len(propagated),
        )
        return propagated


def _find_upstream(propagated: list[TrustSignal], target_fqn: str) -> str | None:
    """Return the FQN that first caused target_fqn to be queued, if known."""
    for s in reversed(propagated):
        if s.entity_fqn == target_fqn:
            return s.propagated_from
    return None
