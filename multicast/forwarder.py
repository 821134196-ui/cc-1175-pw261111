"""Core forwarding state for a local multicast forwarder.

Two different identities matter and must not be conflated:

* :class:`IngressKey` ``(source, sequence)`` -- deduplicates payloads arriving
  twice at the *same* tree (e.g. a duplicated ingress packet).  Each tree has
  its own index, because two sources reuse sequence numbers.
* ``content`` -- the logical stream position carried inside the payload.  Two
  redundant sources publish the *same* content, so content is the only sound
  basis for suppressing a duplicate *delivery* during a source hand-over.

Per-receiver dedup is deliberate.  A forwarder-wide "already emitted" set
would let one tree's copy suppress the other tree's copy, which is wrong: the
two trees have different member sets, so the receiver that only sits on the
suppressed tree would lose the payload.  Delivery-time dedup is the only
placement that is both duplicate-free and join/leave-isolated.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Hashable, List, Optional, Set, Tuple

Port = Hashable
Node = Hashable
ReceiverId = Hashable
TreeId = Hashable


@dataclass(frozen=True)
class IngressKey:
    source: Hashable
    sequence: int


@dataclass(frozen=True)
class Payload:
    source: Hashable
    sequence: int
    content: Hashable

    @property
    def key(self) -> IngressKey:
        return IngressKey(self.source, self.sequence)


class DeliveryOutcome:
    DELIVERED = "delivered"
    DUPLICATE_SUPPRESSED = "duplicate_suppressed"
    DUPLICATE_DELIVERED = "duplicate_delivered"
    UNSUBSCRIBED = "unsubscribed"
    DETACHED = "detached"


class Receiver:
    """One subscriber.

    ``joined``/``left`` gate delivery; ``trees`` is the set of trees the
    receiver is currently attached to (maintained by the forwarder).  A leave
    request flips ``left`` and detaches; copies already in flight arrive at a
    receiver that is no longer attached and are dropped, which mirrors a local
    prune.  Dedup state survives a leave/rejoin so a re-subscribe does not
    replay content the member already saw.
    """

    __slots__ = (
        "id",
        "node",
        "joined",
        "left",
        "trees",
        "dedup_mode",
        "_dedup",
        "delivered_contents",
        "delivered",
        "duplicate_suppressed",
        "duplicate_delivered",
        "dropped_unsubscribed",
        "dropped_detached",
        "arrivals",
    )

    def __init__(self, receiver_id: ReceiverId, node: Node, dedup_mode: str = "content") -> None:
        if dedup_mode not in ("content", "source_sequence", "none"):
            raise ValueError(f"unknown dedup mode: {dedup_mode}")
        self.id = receiver_id
        self.node = node
        self.joined = False
        self.left = False
        self.trees: Set[TreeId] = set()
        self.dedup_mode = dedup_mode
        self._dedup: Set[Hashable] = set()
        self.delivered_contents: Set[Hashable] = set()
        self.delivered = 0
        self.duplicate_suppressed = 0
        self.duplicate_delivered = 0
        self.dropped_unsubscribed = 0
        self.dropped_detached = 0
        self.arrivals: List[int] = []

    # -- lifecycle --------------------------------------------------------------

    def join(self) -> None:
        """(Re)subscribe.  Dedup history is retained across a rejoin."""
        self.joined = True
        self.left = False

    def leave(self) -> None:
        self.left = True

    # -- delivery ---------------------------------------------------------------

    def _dedup_key(self, payload: Payload) -> Optional[Hashable]:
        if self.dedup_mode == "content":
            return payload.content
        if self.dedup_mode == "source_sequence":
            return payload.key
        return None

    def deliver(self, tree_id: TreeId, payload: Payload, now: int) -> str:
        if not self.joined or self.left:
            self.dropped_unsubscribed += 1
            return DeliveryOutcome.UNSUBSCRIBED
        if tree_id not in self.trees:
            # A copy was made while attached but the port was pruned before
            # the packet reached the host.  Dropping it affects nobody else.
            self.dropped_detached += 1
            return DeliveryOutcome.DETACHED

        key = self._dedup_key(payload)
        if key is not None and key in self._dedup:
            self.duplicate_suppressed += 1
            return DeliveryOutcome.DUPLICATE_SUPPRESSED
        if key is not None:
            self._dedup.add(key)

        if payload.content in self.delivered_contents:
            # Only reachable when dedup is weakened; the payload was already
            # accepted once, so this is a real second delivery.
            self.duplicate_delivered += 1
            return DeliveryOutcome.DUPLICATE_DELIVERED

        self.delivered_contents.add(payload.content)
        self.delivered += 1
        self.arrivals.append(now)
        return DeliveryOutcome.DELIVERED

    @property
    def dedup_entries(self) -> int:
        return len(self._dedup)


@dataclass
class Tree:
    """One forwarding tree, rooted at a source ingress port."""

    tree_id: TreeId
    source: Hashable
    root: Port
    members: Set[ReceiverId] = field(default_factory=set)
    ingress_seen: Set[IngressKey] = field(default_factory=set)

    def add(self, receiver_id: ReceiverId) -> bool:
        if receiver_id in self.members:
            return False
        self.members.add(receiver_id)
        return True

    def remove(self, receiver_id: ReceiverId) -> bool:
        if receiver_id not in self.members:
            return False
        self.members.remove(receiver_id)
        return True


class Forwarder:
    """Membership and forwarding state; the caller drives time."""

    def __init__(self) -> None:
        self.receivers: Dict[ReceiverId, Receiver] = {}
        self.trees: Dict[TreeId, Tree] = {}

    # -- topology ---------------------------------------------------------------

    def add_receiver(self, receiver_id: ReceiverId, node: Node, dedup_mode: str = "content") -> Receiver:
        receiver = Receiver(receiver_id, node, dedup_mode=dedup_mode)
        self.receivers[receiver_id] = receiver
        return receiver

    def add_tree(self, tree_id: TreeId, source: Hashable, root: Port) -> Tree:
        tree = Tree(tree_id=tree_id, source=source, root=root)
        self.trees[tree_id] = tree
        return tree

    def attach(self, receiver_id: ReceiverId, tree_id: TreeId) -> None:
        if self.trees[tree_id].add(receiver_id):
            self.receivers[receiver_id].trees.add(tree_id)

    def detach(self, receiver_id: ReceiverId, tree_id: TreeId) -> None:
        if self.trees[tree_id].remove(receiver_id):
            self.receivers[receiver_id].trees.discard(tree_id)

    def join(self, receiver_id: ReceiverId, tree_id: TreeId) -> None:
        self.receivers[receiver_id].join()
        self.attach(receiver_id, tree_id)

    def leave(self, receiver_id: ReceiverId) -> List[TreeId]:
        """Leave every tree for this receiver only.

        Other members of each tree keep their attachments; a tree is not torn
        down while it still has members.
        """
        self.receivers[receiver_id].leave()
        removed = [tid for tid, tree in self.trees.items() if receiver_id in tree.members]
        for tree_id in removed:
            self.detach(receiver_id, tree_id)
        return removed

    # -- forwarding -------------------------------------------------------------

    def ingress(self, tree_id: TreeId, sequence: int, content: Hashable) -> Optional[Payload]:
        """Accept a payload at ``tree_id``'s root, deduplicating per tree.

        ``sequence`` numbers the payload within ``tree.source``'s own space;
        ``content`` identifies the logical stream position.  Two different
        sources carry the same content under different sequence numbers, so the
        two must not be conflated.
        """
        tree = self.trees[tree_id]
        key = IngressKey(tree.source, sequence)
        if key in tree.ingress_seen:
            return None
        tree.ingress_seen.add(key)
        return Payload(source=tree.source, sequence=sequence, content=content)

    def copy(self, tree_id: TreeId) -> Tuple[ReceiverId, ...]:
        """Receiver snapshot taken when the forwarder replicates the payload."""
        return tuple(sorted(self.trees[tree_id].members))

    def deliver(
        self, tree_id: TreeId, members: Tuple[ReceiverId, ...], payload: Payload, now: int
    ) -> Dict[str, int]:
        counts = {
            DeliveryOutcome.DELIVERED: 0,
            DeliveryOutcome.DUPLICATE_SUPPRESSED: 0,
            DeliveryOutcome.DUPLICATE_DELIVERED: 0,
            DeliveryOutcome.UNSUBSCRIBED: 0,
            DeliveryOutcome.DETACHED: 0,
        }
        for receiver_id in members:
            outcome = self.receivers[receiver_id].deliver(tree_id, payload, now)
            counts[outcome] += 1
        return counts

    # -- accounting -------------------------------------------------------------

    def membership_entries(self) -> int:
        return sum(len(tree.members) for tree in self.trees.values())

    def dedup_entries(self) -> int:
        return sum(receiver.dedup_entries for receiver in self.receivers.values())

    def ingress_entries(self) -> int:
        return sum(len(tree.ingress_seen) for tree in self.trees.values())

    def table_entries(self) -> int:
        """Forwarding-table footprint: memberships + ingress dedup + delivery dedup."""
        return self.membership_entries() + self.ingress_entries() + self.dedup_entries()
