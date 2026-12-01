"""Stable ownership shared by write, point-read and migration paths."""
from bisect import bisect_left
from hashlib import blake2b
from uuid import UUID

def token(value):
    return int.from_bytes(blake2b(value, digest_size=8).digest(), 'big')

class Ring:
    def __init__(self, nodes, replicas=256):
        self.nodes = tuple(nodes)
        if not self.nodes or len(set(nodes)) != len(nodes) or replicas < 1:
            raise ValueError('Expected unique nodes and a positive virtual-node count.')
        entries = sorted((token(f'v1:{node}:{i}'.encode()), node)
                         for node in nodes for i in range(replicas))
        self.positions, self.owners = zip(*entries)
        if len(set(self.positions)) != len(entries):
            raise ValueError('Virtual node token collision')

    def owner(self, event_id):
        position = bisect_left(self.positions, token(UUID(str(event_id)).bytes))
        return self.owners[position % len(self.positions)]
