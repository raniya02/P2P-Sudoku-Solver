"""Kademlia routing table: 160 k-buckets with least-recently-seen eviction."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Contact:
    node_id: int
    host: str
    port: int

    @property
    def addr(self):
        return (self.host, self.port)

    def to_wire(self):
        return [format(self.node_id, "040x"), self.host, self.port]

    @staticmethod
    def from_wire(w):
        return Contact(int(w[0], 16), w[1], int(w[2]))

    def short(self):
        return format(self.node_id, "040x")[:8]


def short_id(node_id):
    return format(node_id, "040x")[:8]


class RoutingTable:
    def __init__(self, own_id, k, id_bits=160):
        self.own_id = own_id
        self.k = k
        self.buckets = [[] for _ in range(id_bits)]

    def _bucket(self, node_id):
        return self.buckets[(node_id ^ self.own_id).bit_length() - 1]

    def add(self, contact):
        """Insert/refresh a contact.  Buckets are kept in least-recently-seen
        order (index 0 = oldest).  If the bucket is full, the caller receives
        the oldest contact so it can ping it and decide about eviction.
        """
        if contact.node_id == self.own_id:
            return None
        bucket = self._bucket(contact.node_id)
        for i, c in enumerate(bucket):
            if c.node_id == contact.node_id:
                bucket.pop(i)
                bucket.append(contact)  # refresh recency (and host/port)
                return None
        if len(bucket) < self.k:
            bucket.append(contact)
            return None
        return bucket[0]  # full: candidate for eviction check

    def remove(self, node_id):
        bucket = self._bucket(node_id)
        for i, c in enumerate(bucket):
            if c.node_id == node_id:
                bucket.pop(i)
                return True
        return False

    def closest(self, target, count):
        contacts = [c for b in self.buckets for c in b]
        contacts.sort(key=lambda c: c.node_id ^ target)
        return contacts[:count]

    def all_contacts(self):
        return [c for b in self.buckets for c in b]

    def __len__(self):
        return sum(len(b) for b in self.buckets)
