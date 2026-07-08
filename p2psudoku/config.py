"""Tunable parameters for the network. All time values are seconds."""

from dataclasses import dataclass


@dataclass
class Config:
    # --- Kademlia parameters ---
    k: int = 3                # replication factor / bucket size
    alpha: int = 3            # lookup parallelism
    id_bits: int = 160        # SHA-1 ID space

    # --- Sudoku task parameters ---
    expand_layers: int = 2    # how many tree layers the closest owner expands
    work_delay: float = 0.0   # artificial minimum seconds per subtask, to make
                              # cooperation/fault-tolerance visible in demos

    # --- Work acquisition strategy (all False = plain random search, as in
    # the original design; all True = the work-stealing ladder:
    # own branch -> own queue -> last victim -> random steal) ---
    continue_own_branch: bool = True  # after a split, keep the leftmost child
    serve_own_queue: bool = True      # take own guarded open tasks, newest
                                      # first (remote askers get the oldest)
    sticky_victim: bool = True        # re-ask the last productive guard once
                                      # before probing a fresh random id

    # --- Timing ---
    rpc_timeout: float = 3.0
    heartbeat_interval: float = 3.0   # worker -> guards while solving
    lease_timeout: float = 12.0       # no heartbeat for this long => worker dead
    lease_check_interval: float = 1.0
    worker_poll: float = 1.5          # idle worker looks for work this often
    republish_interval: float = 20.0  # guards re-store data at current k closest
    refresh_interval: float = 30.0    # routing table refresh (random lookup)
    expand_takeover_timeout: float = 25.0  # owners take over a stalled expansion
