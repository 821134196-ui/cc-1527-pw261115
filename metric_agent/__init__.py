"""Disk-constrained edge metrics agent.

Modules
-------
intervals   Shared half-open TimeGrid/Interval semantics, drift correction,
            gap-vs-zero accumulators (used by both cache and alerts).
model       Domain dataclasses and rule/protection configuration.
disk        Byte-accounted simulated filesystem and real managed file store.
ledger      Append-only explicit-drop audit log.
retention   Fixed-downsample vs anomaly-preserving strategies and store.
alerts      Strategy-agnostic alert engine with ledger-backed gap causation.
agent       Streaming orchestrator, offline spool, pressure compaction, gateway.
scenario    Deterministic drift/outage/disk-full fixture generator.
comparison  Side-by-side run, verification checks and report rendering.
cli         Command line entry point.
"""

__version__ = "1.0.0"
