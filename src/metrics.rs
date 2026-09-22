//! Zero-cost observability for the spend path.
//!
//! Thread-local counters avoid atomic contention. Cache-line padding
//! prevents false sharing between cores.
//!
//! # Verified — F-G6-022 (positive verification, label-cardinality bound)
//!
//! Every labelled metric in this file is keyed by a fixed-cardinality
//! enum with a `const all()` slice — [`Outcome`], [`OpCode`],
//! [`MigrationLabel`], [`SwimChurnKind`]. No metric
//! is ever labelled by a user-controlled string (client IP, request
//! path, txid, peer address). Prometheus label cardinality is therefore
//! bounded at compile time, which is load-bearing for the scrape
//! cost / dashboard correctness contract.
//!
//! Future PRs that add a `.with_label_values(...)` style API or a
//! `String`-keyed label MUST re-audit this invariant. The matching
//! HTTP-side check lives in `crate::server::http::http_span_for`
//! (F-G6-013), which keeps OTLP span attributes equally bounded.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

/// Number of distinct [`OpCode`] values tracked by [`OpOutcomeCounters`].
///
/// Kept as a separate `const` because Rust does not yet allow taking
/// `OpCode::all().len()` in a const context when `all()` returns a slice.
pub const OP_CARDINALITY: usize = 16;

/// Number of distinct [`Outcome`] values tracked by [`LabeledCounter`].
pub const OUTCOME_CARDINALITY: usize = 8;

/// Cache-line-padded atomic counter to prevent false sharing.
///
/// Uses `#[repr(align(128))]` to cover both 64-byte and 128-byte
/// cache line architectures. Each counter occupies its own cache line
/// so that concurrent increments on different counters never cause
/// invalidation traffic.
#[repr(align(128))]
pub struct PaddedCounter {
    value: AtomicU64,
}

impl Default for PaddedCounter {
    fn default() -> Self {
        Self::new()
    }
}

impl PaddedCounter {
    /// Create a new counter initialized to 0.
    pub const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }

    /// Increment the counter by 1.
    #[inline(always)]
    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment the counter by `n`.
    #[inline(always)]
    pub fn add(&self, n: u64) {
        self.value.fetch_add(n, Ordering::Relaxed);
    }

    /// Increment the counter by `n`. Alias for [`PaddedCounter::add`],
    /// named to read naturally at call sites that track batch sizes
    /// (e.g., `counter.inc_by(items.len() as u64)`).
    #[inline(always)]
    pub fn inc_by(&self, n: u64) {
        self.value.fetch_add(n, Ordering::Relaxed);
    }

    /// Read the current value.
    ///
    /// Uses `Relaxed` ordering — the returned value may lag behind
    /// concurrent increments, but is suitable for monitoring.
    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }

    /// Reset to zero and return the previous value.
    ///
    /// Useful for periodic metric snapshots where the caller wants
    /// a delta since the last read.
    pub fn take(&self) -> u64 {
        self.value.swap(0, Ordering::Relaxed)
    }
}

/// Number of writers currently executing inside a secondary-index commit.
/// A gauge, not a monotonic counter. Process-global and decoupled from
/// `ThreadMetrics` so it works even before `init_dispatch_metrics` runs.
static WRITERS_IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
/// High-water mark of [`WRITERS_IN_FLIGHT`]. Reset between measured runs.
static WRITERS_IN_FLIGHT_MAX: AtomicU64 = AtomicU64::new(0);

/// RAII guard: increments the in-flight-writers gauge on creation and
/// decrements it on drop, updating the high-water mark.
#[must_use = "the gauge decrements when this guard is dropped"]
pub struct WriterGauge {
    _private: (),
}

impl Drop for WriterGauge {
    fn drop(&mut self) {
        WRITERS_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Enter the secondary-index critical section: bump the in-flight gauge and
/// the high-water mark. The returned guard restores the gauge on drop.
pub fn writer_enter() -> WriterGauge {
    let now = WRITERS_IN_FLIGHT.fetch_add(1, Ordering::Relaxed) + 1;
    WRITERS_IN_FLIGHT_MAX.fetch_max(now, Ordering::Relaxed);
    WriterGauge { _private: () }
}

/// Current number of writers in flight.
pub fn writers_in_flight() -> u64 {
    WRITERS_IN_FLIGHT.load(Ordering::Relaxed)
}

/// High-water mark of concurrent writers observed since the last reset.
pub fn writers_in_flight_max() -> u64 {
    WRITERS_IN_FLIGHT_MAX.load(Ordering::Relaxed)
}

/// Reset the high-water mark to the current in-flight count (call before a
/// measured run so prior load does not pollute the reading).
pub fn reset_writers_max() {
    WRITERS_IN_FLIGHT_MAX.store(WRITERS_IN_FLIGHT.load(Ordering::Relaxed), Ordering::Relaxed);
}

/// Fixed-size array of [`PaddedCounter`]s indexed by an enum discriminant.
///
/// Each cell is cache-line padded so concurrent increments on different
/// labels never cause false-sharing. The hot-path cost of [`inc`](Self::inc)
/// is a single `fetch_add` — identical to [`PaddedCounter::inc`] — and
/// there is no allocation or string interning.
///
/// Indexed by any type that implements `Into<usize>` and maps to
/// `0..N`. In practice we use the [`Outcome`] enum with `as u8 as usize`.
#[repr(align(128))]
pub struct LabeledCounter<const N: usize> {
    cells: [PaddedCounter; N],
}

impl<const N: usize> Default for LabeledCounter<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> LabeledCounter<N> {
    /// Create a new labeled counter with all cells zeroed.
    #[allow(clippy::declare_interior_mutable_const)]
    pub const fn new() -> Self {
        // `PaddedCounter::new()` is const so we can build the array with a
        // `const` initializer element — this keeps the struct usable in
        // `static` context.
        const ZERO: PaddedCounter = PaddedCounter::new();
        Self { cells: [ZERO; N] }
    }

    /// Increment the cell at index `idx`.
    ///
    /// Out-of-range indices are silently dropped — they cannot occur
    /// through the safe typed API ([`OpOutcomeCounters::inc`]), only via
    /// unchecked callers passing a raw `usize`. This preserves the hot-path
    /// invariant that `inc` never allocates and never panics.
    #[inline(always)]
    pub fn inc(&self, idx: usize) {
        if idx < N {
            self.cells[idx].inc();
        }
    }

    /// Add `n` to the cell at index `idx`.
    #[inline(always)]
    pub fn inc_by(&self, idx: usize, n: u64) {
        if idx < N {
            self.cells[idx].inc_by(n);
        }
    }

    /// Read the current value of the cell at `idx`. Returns 0 for
    /// out-of-range indices.
    pub fn get(&self, idx: usize) -> u64 {
        if idx < N { self.cells[idx].get() } else { 0 }
    }
}

/// Outcome of a single operation item on the request path.
///
/// Used as the right-hand label on the [`OpOutcomeCounters`] table.
/// The discriminant doubles as the index into the underlying
/// [`LabeledCounter`] cells — do **not** reorder variants without also
/// updating the serialized Prometheus output.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Operation fully applied (e.g., UTXO transitioned to SPENT,
    /// record created, slot frozen, etc.).
    Ok = 0,
    /// Operation was a no-op because the requested state was already
    /// present (e.g., re-spend with the same spending data, unspend
    /// of an already-unspent slot).
    Idempotent = 1,
    /// Target transaction does not exist in the index.
    ErrNotFound = 2,
    /// Slot conflicted with another mutation (e.g., already spent by
    /// a different spender, conflicting-tx flag set).
    ErrConflicting = 3,
    /// UTXO is frozen / locked and cannot be mutated.
    ErrFrozen = 4,
    /// Persistent-storage I/O error (device read/write failed or DAH
    /// config would overflow).
    ErrStorage = 5,
    /// Request was routed to the wrong node — client redirected.
    Redirect = 6,
    /// Any other validation failure not captured by the buckets above
    /// (e.g., hash mismatch, out-of-range vout, coinbase immaturity).
    Other = 7,
}

impl Outcome {
    /// Prometheus label value for this outcome. Stable across releases.
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Idempotent => "idempotent",
            Outcome::ErrNotFound => "err_not_found",
            Outcome::ErrConflicting => "err_conflicting",
            Outcome::ErrFrozen => "err_frozen",
            Outcome::ErrStorage => "err_storage",
            Outcome::Redirect => "redirect",
            Outcome::Other => "other",
        }
    }

    /// All outcome variants in discriminant order. Used during scrape.
    pub fn all() -> &'static [Outcome] {
        &[
            Outcome::Ok,
            Outcome::Idempotent,
            Outcome::ErrNotFound,
            Outcome::ErrConflicting,
            Outcome::ErrFrozen,
            Outcome::ErrStorage,
            Outcome::Redirect,
            Outcome::Other,
        ]
    }
}

/// High-level operation type tracked by [`OpOutcomeCounters`].
///
/// The discriminant is the index into the underlying
/// [`OpOutcomeCounters::per`] array — do **not** reorder without
/// updating the Prometheus output.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCode {
    /// Spend a UTXO.
    Spend = 0,
    /// Unspend a UTXO.
    Unspend = 1,
    /// Create a new record.
    Create = 2,
    /// Attach a mined-block record.
    SetMined = 3,
    /// Freeze a UTXO.
    Freeze = 4,
    /// Unfreeze a UTXO.
    Unfreeze = 5,
    /// Reassign a UTXO hash.
    Reassign = 6,
    /// Set/clear the conflicting flag on a transaction.
    SetConflicting = 7,
    /// Set/clear the locked flag on a transaction.
    SetLocked = 8,
    /// Update the preserve-until height.
    PreserveUntil = 9,
    /// Delete a record.
    Delete = 10,
    /// Mark tx as on-longest-chain.
    MarkLongestChain = 11,
    /// Read a transaction (get).
    Get = 12,
    /// Read spend state for a specific slot (get_spend).
    GetSpend = 13,
    /// Remove a child from a parent's conflicting-children list.
    RemoveConflictingChild = 14,
    /// Query all transactions flagged conflicting.
    QueryConflicting = 15,
}

impl OpCode {
    /// Prometheus label value for this opcode. Stable across releases.
    pub fn as_str(self) -> &'static str {
        match self {
            OpCode::Spend => "spend",
            OpCode::Unspend => "unspend",
            OpCode::Create => "create",
            OpCode::SetMined => "set_mined",
            OpCode::Freeze => "freeze",
            OpCode::Unfreeze => "unfreeze",
            OpCode::Reassign => "reassign",
            OpCode::SetConflicting => "set_conflicting",
            OpCode::SetLocked => "set_locked",
            OpCode::PreserveUntil => "preserve_until",
            OpCode::Delete => "delete",
            OpCode::MarkLongestChain => "mark_longest_chain",
            OpCode::Get => "get",
            OpCode::GetSpend => "get_spend",
            OpCode::RemoveConflictingChild => "remove_conflicting_child",
            OpCode::QueryConflicting => "query_conflicting",
        }
    }

    /// All opcode variants in discriminant order. Used during scrape.
    pub fn all() -> &'static [OpCode] {
        &[
            OpCode::Spend,
            OpCode::Unspend,
            OpCode::Create,
            OpCode::SetMined,
            OpCode::Freeze,
            OpCode::Unfreeze,
            OpCode::Reassign,
            OpCode::SetConflicting,
            OpCode::SetLocked,
            OpCode::PreserveUntil,
            OpCode::Delete,
            OpCode::MarkLongestChain,
            OpCode::Get,
            OpCode::GetSpend,
            OpCode::RemoveConflictingChild,
            OpCode::QueryConflicting,
        ]
    }
}

/// Two-dimensional `{op, outcome}` counter table.
///
/// Layout: `OP_CARDINALITY × OUTCOME_CARDINALITY` cells (14 × 8 = 112 at
/// the time of writing). Each cell is a cache-line-padded
/// [`PaddedCounter`]; total memory footprint is approximately 14 KB
/// (112 × 128 B). Hot-path cost per [`inc`](Self::inc) is a single
/// `fetch_add` — no allocation, no string interning, no branches that
/// depend on label values.
#[repr(align(128))]
pub struct OpOutcomeCounters {
    /// Per-opcode outcome counters. Indexed by `op as usize`.
    pub per: [LabeledCounter<OUTCOME_CARDINALITY>; OP_CARDINALITY],
}

impl Default for OpOutcomeCounters {
    fn default() -> Self {
        Self::new()
    }
}

impl OpOutcomeCounters {
    /// Create a new counters table with all cells zeroed.
    #[allow(clippy::declare_interior_mutable_const)]
    pub const fn new() -> Self {
        const ZERO: LabeledCounter<OUTCOME_CARDINALITY> =
            LabeledCounter::<OUTCOME_CARDINALITY>::new();
        Self {
            per: [ZERO; OP_CARDINALITY],
        }
    }

    /// Increment the `(op, outcome)` cell by 1.
    ///
    /// Hot-path: one `fetch_add` (Relaxed), no allocation.
    #[inline(always)]
    pub fn inc(&self, op: OpCode, outcome: Outcome) {
        let op_idx = op as u8 as usize;
        if op_idx < OP_CARDINALITY {
            self.per[op_idx].inc(outcome as u8 as usize);
        }
    }

    /// Increment the `(op, outcome)` cell by `n`.
    #[inline(always)]
    pub fn inc_by(&self, op: OpCode, outcome: Outcome, n: u64) {
        let op_idx = op as u8 as usize;
        if op_idx < OP_CARDINALITY {
            self.per[op_idx].inc_by(outcome as u8 as usize, n);
        }
    }

    /// Read the current value of the `(op, outcome)` cell.
    pub fn get(&self, op: OpCode, outcome: Outcome) -> u64 {
        let op_idx = op as u8 as usize;
        if op_idx < OP_CARDINALITY {
            self.per[op_idx].get(outcome as u8 as usize)
        } else {
            0
        }
    }
}

/// Thread-safe metrics for all operation types.
///
/// All counters use `Relaxed` ordering for minimal overhead (~1ns per increment).
/// Counters are cache-line padded to prevent false sharing between cores.
pub struct ThreadMetrics {
    /// Total spend operations attempted.
    pub spends_attempted: PaddedCounter,
    /// Spend operations that succeeded (UTXO status changed to SPENT).
    pub spends_succeeded: PaddedCounter,
    /// Spend operations that were idempotent (same spending data).
    pub spends_idempotent: PaddedCounter,
    /// Spend operations that failed validation.
    pub spends_failed: PaddedCounter,
    /// Total unspend operations attempted.
    pub unspends_attempted: PaddedCounter,
    /// Unspend operations that succeeded.
    pub unspends_succeeded: PaddedCounter,
    /// Unspend no-ops (already unspent).
    pub unspends_noop: PaddedCounter,
    /// Unspend operations that failed.
    pub unspends_failed: PaddedCounter,
    /// Total spendMulti batches processed.
    pub spend_multi_batches: PaddedCounter,
    /// Total spend items (across all batches) submitted to handle_spend_batch.
    pub spend_multi_items_attempted: PaddedCounter,
    /// Spend items that changed a slot from UNSPENT to SPENT.
    pub spend_multi_items_succeeded: PaddedCounter,
    /// Spend items observed as idempotent re-spends (slot already SPENT with
    /// the same spending data).
    pub spend_multi_items_idempotent: PaddedCounter,
    /// Spend items that failed validation (hash mismatch, frozen, etc.).
    pub spend_multi_items_failed: PaddedCounter,
    /// Total unspendMulti batches processed.
    pub unspend_multi_batches: PaddedCounter,
    /// Total unspend items submitted to handle_unspend_batch.
    pub unspend_multi_items_attempted: PaddedCounter,
    /// Unspend items that changed a slot from SPENT back to UNSPENT.
    pub unspend_multi_items_succeeded: PaddedCounter,
    /// Unspend items that were a no-op because the slot was already unspent.
    pub unspend_multi_items_idempotent: PaddedCounter,
    /// Unspend items that failed validation (frozen, pruned, hash mismatch).
    pub unspend_multi_items_failed: PaddedCounter,
    /// DAH index insertions.
    pub dah_inserts: PaddedCounter,
    /// DAH index removals.
    pub dah_removes: PaddedCounter,
    /// Total create operations attempted.
    pub creates_attempted: PaddedCounter,
    /// Create operations that succeeded.
    pub creates_succeeded: PaddedCounter,
    /// Create operations that failed (duplicate, storage error, etc.).
    pub creates_failed: PaddedCounter,
    /// Total setMined operations attempted.
    pub set_mined_attempted: PaddedCounter,
    /// setMined operations that succeeded.
    pub set_mined_succeeded: PaddedCounter,
    /// Total setMined items attempted (batched).
    pub set_mined_items_attempted: PaddedCounter,
    /// setMined items that succeeded.
    pub set_mined_items_succeeded: PaddedCounter,
    /// setMined items that failed validation.
    pub set_mined_items_failed: PaddedCounter,
    /// Total get operations attempted.
    pub gets_attempted: PaddedCounter,
    /// Get operations that succeeded.
    pub gets_succeeded: PaddedCounter,
    /// Get operations where the txid did not exist.
    pub gets_not_found: PaddedCounter,
    /// Get operations that failed (I/O error, redirect, etc.).
    pub gets_failed: PaddedCounter,
    /// Total freeze operations attempted.
    pub freezes_attempted: PaddedCounter,
    /// Freeze operations that succeeded.
    pub freezes_succeeded: PaddedCounter,
    /// Freeze operations that failed.
    pub freezes_failed: PaddedCounter,
    /// Total unfreeze operations attempted.
    pub unfreezes_attempted: PaddedCounter,
    /// Unfreeze operations that succeeded.
    pub unfreezes_succeeded: PaddedCounter,
    /// Unfreeze operations that failed.
    pub unfreezes_failed: PaddedCounter,
    /// Total delete operations attempted.
    pub deletes_attempted: PaddedCounter,
    /// Delete operations that succeeded.
    pub deletes_succeeded: PaddedCounter,
    /// Delete operations that failed.
    pub deletes_failed: PaddedCounter,
    /// Records reclaimed by the DAH sweep as HELD REPLICA COPIES — this node
    /// stored them but did not master them (spec §3.18.1). Counted separately
    /// from `deletes_succeeded` (which includes them) because it answers the
    /// one question the coarse counter cannot: is replica-side GC running at
    /// all? Under RF > 1 roughly `(RF-1)/RF` of a node's device is replica
    /// copies, and this counter staying at zero on a busy clustered node means
    /// that share is not being reclaimed.
    pub deletes_held_copy_reclaimed: PaddedCounter,
    /// Deletes that COMMITTED (their `RedoOp::FreeRegion` is durable) but hit a
    /// device error afterwards — the on-device deleted-record marker, its fsync,
    /// or a secondary-index removal.
    ///
    /// These are the only errors in the codebase that mean "the operation
    /// SUCCEEDED and the device is failing". `Engine::delete_inner` completes
    /// every bookkeeping step and then returns the error, so the caller sees an
    /// ordinary `StorageError`: the client maps it to `ERR_STORAGE_IO` and the
    /// replication-compensation path keeps the intent PENDING (both safe and
    /// convergent — a retry resolves to `TxNotFound`). Neither consumer can tell
    /// this apart from "the delete did not happen", so during an incident this
    /// counter is the only signal that the record IS gone and the device — not
    /// the delete path — is what needs attention. A non-zero value should be
    /// read as a failing device, never as lost deletes.
    pub deletes_committed_with_device_error: PaddedCounter,
    /// Total preserve_until operations attempted.
    pub preserve_until_attempted: PaddedCounter,
    /// preserve_until operations that succeeded.
    pub preserve_until_succeeded: PaddedCounter,
    /// preserve_until operations that failed.
    pub preserve_until_failed: PaddedCounter,
    /// Total markOnLongestChain operations attempted.
    pub mark_longest_chain_attempted: PaddedCounter,
    /// markOnLongestChain operations that succeeded.
    pub mark_longest_chain_succeeded: PaddedCounter,
    /// markOnLongestChain operations that failed.
    pub mark_longest_chain_failed: PaddedCounter,
    /// Total reassign operations attempted.
    pub reassign_attempted: PaddedCounter,
    /// Reassign operations that succeeded.
    pub reassign_succeeded: PaddedCounter,
    /// Reassign operations that failed.
    pub reassign_failed: PaddedCounter,
    /// Total set_conflicting operations attempted.
    pub set_conflicting_attempted: PaddedCounter,
    /// set_conflicting operations that succeeded.
    pub set_conflicting_succeeded: PaddedCounter,
    /// set_conflicting operations that failed.
    pub set_conflicting_failed: PaddedCounter,
    /// Total remove_conflicting_child batches attempted.
    pub remove_conflicting_child_attempted: PaddedCounter,
    /// remove_conflicting_child items that succeeded.
    pub remove_conflicting_child_succeeded: PaddedCounter,
    /// remove_conflicting_child items that failed.
    pub remove_conflicting_child_failed: PaddedCounter,
    /// Total query_conflicting requests attempted.
    pub query_conflicting_attempted: PaddedCounter,
    /// query_conflicting requests that succeeded.
    pub query_conflicting_succeeded: PaddedCounter,
    /// query_conflicting requests that failed.
    pub query_conflicting_failed: PaddedCounter,
    /// Total set_locked operations attempted.
    pub set_locked_attempted: PaddedCounter,
    /// set_locked operations that succeeded.
    pub set_locked_succeeded: PaddedCounter,
    /// set_locked operations that failed.
    pub set_locked_failed: PaddedCounter,
    /// Writes ACKed to client without full replication (best_effort degraded).
    ///
    /// This counter ticks whenever best-effort replication could not ACK all
    /// target replicas but at least *one* replica succeeded — the write is
    /// still multi-node durable, but the configured ACK policy was not fully
    /// met. Clients receive STATUS_OK in this case.
    pub replication_degraded_acks: PaddedCounter,
    /// Writes responded to with `STATUS_DEGRADED_DURABILITY` — i.e., the
    /// mutation was applied and redo-durable locally, but **zero** replicas
    /// ACKed and best-effort mode suppressed the error. Durability collapsed
    /// to single-node for these writes; a master crash before catch-up
    /// streaming loses them. Operators should alert on any non-zero rate.
    pub repl_degraded_durability: PaddedCounter,
    /// Incremented every time a stale-routed client request is redirected
    /// to the correct master (`ERR_REDIRECT` reply emitted). A non-zero
    /// rate is expected during topology changes; a persistently high rate
    /// indicates clients are not refreshing their routing table.
    pub stale_routing_request_total: PaddedCounter,
    /// P2.2: incremented every time `InflightBytesLimiter::try_acquire`
    /// in `server::mod` returns `None` because admitting the requested
    /// frame would exceed `ServerConfig::max_inflight_request_bytes`. The
    /// server already sends an error response on this path, but pre-fix
    /// the rejection was silent on the observability surface — operators
    /// had no way to alert on backpressure-induced rejections. A non-zero
    /// rate is a clear signal that either the limit is too low for the
    /// current ingress, the client side is mis-batching, or a slow
    /// downstream is stretching frame lifetime.
    pub inflight_bytes_rejected_total: PaddedCounter,

    /// Labeled `{op, outcome}` counter table — replaces the scalar
    /// per-op counters above for cardinality-rich dashboards.
    ///
    /// For the duration of Phase 2 observability the old scalar fields
    /// (`spends_succeeded`, `spends_failed`, `creates_succeeded`, etc.)
    /// are dual-written alongside `operations` so existing dashboards and
    /// tests keep passing. A follow-up will retire the scalar fields once
    /// all downstream consumers have migrated to the labeled form.
    pub operations: OpOutcomeCounters,
}

impl Default for ThreadMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ThreadMetrics {
    /// Create a new metrics instance with all counters at zero.
    pub const fn new() -> Self {
        Self {
            spends_attempted: PaddedCounter::new(),
            spends_succeeded: PaddedCounter::new(),
            spends_idempotent: PaddedCounter::new(),
            spends_failed: PaddedCounter::new(),
            unspends_attempted: PaddedCounter::new(),
            unspends_succeeded: PaddedCounter::new(),
            unspends_noop: PaddedCounter::new(),
            unspends_failed: PaddedCounter::new(),
            spend_multi_batches: PaddedCounter::new(),
            spend_multi_items_attempted: PaddedCounter::new(),
            spend_multi_items_succeeded: PaddedCounter::new(),
            spend_multi_items_idempotent: PaddedCounter::new(),
            spend_multi_items_failed: PaddedCounter::new(),
            unspend_multi_batches: PaddedCounter::new(),
            unspend_multi_items_attempted: PaddedCounter::new(),
            unspend_multi_items_succeeded: PaddedCounter::new(),
            unspend_multi_items_idempotent: PaddedCounter::new(),
            unspend_multi_items_failed: PaddedCounter::new(),
            dah_inserts: PaddedCounter::new(),
            dah_removes: PaddedCounter::new(),
            creates_attempted: PaddedCounter::new(),
            creates_succeeded: PaddedCounter::new(),
            creates_failed: PaddedCounter::new(),
            set_mined_attempted: PaddedCounter::new(),
            set_mined_succeeded: PaddedCounter::new(),
            set_mined_items_attempted: PaddedCounter::new(),
            set_mined_items_succeeded: PaddedCounter::new(),
            set_mined_items_failed: PaddedCounter::new(),
            gets_attempted: PaddedCounter::new(),
            gets_succeeded: PaddedCounter::new(),
            gets_not_found: PaddedCounter::new(),
            gets_failed: PaddedCounter::new(),
            freezes_attempted: PaddedCounter::new(),
            freezes_succeeded: PaddedCounter::new(),
            freezes_failed: PaddedCounter::new(),
            unfreezes_attempted: PaddedCounter::new(),
            unfreezes_succeeded: PaddedCounter::new(),
            unfreezes_failed: PaddedCounter::new(),
            deletes_attempted: PaddedCounter::new(),
            deletes_succeeded: PaddedCounter::new(),
            deletes_failed: PaddedCounter::new(),
            deletes_held_copy_reclaimed: PaddedCounter::new(),
            deletes_committed_with_device_error: PaddedCounter::new(),
            preserve_until_attempted: PaddedCounter::new(),
            preserve_until_succeeded: PaddedCounter::new(),
            preserve_until_failed: PaddedCounter::new(),
            mark_longest_chain_attempted: PaddedCounter::new(),
            mark_longest_chain_succeeded: PaddedCounter::new(),
            mark_longest_chain_failed: PaddedCounter::new(),
            reassign_attempted: PaddedCounter::new(),
            reassign_succeeded: PaddedCounter::new(),
            reassign_failed: PaddedCounter::new(),
            set_conflicting_attempted: PaddedCounter::new(),
            set_conflicting_succeeded: PaddedCounter::new(),
            set_conflicting_failed: PaddedCounter::new(),
            remove_conflicting_child_attempted: PaddedCounter::new(),
            remove_conflicting_child_succeeded: PaddedCounter::new(),
            remove_conflicting_child_failed: PaddedCounter::new(),
            query_conflicting_attempted: PaddedCounter::new(),
            query_conflicting_succeeded: PaddedCounter::new(),
            query_conflicting_failed: PaddedCounter::new(),
            set_locked_attempted: PaddedCounter::new(),
            set_locked_succeeded: PaddedCounter::new(),
            set_locked_failed: PaddedCounter::new(),
            replication_degraded_acks: PaddedCounter::new(),
            repl_degraded_durability: PaddedCounter::new(),
            stale_routing_request_total: PaddedCounter::new(),
            inflight_bytes_rejected_total: PaddedCounter::new(),
            operations: OpOutcomeCounters::new(),
        }
    }
}

/// Number of histogram buckets.
///
/// Bucket layout (nanoseconds): bucket `i` covers `[128 * 2^(i-1), 128 * 2^i)`
/// for `i >= 1`; bucket 0 covers `[0, 128)`. The final bucket
/// (`i == NUM_BUCKETS - 1`) is open-ended and rendered as `+Inf` in
/// Prometheus output regardless of the formal upper bound.
///
/// - 0:  \[0, 128) ns
/// - 1:  \[128, 256) ns
/// - 2:  \[256, 512) ns
/// - ...
/// - 22: \[268_435_456, 536_870_912) ns  (~0.27s, ~0.54s)
/// - 23: \[536_870_912, 1_073_741_824) ns  (~0.54s, ~1.07s)
/// - 24: \[1_073_741_824, infinity) ns  (~1.07s+, open-ended → `+Inf`)
///
/// F-G6-023: the previous comment said bucket 23 was `[1s, 2s)`, which
/// disagreed with `bucket_upper_ns_at(i) = 128 << i`. The implementation
/// is the source of truth; the comment is corrected here. The renderer
/// emits one Prometheus `_bucket{le="..."}` line per bucket and uses
/// `+Inf` for the last bucket only, so percentile estimates retain
/// resolution all the way up to bucket 23's upper bound (~1.07s).
const NUM_BUCKETS: usize = 25;

/// Latency histogram with fixed log2 buckets.
///
/// Records latency values with zero allocation overhead. Each bucket
/// covers a power-of-2 range in nanoseconds, starting at 128ns.
/// This gives useful resolution from sub-microsecond up to multi-second
/// latencies with only 25 buckets.
///
/// All operations use `Relaxed` atomic ordering so recording a value
/// costs only a few nanoseconds.
#[repr(align(128))]
pub struct LatencyHistogram {
    buckets: [AtomicU64; NUM_BUCKETS],
    sum_ns: AtomicU64,
    count: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// Create a new empty histogram.
    #[allow(clippy::declare_interior_mutable_const)]
    pub const fn new() -> Self {
        const ZERO: AtomicU64 = AtomicU64::new(0);
        Self {
            buckets: [ZERO; NUM_BUCKETS],
            sum_ns: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    /// Record a latency value in nanoseconds.
    ///
    /// Finds the appropriate log2 bucket and atomically increments it.
    /// Also updates the running sum and count for mean calculation.
    #[inline(always)]
    pub fn record_ns(&self, ns: u64) {
        let bucket = if ns == 0 {
            0
        } else {
            let log2 = 63 - ns.leading_zeros() as usize;
            // Shift so bucket 0 covers [0, 128) — i.e., subtract 7 from log2
            if log2 < 7 {
                0
            } else {
                (log2 - 7).min(NUM_BUCKETS - 1)
            }
        };
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Record the elapsed time since `start`.
    ///
    /// Convenience wrapper that computes `start.elapsed()` and records
    /// the result in nanoseconds.
    #[inline(always)]
    pub fn record_since(&self, start: Instant) {
        let elapsed = start.elapsed().as_nanos() as u64;
        self.record_ns(elapsed);
    }

    /// Total number of recorded values.
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Sum of all recorded values in nanoseconds.
    pub fn sum_ns(&self) -> u64 {
        self.sum_ns.load(Ordering::Relaxed)
    }

    /// Mean latency in nanoseconds, or 0 if no values recorded.
    pub fn mean_ns(&self) -> u64 {
        self.sum_ns().checked_div(self.count()).unwrap_or(0)
    }

    /// Approximate percentile (0.0–1.0). Returns the upper bound of the
    /// bucket containing the target rank.
    ///
    /// For example, `percentile_ns(0.99)` returns the upper bound of the
    /// bucket that contains the 99th-percentile value. Returns 0 if no
    /// values have been recorded.
    pub fn percentile_ns(&self, p: f64) -> u64 {
        let total = self.count();
        if total == 0 {
            return 0;
        }
        let target = (total as f64 * p).ceil() as u64;
        let mut cumulative: u64 = 0;
        for (i, bucket) in self.buckets.iter().enumerate() {
            cumulative += bucket.load(Ordering::Relaxed);
            if cumulative >= target {
                // Return upper bound of this bucket
                if i == 0 {
                    return 128;
                }
                if i >= NUM_BUCKETS - 1 {
                    return u64::MAX;
                }
                return 128u64 << i;
            }
        }
        u64::MAX
    }

    /// Number of histogram buckets. Matches the layout used by
    /// [`bucket_counts`](Self::bucket_counts) and
    /// [`bucket_upper_ns_at`](Self::bucket_upper_ns_at).
    pub const fn num_buckets() -> usize {
        NUM_BUCKETS
    }

    /// Snapshot of the per-bucket counts, in bucket order.
    ///
    /// Bucket `i` holds the number of samples whose latency fell into the
    /// `i`-th log₂ range. Bucket 0 covers `[0, 128) ns`, and each subsequent
    /// bucket doubles up to a final open-ended bucket at the end. Used by
    /// the `/metrics` endpoint to emit cumulative Prometheus histogram
    /// buckets without touching the hot `record_ns` path.
    pub fn bucket_counts(&self) -> [u64; NUM_BUCKETS] {
        let mut out = [0u64; NUM_BUCKETS];
        for (i, b) in self.buckets.iter().enumerate() {
            out[i] = b.load(Ordering::Relaxed);
        }
        out
    }

    /// Upper bound (exclusive) of bucket `i`, in nanoseconds.
    ///
    /// Bucket 0 is `[0, 128)`, bucket 1 is `[128, 256)`, … bucket 23 is
    /// `[536_870_912, 1_073_741_824)` ns (~0.54s, ~1.07s) — upper bound
    /// `128 << i`, matching the corrected `NUM_BUCKETS` layout comment
    /// (F-G6-023). The final bucket (`i == NUM_BUCKETS - 1`) is open-ended
    /// and reported as `u64::MAX` (rendered as `+Inf` in Prometheus output).
    pub fn bucket_upper_ns_at(&self, i: usize) -> u64 {
        if i == 0 {
            128
        } else if i >= NUM_BUCKETS - 1 {
            u64::MAX
        } else {
            128u64 << i
        }
    }
}

/// Histograms for request-path latency tracking.
///
/// Each histogram records end-to-end handler latency for a specific
/// operation type, enabling percentile analysis of the hot path without
/// any heap allocation during recording.
pub struct ThreadHistograms {
    /// End-to-end latency of spend batch handlers.
    pub spend_latency: LatencyHistogram,
    /// End-to-end latency of spendMulti operations (legacy name retained
    /// for existing `/admin/top` snapshot compatibility — same samples as
    /// `spend_latency`).
    pub spend_multi_latency: LatencyHistogram,
    /// End-to-end latency of unspend batch handlers.
    pub unspend_latency: LatencyHistogram,
    /// End-to-end latency of create batch handlers.
    pub create_latency: LatencyHistogram,
    /// End-to-end latency of set_mined batch handlers.
    pub set_mined_latency: LatencyHistogram,
    /// End-to-end latency of freeze batch handlers.
    pub freeze_latency: LatencyHistogram,
    /// End-to-end latency of unfreeze batch handlers.
    pub unfreeze_latency: LatencyHistogram,
    /// End-to-end latency of delete batch handlers.
    pub delete_latency: LatencyHistogram,
    /// End-to-end latency of get (and get_spend) batch handlers.
    pub get_latency: LatencyHistogram,
    /// End-to-end latency of mark_longest_chain batch handlers.
    pub mark_longest_chain_latency: LatencyHistogram,
    /// End-to-end latency of reassign batch handlers.
    pub reassign_latency: LatencyHistogram,
    /// End-to-end latency of set_conflicting batch handlers.
    pub set_conflicting_latency: LatencyHistogram,
    /// End-to-end latency of remove_conflicting_child batch handlers.
    pub remove_conflicting_child_latency: LatencyHistogram,
    /// End-to-end latency of query_conflicting handlers.
    pub query_conflicting_latency: LatencyHistogram,
    /// End-to-end latency of set_locked batch handlers.
    pub set_locked_latency: LatencyHistogram,
    /// End-to-end latency of preserve_until batch handlers.
    pub preserve_until_latency: LatencyHistogram,
    /// Lock acquisition wait time.
    pub lock_wait: LatencyHistogram,
    /// Create path, Phase 1b: in-memory `reserve_batch` across all stores
    /// (allocator reservation only — no journaling, no device I/O).
    pub create_reserve_latency: LatencyHistogram,
    /// Create path, Phase 2: durable redo write (`AllocateRegion` + `Create`
    /// entries through the group-commit coalescer, including the fsync) plus
    /// the replication-intent begin.
    pub create_redo_latency: LatencyHistogram,
    /// Create path, Phase 2b: coalesced record-image `pwrite`s to the data
    /// device(s) (O_DIRECT, fanned across stores; not fsynced per-op).
    pub create_devwrite_latency: LatencyHistogram,
    /// Create path, Phase 3: index registration (per-key stripe + per-shard
    /// index locks) plus per-item replica-op assembly.
    pub create_index_latency: LatencyHistogram,
    /// Create path: time to acquire the per-key visibility mutation guard
    /// (global shared side + per-key write stripes). A large value here means
    /// mutations are stalling on the global side behind a checkpoint's
    /// exclusive `global.write()`.
    pub create_vis_latency: LatencyHistogram,
    /// Create path, Phase 1: building record images (validation, blob digest
    /// check + pin, record serialization) before any reservation.
    pub create_build_latency: LatencyHistogram,
}

impl Default for ThreadHistograms {
    fn default() -> Self {
        Self::new()
    }
}

impl ThreadHistograms {
    /// Create new histograms with all buckets at zero.
    pub const fn new() -> Self {
        Self {
            spend_latency: LatencyHistogram::new(),
            spend_multi_latency: LatencyHistogram::new(),
            unspend_latency: LatencyHistogram::new(),
            create_latency: LatencyHistogram::new(),
            set_mined_latency: LatencyHistogram::new(),
            freeze_latency: LatencyHistogram::new(),
            unfreeze_latency: LatencyHistogram::new(),
            delete_latency: LatencyHistogram::new(),
            get_latency: LatencyHistogram::new(),
            mark_longest_chain_latency: LatencyHistogram::new(),
            reassign_latency: LatencyHistogram::new(),
            set_conflicting_latency: LatencyHistogram::new(),
            remove_conflicting_child_latency: LatencyHistogram::new(),
            query_conflicting_latency: LatencyHistogram::new(),
            set_locked_latency: LatencyHistogram::new(),
            preserve_until_latency: LatencyHistogram::new(),
            lock_wait: LatencyHistogram::new(),
            create_reserve_latency: LatencyHistogram::new(),
            create_redo_latency: LatencyHistogram::new(),
            create_devwrite_latency: LatencyHistogram::new(),
            create_index_latency: LatencyHistogram::new(),
            create_vis_latency: LatencyHistogram::new(),
            create_build_latency: LatencyHistogram::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Phase 5: Subsystem-specific metrics
// ---------------------------------------------------------------------------

/// Maximum number of replicas per node tracked in per-replica metric arrays.
///
/// Fixed so that [`ReplicationMetrics`] can index by replica position without
/// allocating. Replicas beyond this bound silently fall back to the shared
/// aggregate counters (no allocation, no panic).
pub const MAX_REPLICAS: usize = 8;

/// Replication subsystem metrics.
///
/// Recorded around every `replicate_batch` / `send_batch` invocation on the
/// leader. Per-replica cells are indexed by replica position (`0..MAX_REPLICAS`).
/// The shared [`LatencyHistogram`] covers all replicas; per-replica drill-down
/// is exposed via `/admin/top` with the [`per_replica`](Self::per_replica)
/// table.
#[repr(align(128))]
pub struct ReplicationMetrics {
    /// Batches initiated by this node as leader (all replicas).
    pub repl_batches_sent_total: PaddedCounter,
    /// Successful ACKs received, keyed by replica index (0..MAX_REPLICAS).
    pub repl_batches_acked_total: LabeledCounter<MAX_REPLICAS>,
    /// Failed ACKs (timeout / error / transport), keyed by replica index.
    pub repl_batches_failed_total: LabeledCounter<MAX_REPLICAS>,
    /// Wall time from `send_batch` entry to `recv_ack` return.
    pub repl_batch_latency_ns: LatencyHistogram,
    /// Total bytes sent across all replicas.
    pub repl_bytes_sent_total: PaddedCounter,
    /// Per-replica drill-down state (exposed on `/admin/top`, not `/metrics`).
    pub per_replica: [ReplicaCell; MAX_REPLICAS],
    /// Leader's current sequence, updated on every batch so lag gauges can
    /// compute `leader - last_acked` per replica without locking the manager.
    pub leader_sequence: AtomicU64,
    /// Receiver-side counter — incremented every time the local node
    /// rejects an inbound `OP_REPLICA_BATCH` because the batch's
    /// `cluster_key` does not match the local cluster epoch (Phase B2
    /// stale-epoch gate). A non-zero value means a master is sending
    /// from a stale epoch and should re-discover the cluster topology.
    pub replica_rejected_stale_cluster_key: PaddedCounter,
    /// Receiver-side counter — incremented every time the local node
    /// accepts an inbound `OP_REPLICA_BATCH` DESPITE a stale
    /// `cluster_key`, because the batch's `source_node_id` is the
    /// committed master of every op's shard per the local active shard
    /// table (assignment-aware acceptance, the 06/09 churn fix). A
    /// steadily climbing value means a master's cluster_key atomic lags
    /// its commit-apply — benign, but worth correlating with topology
    /// commit latency.
    pub replica_accepted_stale_cluster_key_from_master: PaddedCounter,
    /// F-G7-006: receiver-side counter — incremented every time
    /// `apply_op` gracefully skips a non-Create/non-Delete op because
    /// the target TX or slot was not found. A non-zero value means
    /// the master is sending mutations against records the replica
    /// never received (lost Create batch, missing intent range, or
    /// dedup-tracker drift). The silent skip leaves replica counters
    /// diverged from the master without surfacing an error; operators
    /// must investigate any sustained growth.
    pub replica_apply_skipped_missing_tx: PaddedCounter,
    /// RULE-DS veto observability — receiver-side counter incremented
    /// every time a heal/migration baseline apply for an ABSENT key was
    /// DROPPED by this node's deletion tombstone (`blocks_heal_apply`;
    /// both the `apply_create_replica` gate and the general `apply_op`
    /// gate). The veto is correct and idempotent, but silent at the
    /// sender: the source keeps re-pushing a repair create that never
    /// lands while the target keeps answering TxNotFound. A climbing
    /// value alongside a stuck under-replication repair is the
    /// fingerprint of a tombstone veto; correlate with the rate-limited
    /// "heal apply vetoed" warn for the txid/shard/generation/cause.
    pub replica_heal_apply_vetoed: PaddedCounter,
    /// External-review P1 follow-up — receiver-side counter incremented
    /// every time `apply_op` aborts a batch because the local slot state
    /// contradicts what the master's mutation expected (e.g. master
    /// sent a Spend but the replica's slot is Frozen / Pruned /
    /// AlreadySpent with different `spending_data`). Unlike the soft
    /// "tx not found" skip these are hard divergences; the master will
    /// observe the resulting NACK, mark the replica Down, and trigger
    /// catch-up. A non-zero value means a real master/replica state
    /// disagreement was detected and forced a resync — operators
    /// should investigate root cause (lost intent range, redo gap,
    /// dedup-tracker drift) before the next sustained climb.
    pub replica_apply_divergence_total: PaddedCounter,
    /// C15 repair — master-side counter, incremented once per replica batch
    /// that a replica NAKed with `ReplicaAck::MissingRecord` and that this node
    /// then RECOVERED by re-shipping the record and re-sending the batch. A
    /// non-zero value is not itself an error (a replica-side DAH reclaim racing
    /// a master mutation is a legitimate, expected window), but sustained growth
    /// means replicas are losing records they should still hold — check
    /// `replica_apply_skipped_missing_tx` and replication lag.
    pub replica_missing_record_repaired: PaddedCounter,
    /// C15 repair — master-side counter, incremented when a missing-record
    /// repair was attempted and the batch STILL failed (the re-ship could not be
    /// built, the replica reported another missing record beyond the repair
    /// bound, or the re-sent batch failed for an unrelated reason). Every
    /// increment corresponds to a client mutation that was rejected with
    /// `ERR_REPLICATION_FAILED` and compensated — investigate immediately.
    pub replica_missing_record_repair_failed: PaddedCounter,
    /// F-G7-008: master-side counter — incremented every time
    /// `AckTracker::flush_locked` fails to persist the last-ACKed
    /// map to disk. A non-zero counter means the on-disk view of
    /// per-replica progress is stale; a master restart will
    /// re-stream more ops than necessary. Operators should
    /// investigate disk pressure or permission errors as soon as
    /// this starts climbing.
    pub ack_tracker_flush_failures: PaddedCounter,
    /// F-D1: master-side counter — incremented when `AckTracker::new`
    /// finds a corrupt/truncated ACK file on load. The file is a
    /// re-derivable hint, so the tracker fails closed (discards the
    /// garbage and starts empty, forcing a full idempotent catch-up)
    /// rather than parsing a partial map that could mask replica lag.
    /// A non-zero counter means the on-disk ACK watermarks were lost
    /// and replicas are being re-verified from scratch.
    pub ack_tracker_load_failures: PaddedCounter,
    /// W16 direction 2 — master-side counter, incremented once per ACK-tracker
    /// entry DROPPED by the catch-up path because the address is provably
    /// outside `expected_replica_addrs()` AND provably below the earliest
    /// surviving redo sequence (unrecoverable by construction; see
    /// [`crate::server::dispatch::reclaimed_catchup_action`]). Such an entry
    /// re-armed a full-shard resync on every lag-monitor tick forever. A small
    /// number after a topology change is expected; sustained growth means
    /// addresses keep entering the tracker that the topology never expects.
    pub ack_tracker_stale_entries_dropped: PaddedCounter,
    /// W16 direction 2 — master-side counter, incremented when a full-shard
    /// resync re-post was SUPPRESSED because an identical one is already the
    /// live repair (same `from_seq`, still inside the re-post cooldown). A
    /// resync does not advance the ACK tracker, so without this the same
    /// thousands of tasks are re-synthesized every lag-monitor tick.
    pub replica_resync_reposts_suppressed: PaddedCounter,
    /// Observability follow-up: incremented exactly once at the
    /// `ReplicationIntentTracker`'s Active->Poisoned transition (see
    /// [`crate::replication::durable`]'s `compact_locked`), i.e. when a
    /// post-compaction reopen of the append-only intent log fails. That
    /// transition is a durability barrier loss: the tracker fails closed
    /// and every subsequent `begin`/`commit` hard-errors until restart.
    /// A non-zero value is a LOUD, urgent signal — pair with the
    /// `tracing::error!` emitted at the same site.
    pub intent_log_poisoned: PaddedCounter,
    /// F-G7-009: master-side counter — incremented every time the
    /// `replicate_batch` fan-out's scoped worker panics. The panic
    /// payload is logged + the replica transitions to Down via the
    /// outer reconciliation loop. A non-zero counter is a hard
    /// signal that a real bug in send_batch/recv_ack exists; the
    /// surrounding error path silently retries on the next batch.
    pub replica_worker_panics_total: PaddedCounter,
    /// F-G7-001: receiver-side counter — incremented every time the
    /// node accepts an inter-node opcode (e.g. `OP_REPLICA_BATCH`)
    /// without an HMAC layer because `cluster_secret` is unset. The
    /// trusted-overlay deployment model intentionally allows this in
    /// single-node demos; multi-node clusters in production should
    /// see a flat zero. A non-zero counter is an alert signal —
    /// either the operator forgot to configure cluster_secret or a
    /// peer is reaching the listener without the configured auth.
    /// Bumped by the G5-owned auth gate at `server::mod`; the field
    /// lives here so the G7 replication subsystem owns the metric
    /// schema and tests can reference it directly.
    pub replica_unauthenticated_accept_total: PaddedCounter,
    /// R-D1/D-3: receiver-side counter — incremented every time an
    /// inbound `OP_REPLICA_BATCH` is NAKed with `ReplicaAck::Gap`
    /// because its `first_sequence` was ahead of the stream's
    /// next-expected sequence. Occasional ticks are normal after a
    /// failed/compensated batch burned sequence positions (the master
    /// heals by relabeling and re-sending); sustained growth means a
    /// master is repeatedly desynchronized from this replica's
    /// applied watermark.
    pub replica_rejected_sequence_gap: PaddedCounter,
    /// Issue #17: receiver-side counter — incremented every time a
    /// tracked `OP_REPLICA_BATCH` whose entire range sits at or below
    /// the stream watermark enters apply (covered positions re-apply,
    /// never skip). These batches are produced by the sender's
    /// renegotiation races and each consumes redo space exactly when a
    /// stalled/backpressured receiver is most likely short of it —
    /// sustained growth means a master is repeatedly relabeling into
    /// covered positions and the redo budget is absorbing the re-apply
    /// churn.
    pub replica_covered_batch_reapplied: PaddedCounter,
    /// Scenario 11: receiver-side counter — incremented every time an
    /// inbound `OP_REPLICA_BATCH` is NAKed with the retriable
    /// `ReplicaAck::Busy` for chunk-staging pressure: by the pre-batch
    /// gate (the batch's part-0 opens would push the process-wide staging
    /// sum past its cap), or by an in-loop trip at the batch's FIRST op
    /// (equally clean — nothing applied or staged). Occasional ticks are
    /// normal when concurrent large-blob baselines/deltas target this
    /// node — the senders back off and re-send the identical batch;
    /// sustained growth means the staging cap is chronically saturated
    /// (too many concurrent large streams, or stale open assemblies
    /// pinning the cap).
    pub replica_staging_pressure_naks: PaddedCounter,
    /// N4: receiver-side counter — incremented when chunk-staging
    /// pressure trips MID-BATCH, past the pre-batch gate (a
    /// cross-connection race, or a non-conforming chunk shape the gate's
    /// walk refuses to vouch for), forcing the terminal
    /// `ReplicaAck::Error` because earlier ops of the batch may already
    /// be applied. The design claim is that the gate makes this arm RARE;
    /// this counter lets CI and operators validate that claim instead of
    /// assuming it — sustained growth means the gate's snapshot is being
    /// outraced (or a sender ships non-conforming chunks) and shards are
    /// paying the hard-failure price.
    pub replica_staging_pressure_race_hard: PaddedCounter,
}

/// Per-replica drill-down state exposed on `/admin/top`.
#[repr(align(128))]
pub struct ReplicaCell {
    /// Highest replication sequence ACKed by this replica.
    pub last_acked_seq: AtomicU64,
    /// In-flight batch count (submitted but no ACK yet).
    pub in_flight: AtomicU32,
    /// Cumulative bytes sent to this replica.
    pub bytes_sent: PaddedCounter,
}

impl ReplicaCell {
    /// Create a fresh per-replica cell with all counters zeroed.
    pub const fn new() -> Self {
        Self {
            last_acked_seq: AtomicU64::new(0),
            in_flight: AtomicU32::new(0),
            bytes_sent: PaddedCounter::new(),
        }
    }
}

impl Default for ReplicaCell {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for ReplicationMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicationMetrics {
    /// Create a new, zero-initialized replication metrics table.
    #[allow(clippy::declare_interior_mutable_const)]
    pub const fn new() -> Self {
        const ZERO_CELL: ReplicaCell = ReplicaCell::new();
        Self {
            repl_batches_sent_total: PaddedCounter::new(),
            repl_batches_acked_total: LabeledCounter::<MAX_REPLICAS>::new(),
            repl_batches_failed_total: LabeledCounter::<MAX_REPLICAS>::new(),
            repl_batch_latency_ns: LatencyHistogram::new(),
            repl_bytes_sent_total: PaddedCounter::new(),
            per_replica: [ZERO_CELL; MAX_REPLICAS],
            leader_sequence: AtomicU64::new(0),
            replica_rejected_stale_cluster_key: PaddedCounter::new(),
            replica_accepted_stale_cluster_key_from_master: PaddedCounter::new(),
            replica_apply_skipped_missing_tx: PaddedCounter::new(),
            replica_heal_apply_vetoed: PaddedCounter::new(),
            replica_apply_divergence_total: PaddedCounter::new(),
            replica_missing_record_repaired: PaddedCounter::new(),
            replica_missing_record_repair_failed: PaddedCounter::new(),
            ack_tracker_flush_failures: PaddedCounter::new(),
            ack_tracker_load_failures: PaddedCounter::new(),
            ack_tracker_stale_entries_dropped: PaddedCounter::new(),
            replica_resync_reposts_suppressed: PaddedCounter::new(),
            intent_log_poisoned: PaddedCounter::new(),
            replica_worker_panics_total: PaddedCounter::new(),
            replica_unauthenticated_accept_total: PaddedCounter::new(),
            replica_rejected_sequence_gap: PaddedCounter::new(),
            replica_covered_batch_reapplied: PaddedCounter::new(),
            replica_staging_pressure_naks: PaddedCounter::new(),
            replica_staging_pressure_race_hard: PaddedCounter::new(),
        }
    }

    /// Record a successful per-replica ACK.
    ///
    /// `replica_idx` is clamped to `0..MAX_REPLICAS`; callers beyond the
    /// bound only update the shared counters, not the per-replica cell.
    #[inline(always)]
    pub fn record_ack(&self, replica_idx: usize, through_seq: u64, bytes: u64) {
        self.repl_batches_acked_total.inc(replica_idx);
        self.repl_bytes_sent_total.inc_by(bytes);
        if replica_idx < MAX_REPLICAS {
            let cell = &self.per_replica[replica_idx];
            cell.last_acked_seq.store(through_seq, Ordering::Relaxed);
            cell.bytes_sent.inc_by(bytes);
            let prev = cell.in_flight.load(Ordering::Relaxed);
            if prev > 0 {
                cell.in_flight.store(prev - 1, Ordering::Relaxed);
            }
        }
    }

    /// Record a failed per-replica ACK (timeout, transport error, etc.).
    #[inline(always)]
    pub fn record_failure(&self, replica_idx: usize) {
        self.repl_batches_failed_total.inc(replica_idx);
        if replica_idx < MAX_REPLICAS {
            let cell = &self.per_replica[replica_idx];
            let prev = cell.in_flight.load(Ordering::Relaxed);
            if prev > 0 {
                cell.in_flight.store(prev - 1, Ordering::Relaxed);
            }
        }
    }

    /// Mark a batch as in-flight for the given replica.
    #[inline(always)]
    pub fn mark_in_flight(&self, replica_idx: usize) {
        if replica_idx < MAX_REPLICAS {
            self.per_replica[replica_idx]
                .in_flight
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Compute replication lag for a replica (leader_seq − last_acked).
    ///
    /// F-G6-024: the consumer reads both atomics with `Acquire` semantics
    /// so writers' `Release` stores on `leader_sequence` / `last_acked_seq`
    /// are observed in their causal order. The producer side currently
    /// uses `Relaxed` on the write path (see `record_ack` /
    /// `mark_in_flight`) — promoting those to `Release` lives in G7's
    /// `src/replication/manager.rs` and is tracked as DEFERRED to that
    /// agent. Using `Acquire` here is the consumer half of the pairing
    /// and is correct regardless of the writer's current ordering: an
    /// `Acquire` load is at least as strict as `Relaxed`, so this change
    /// never weakens observed behaviour.
    pub fn lag(&self, replica_idx: usize) -> u64 {
        if replica_idx >= MAX_REPLICAS {
            return 0;
        }
        let leader = self.leader_sequence.load(Ordering::Acquire);
        let acked = self.per_replica[replica_idx]
            .last_acked_seq
            .load(Ordering::Acquire);
        leader.saturating_sub(acked)
    }
}

/// Redo log metrics.
///
/// Recorded around every `flush`/fsync call. Hot-path recording lives inside
/// `redo.rs` and is scoped to the `device.sync()` call so that buffer
/// assembly is not included in the histogram.
#[repr(align(128))]
pub struct RedoMetrics {
    /// Wall time of the flush `device.sync()` call.
    pub redo_flush_latency_ns: LatencyHistogram,
    /// Bytes flushed per flush call (log₂ distribution — reuses
    /// `LatencyHistogram` buckets for convenience).
    pub redo_bytes_per_flush: LatencyHistogram,
    /// Redo entries flushed per flush call (same log₂ buckets).
    pub redo_entries_per_flush: LatencyHistogram,
    /// Total redo entries appended (pre-flush).
    pub redo_append_total: PaddedCounter,
    /// Total flushes that returned an error.
    pub redo_flush_errors_total: PaddedCounter,
    /// Total checkpoints triggered by the background watermark task
    /// (BC-01). Incremented at the START of each checkpoint, so the
    /// counter advances as soon as the trigger fires even if the
    /// checkpoint itself later errors.
    pub redo_checkpoint_triggered_total: PaddedCounter,
    /// Total checkpoints that returned an error. Operators should
    /// alert on any non-zero rate: a sustained failure means the redo
    /// log will fill and the master will brick.
    pub redo_checkpoint_failed_total: PaddedCounter,
    /// Wall-clock duration of each background checkpoint (log₂ ns
    /// buckets, reused from `LatencyHistogram`).
    pub redo_checkpoint_duration_ns: LatencyHistogram,
    /// Wall time a buffered commit spent WAITING to acquire the per-store redo
    /// log mutex (excludes the in-lock append). High values under concurrency
    /// indicate the single redo mutex is the write-concurrency bottleneck.
    pub redo_commit_lock_wait_ns: LatencyHistogram,
    /// W16 direction 1 — how many in-flight migration delta readers were
    /// holding a redo read position at the last checkpoint reset-guard
    /// evaluation (gauge). Pairs with `redo_delta_reader_floor`: together they
    /// answer "who is pinning the redo log and from where".
    pub redo_delta_reader_holders: AtomicU32,
    /// W16 direction 1 — the lowest redo sequence those readers still need
    /// (gauge), or `0` when nothing holds the floor. Compare against the
    /// checkpoint's `snapshot_fence_sequence`: a floor far below it means a
    /// long-running migration is preventing reclamation.
    pub redo_delta_reader_floor: AtomicU64,
    /// W16 direction 1 — count of checkpoint reset-guard evaluations that
    /// DROPPED the (soft) migration delta-reader hold because the redo log had
    /// reached the pressure mark, or because an appender was already parked in
    /// the backpressure gate.
    ///
    /// # ALERT ON `> 0` — this is a CORRECTNESS signal, not a tuning one
    ///
    /// Every increment means an in-flight migration delta is about to fail with
    /// `redo log truncated`, and every such failure calls
    /// `ShardTable::rollback_shard` — a NODE-LOCAL mutation of the target
    /// assignment table taken with no peer agreement. That is a live path back
    /// into the target-table divergence this counter's fix exists to prevent
    /// (armed scenario 06 left one node at target_master=1081 /
    /// target_replica=1070 against 1024/1024 on every peer, with repair gated
    /// behind `active_count() == 0` plus a 30 s cooldown). Trading a migration
    /// for the log is the right call in the moment — a full log bricks the node
    /// — but a node that reaches this point has taken on real divergence risk
    /// and should be investigated, not just tuned.
    pub redo_delta_hold_overridden_total: PaddedCounter,
    /// W16 review P1-2 — count of checkpoint reset-guard evaluations whose
    /// BOUNDED read of the migration delta-reader floor timed out on the
    /// migration mutex. Each increment is one checkpoint that fell back to the
    /// pre-W16, ACK-only guard and could therefore truncate a live delta reader.
    /// A non-zero rate means the migration mutex is being held longer than the
    /// guard's budget (e.g. the empty-shard recheck's `keys_by_shard_filtered`
    /// index pass) — pair with `redo_delta_hold_overridden_total`.
    pub redo_delta_floor_read_timeouts_total: PaddedCounter,
}

impl Default for RedoMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl RedoMetrics {
    /// Create a new, zero-initialized redo metrics table.
    pub const fn new() -> Self {
        Self {
            redo_flush_latency_ns: LatencyHistogram::new(),
            redo_bytes_per_flush: LatencyHistogram::new(),
            redo_entries_per_flush: LatencyHistogram::new(),
            redo_append_total: PaddedCounter::new(),
            redo_flush_errors_total: PaddedCounter::new(),
            redo_checkpoint_triggered_total: PaddedCounter::new(),
            redo_checkpoint_failed_total: PaddedCounter::new(),
            redo_checkpoint_duration_ns: LatencyHistogram::new(),
            redo_commit_lock_wait_ns: LatencyHistogram::new(),
            redo_delta_reader_holders: AtomicU32::new(0),
            redo_delta_reader_floor: AtomicU64::new(0),
            redo_delta_hold_overridden_total: PaddedCounter::new(),
            redo_delta_floor_read_timeouts_total: PaddedCounter::new(),
        }
    }
}

/// Shard migration subsystem metrics.
///
/// Recorded around baseline streaming, delta streaming, and migration
/// completion. The `bytes_transferred` counter is keyed by a 2-bit
/// {direction, role} composite so outbound-master, outbound-replica,
/// inbound-master, and inbound-replica can be disambiguated.
#[repr(align(128))]
pub struct MigrationMetrics {
    /// Total bytes transferred, keyed by direction×role (see [`MigrationLabel`]).
    pub migration_bytes_transferred_total: LabeledCounter<MIGRATION_LABEL_CARDINALITY>,
    /// Total records applied across all migrations (both directions).
    pub migration_entries_applied_total: PaddedCounter,
    /// Number of shard migrations currently in flight (gauge).
    pub migration_active: AtomicU32,
    /// Per-phase gauges (count of shards in each phase).
    pub migration_phase_preparing: AtomicU32,
    /// Shards currently in `Streaming` phase.
    pub migration_phase_copying: AtomicU32,
    /// Shards currently in `Fenced` phase (delta streaming).
    pub migration_phase_delta: AtomicU32,
    /// Shards that have completed handoff and are now serving on the new owner.
    pub migration_phase_serving_new: AtomicU32,
    /// Number of shards currently marked LOST/UNAVAILABLE (gauge): received
    /// incompletely with the source presumed dead and no completeness proof
    /// (C8/C17). Such shards stay fenced and are never served as full
    /// authority. Mirrors [`crate::cluster::migration::MigrationManager::lost_count`]
    /// and is refreshed wherever the migration bitmaps are synced, so a shard
    /// that stays lost across GC cycles remains continuously visible on
    /// `/metrics`. A persistently non-zero value is the operator-visible signal
    /// that a shard needs a re-migration or manual intervention.
    pub migration_lost: AtomicU32,
    /// Reverse-heal (finding C1): number of shards this node currently suspects
    /// hold a LOST ACKED TAIL (gauge). Raised at boot when the persistent
    /// AckTracker proves this node acked writes beyond its recovered
    /// `shared_sequence_floor` (Tier-1), or when a quorum-current replica
    /// demonstrably holds shard state this node lacks (Tier-2). Phase 1 is
    /// detection-only: a non-zero value LOGS + METERS a suspected stale tail;
    /// it does NOT fence or pull. A persistently non-zero value is the
    /// operator-visible signal that a node booted with a gap versus its
    /// replicas.
    pub stale_suspect_shards: AtomicU32,
    /// W17 — total migration tasks retired by the coordinator's stranded-task
    /// reaper.
    ///
    /// # ALERT ON A BURST — a spike is destroyed in-flight work, not cleanup
    ///
    /// The reaper exists for leftovers a settled cluster can never otherwise
    /// clear (one `Fenced` task after a rolling restart; eight `Preparing`
    /// tasks that were the whole migration set), so healthy values are 0 or a
    /// handful. CI run 32668957355 incremented this 4877 times across two nodes
    /// inside one second, aborting a converging rebalance and forcing a full
    /// re-plan — and NOTHING metered it, so the only evidence was a log line
    /// that hardcoded the wrong state. Pair a burst with the reap log's `state`
    /// field to tell which candidate path fired.
    ///
    /// W18b — counts tasks actually RETIRED, not nominated: it is incremented
    /// per task whose `fail_migration_task_current_epoch` returned true. It was
    /// previously incremented by the whole candidate list before any of them
    /// were applied, which made "the metric was 0" weaker evidence than this
    /// campaign has repeatedly read it as.
    pub migration_stranded_reaped_total: PaddedCounter,
    /// W17 — stranded-task candidates whose ABSOLUTE dwell has passed
    /// `STRANDED_TASK_REAP_AFTER` but which are still held off because the
    /// migration pipeline keeps advancing (gauge).
    ///
    /// The reap deadline measures pipeline-IDLE time, which has no wall-clock
    /// ceiling by design: a workerless task coexisting with live migrations
    /// waits for them to drain. That is the correct trade — the alternative
    /// destroys converging rebalances — but it means a shard can stay
    /// write-fenced for as long as something else is moving. A persistently
    /// non-zero value is the operator-visible signal for that, and the
    /// measurement needed to choose a ceiling if one is ever warranted.
    pub migration_stranded_held_off: AtomicU32,
    /// Number of times a migration completion or failure was rejected because
    /// the bookkeeping task's `topology_epoch` did not match the live
    /// epoch on the coordinator.
    ///
    /// A non-zero counter usually indicates that a topology change (membership
    /// add/remove) raced an in-flight migration — the operator-visible
    /// signal that stale-epoch gating did its job.
    pub topology_epoch_mismatch: PaddedCounter,
    /// Number of times a node DROPPED a phantom mastership on a failed outbound
    /// handoff, relinquishing the shard to its committed master instead of
    /// rolling back to self (Task #25). Non-zero is the operator-visible signal
    /// that the convergence backstop fired — a drained/rejoined node shed a
    /// shard a live peer had already taken over.
    pub phantom_master_relinquished: PaddedCounter,
    /// Reverse-heal Phase 3c (design §E3) — number of times a STUCK fenced heal
    /// past its deadline was ALERT-AND-HELD: kept fenced fail-closed with a loud
    /// operator signal and NO ownership move (a shard's master is not committable
    /// here, so the deadline never auto-reassigns). A persistently climbing value
    /// is the LOUD operator signal that a shard is stuck fenced and needs
    /// intervention (manual reassign / reboot) — the shard is unavailable but its
    /// data is never lost or served stale, and the reverse-pull keeps retrying.
    pub heal_deadline_alerts: PaddedCounter,
    /// #74 — number of times reverse-heal SOURCE selection REFUSED to pick a
    /// heal source because NO candidate had quorum-current evidence (a
    /// committed replica that reported the shard in this round's partition
    /// view, is not still receiving inbound data, and is not an empty report
    /// while a non-empty candidate exists). The removed fallback used to pick
    /// a committed-by-assignment replica anyway — a candidate that may have
    /// missed a spend, whose stale image the heal would resurrect UNSPENT and
    /// serve (a double-spend). Selection now refuses: the shard defers
    /// (parked fenced fail-closed at boot; not fenced on the online path) and
    /// re-selection is driven by the reactivation work metric folding in the
    /// parked count (#74 F2), so a candidate that catches up (replica
    /// catch-up streams until converged) is picked on a later round. NOTE the
    /// gate removes UNEVIDENCED sources only — it is not a per-key currency
    /// proof. A persistently climbing value means some shard's candidates are
    /// staying unevidenced — correlate with
    /// `teraslab_heal_deadline_alerts_total`, which names the parked shard.
    pub heal_source_refused_no_quorum: PaddedCounter,
    /// Task #50 — number of EVENT-TRIGGERED under-replication repair passes
    /// fired by the coordinator (membership churn or a completed exchange
    /// armed a debounced pass that ran). The periodic sweep's passes are NOT
    /// counted here — this counter is the operator-visible signal that the
    /// event path (not the 20s fallback cadence) is doing the prompt
    /// re-replication after a member death/rejoin. Only ever non-zero when
    /// `under_replication_sweep_enabled` is on.
    pub under_replication_event_repairs: PaddedCounter,
    /// #95 — under-replication repair passes ARMED by a completed exchange
    /// (`under_replication_repair_enabled`, default OFF since W15). Counted
    /// at the arm, like `replica_abort_forced_resyncs`, so on an ARMED node
    /// it is non-zero even in sweep-off clusters: this is the
    /// operator-visible evidence that the holder-driven driver is running at
    /// all. On a default (inert) node it stays flat by construction. On an
    /// armed one, shards sitting under RF with this counter FLAT are not
    /// being refused — they are never being asked, which points at the
    /// exchange cadence rather than at a gate.
    pub under_replication_exchange_repairs: PaddedCounter,
    /// #95 — holder-driven under-replication PROBES launched: partition-view
    /// re-collections a master ran on its own cadence because a quiescent
    /// cluster's retained exchange view is frozen and blinds the derive.
    /// The rate is the driver's cost side (one read-only
    /// `OP_PARTITION_VERSION_REPORT` round trip per peer, answered from
    /// RAM); read it against `under_replication_fills_driven` to see what
    /// the cost bought. A value that stops climbing while shards sit under
    /// RF means the launch gates are closed — active migrations, an
    /// undrained resync pipeline, a single-member cluster, or a no-progress
    /// backoff that has saturated.
    pub under_replication_probes: PaddedCounter,
    /// #95 re-review P3 — probe views COLLECTED but never dispatched into a
    /// repair pass: the collection came back empty (no peer answered), or the
    /// drain/no-active-migration gate closed during it (review P2-1's TOCTOU
    /// re-check).
    ///
    /// Read against `under_replication_probes_total`. Climbing in lockstep
    /// with it means every probe is paying its query and throwing the answer
    /// away — a driver that looks alive in `..._probes_total` while repairing
    /// nothing. Correlate with
    /// `teraslab_under_replication_probe_peer_failures_total` to tell "nobody
    /// answered" from "the pipeline is permanently busy".
    pub under_replication_probe_views_dropped: PaddedCounter,
    /// #95 — `(replica, shard)` pairs an under-replication pass classified as
    /// under-replicated: the shard is mastered here, holds records, passed
    /// the freshness fence, and a committed replica reports no data for it.
    /// Equals `under_replication_fills_driven` + `under_replication_fills_refused`.
    pub under_replication_shards_seen: PaddedCounter,
    /// #95 — under-replicated pairs a pass actually DROVE: a full-shard
    /// resync backfill was signaled toward the replica. The fill itself is
    /// an ordinary migration-pipeline run and can still be refused
    /// downstream by the authority gates; this counts the drive, not the
    /// landing.
    pub under_replication_fills_driven: PaddedCounter,
    /// #95 — under-replicated pairs a pass declined to drive THIS round:
    /// the replica is SWIM-dead (a resync toward a black hole ties the
    /// replication manager up in retries exactly when the cluster is already
    /// degraded), its repair is already dispatched (streaming now, or
    /// already signaled against this same retained view), or the per-pass
    /// cap dropped it. All three are re-derived by a later pass — a
    /// climbing value is backpressure working, a value climbing in lockstep
    /// with `under_replication_shards_seen` while
    /// `under_replication_fills_driven` stays flat is a stuck repair.
    pub under_replication_fills_refused: PaddedCounter,
    /// #95 — SHARDS an under-replication pass skipped whole because the
    /// retained exchange view does not witness this node's OWN data for them
    /// (the freshness fence: a view that predates the local data cannot have
    /// its replica zeros read as absence of data). This is the "the driver
    /// is blind, not idle" signal — a large steady value alongside a stuck
    /// under-replication repair means the view has not been refreshed since
    /// the data landed, not that the replicas are healthy.
    pub under_replication_shards_fenced: PaddedCounter,
    /// W9 Part B — event-repair passes FORCE-armed by a replica-side terminal
    /// abort (`replica_abort_forced_resync_enabled`, default ON). Counted at
    /// the arm (the drained signal), so it is non-zero even in sweep-off
    /// clusters — the operator-visible evidence that an abort-triggered
    /// self-heal was scheduled rather than the shard silently serving under
    /// RF.
    pub replica_abort_forced_resyncs: PaddedCounter,
    /// W8 review P0-1 — manifest keys REMOVED from a migration completion
    /// because the target vetoed them with deletion tombstones (RULE-DS)
    /// and the source's LWW gate judged the veto sound. Every reduction is
    /// a deletion-authorizing decision (the source's copy is orphan-cleaned
    /// after the committed handoff), so each one must be operator-visible:
    /// this counter pairs with the per-shard `warn` the reduction emits.
    /// Only ever non-zero when `migration_vetoed_reduction_enabled` is on
    /// (default OFF).
    pub migration_completion_manifest_reduced_vetoed: PaddedCounter,
    /// W10 FIX 2 — manifest keys whose WEAK-cause tombstone veto
    /// (`PruneReplace` / `CompensatedCreate`) was ARBITRATED: the
    /// epoch-authoritative source instructed the target to drop the weak
    /// marker and re-pushed its live copy (`OP_MIGRATION_WEAK_VETO_ARBITRATE`).
    /// Counted per key at the source when the target accepts the clear.
    /// Restores data (never authorizes deletion), but each arbitration is a
    /// consensus-relevant override of a local anti-resurrection marker, so it
    /// stays operator-visible.
    pub migration_weak_veto_arbitrations: PaddedCounter,
    /// W13 review P2-3 — weak-veto arbitrations this node HONORED as the
    /// TARGET: one per marker whose RULE-DS veto was suspended for a ticketed
    /// holder.
    ///
    /// The two counters above/below it are SOURCE-side, so before W13 a node
    /// whose anti-resurrection markers were being overridden incremented
    /// nothing and looked healthy on `/metrics`. This is the override rate
    /// measured where the override happens; pair it with
    /// [`Self::migration_weak_veto_arbitrations_refused_target`].
    ///
    /// PAIR IT WITH THE WEAK GAUGE (round-2 review P2-5). Since W13 an
    /// arbitration SUSPENDS a marker instead of removing it, so
    /// `teraslab_tombstone_weak_entries` no longer falls when one is honored —
    /// it falls only when the repair actually lands and clears the marker
    /// through the TS-1 path. That makes the gauge alone a poor "is anything
    /// wrong" signal, and this counter the missing half:
    ///
    /// * rising honored + FALLING weak gauge = overrides followed by repairs —
    ///   healthy;
    /// * rising honored + FLAT weak gauge = markers are being overridden and
    ///   the re-pushes are NOT landing — the shard is not converging;
    /// * flat honored + rising weak gauge = prune/rollback damage accumulating
    ///   with no arbitration reaching it at all (the pre-W13 wedge shape).
    pub migration_weak_veto_arbitrations_honored: PaddedCounter,
    /// W13 review P2-3 — EVERY arbitration frame this node REFUSED as the
    /// TARGET: mechanism disarmed, malformed frame, unknown/stale epoch,
    /// requester is not a named holder, no outstanding veto ticket on this
    /// connection, key outside the named shard, or a strong-cause marker.
    /// Sustained non-zero without a matching source-side counter is the
    /// signature of unsolicited or replayed arbitration.
    pub migration_weak_veto_arbitrations_refused_target: PaddedCounter,
    /// W12 TAIL 3 — weak-veto arbitrations the TARGET refused on AUTHORITY
    /// grounds (`ERR_INVARIANT_VIOLATION`), which terminally abort the
    /// handoff instead of re-driving it. Counted per refused round at the
    /// source. A non-zero value means a source is trying to complete a
    /// handoff of a shard the target's table does not credit it with — the
    /// PHANTOM-master shape armed scenario 09 @ fc5e5f7 livelocked on — and
    /// the shard will stay dual-mastered until the ownership disagreement is
    /// resolved elsewhere.
    pub migration_weak_veto_arbitration_refused: PaddedCounter,
    /// W10 review P2-2 — local keys the #29 completion RETAINED because the
    /// source declared them as its own WEAK-tombstone omissions (FIX 3).
    ///
    /// W17 changed both its meaning and its magnitude, so expect a STEP CHANGE
    /// ON UPGRADE and do not read it as a regression:
    ///
    ///   * MEANING. It used to count refusals-to-delete — the keys spared from
    ///     a prune that deleted everything else it enumerated. Nothing on this
    ///     path deletes now, so it no longer records a spared record. What it
    ///     still records is ATTRIBUTION: this omission is one the source
    ///     EXPLAINED (its own weak reconcile marker), as against
    ///     `migration_prune_retained_omitted`, which is residue the source did
    ///     not explain. "The source knows it is short" versus "the source has
    ///     no idea it is short" — the second being the stale-master shape.
    ///   * MAGNITUDE. The enumeration it sits inside is no longer gated on the
    ///     enumeration-cutoff check, so it now bumps on every
    ///     authoritative-complete completion whose shard holds more records
    ///     than the manifest names, where it previously bumped only on the
    ///     subset of those where the cutoff check also agreed.
    ///
    /// Like its sibling it is one-way: nothing reclaims the retained key.
    pub migration_prune_weak_declared_retained: PaddedCounter,
    /// Completions whose enumeration cutoff did not match this node's own
    /// stream watermark (`prune_safe_at_enumeration_cutoff` refused).
    ///
    /// W10 added this to meter the #29 prune's dormancy. W17 removed the prune's
    /// deletion, so it no longer gates anything and the counter is now a pure
    /// REPLICATION HEALTH signal: the source's `last_acked` view of our stream
    /// position disagrees with our own durable watermark. On a write-active
    /// source→target pair a frozen fold-time cutoff trailing an advancing
    /// watermark is the steady state, so a steadily rising value is expected;
    /// what matters is the SHAPE across nodes. In CI run 32668963874 node1
    /// refused 118 times and node3 zero for the same source, which was the
    /// visible signature of node3 having no stream history with a node that had
    /// just been handed mastership — read a large asymmetry between peers as a
    /// stream-relationship anomaly, not as noise.
    pub migration_prune_skipped_cutoff_gate: PaddedCounter,
    /// W17 — local keys the #29 completion RETAINED because the authoritative
    /// source's manifest merely OMITTED them.
    ///
    /// It replaces W15's `migration_prune_records_deleted`, which counted what
    /// that path DESTROYED. There is no longer any delete on the completion
    /// handler, so the counter had no writer; a permanently-zero series reads
    /// as "the prune ran and removed nothing" rather than "the prune cannot
    /// remove anything", which is worse than its absence. This series is the
    /// honest successor and covers the same triage question — how much did the
    /// completion path move, and on whose manifest.
    ///
    /// These are the records the pre-W17 prune destroyed. Omission is not
    /// deletion evidence: nothing establishes that a source's manifest is a
    /// SUPERSET of the shard's committed content, so an omitted key may be a
    /// live, RF-acked record the source never had (a stale rejoining master,
    /// a manifest folded before the records arrived, or content that reached
    /// this node through a different source's stream entirely).
    ///
    /// Operationally this is a RESIDUE counter, not an error: it counts how
    /// much possibly-stale local content the completion declined to clean up.
    /// It never means data was lost — it exists BECAUSE data is no longer being
    /// lost here.
    ///
    /// # Nothing reclaims what this counts — do not wait for a correlation
    ///
    /// An earlier version of this doc said to watch for "a steadily rising
    /// value with no matching orphan-cleanup activity". That is bad guidance:
    /// the orphan-cleanup activity for THIS residue is structurally zero, so
    /// the correlation can never appear. `run_orphan_cleanup`
    /// (`cluster::coordinator`) skips any shard this node OWNS, and this
    /// residue is by construction in a shard this node just became a migration
    /// target for — owned the moment the completion commits. A replicated
    /// delete cannot reach it either; that would require the authority to
    /// delete a key it does not hold.
    ///
    /// So read this as a ONE-WAY, MONOTONIC count of PERMANENT residue that
    /// also PROPAGATES: on the next migration where this node is the SOURCE,
    /// the retained keys sit in `fenced_keys` and are folded into the manifest
    /// it streams onward as authoritative content. Expect it to rise and never
    /// fall, and expect the same shard to be recounted on every later
    /// completion for it. The open owner is convergence-gated promotion, not a
    /// cleanup path.
    pub migration_prune_retained_omitted: PaddedCounter,
    /// W11 FIX 4(a) — `OP_MIGRATION_TRANSFER_REQUEST` frames this source
    /// refused shards for: either a WHOLE-frame refusal (the requester is
    /// neither a target holder nor the intended master for ANY requested
    /// shard, answered terminally) or a PARTIAL one (a mixed batch whose
    /// unmatched shards are named in the `STATUS_OK` body while the matched
    /// ones keep waiting). Counted on the SOURCE, once per frame carrying
    /// any refusal — not once per refused shard.
    pub migration_transfer_request_refused: PaddedCounter,
    /// W11 FIX 4(a) — pending inbound entries this node DROPPED on the
    /// source's refusal of its transfer request. Counted on the REQUESTER.
    /// Entries whose records are still local are not counted here: they are
    /// kept fenced fail-closed until orphan cleanup reclaims the records.
    pub migration_dangling_inbound_dropped: PaddedCounter,
    /// W12 TAIL 2 — gauge: pending inbound entries whose own source has
    /// TERMINALLY refused them (`ERR_MIGRATION_NO_TASKS`) and which the
    /// fail-closed record guard RETAINED, so they can never progress. The
    /// counter above records the entries a refusal removed; this records the
    /// ones it could not. A non-zero, non-decreasing value means this node is
    /// sitting on a shard it cannot un-fence, on one of two grounds:
    ///
    /// * orphan records for a shard it does NOT hold, waiting on an orphan
    ///   cleanup that the #28 committed-handoff evidence gate will not
    ///   authorize (armed scenario 08 @ fc5e5f7 sat at 2 for 300 s with no
    ///   signal anywhere); or
    /// * W16 — a shard it DOES hold whose local copy no completion handshake
    ///   ever proved, after `REFUSED_HOLDER_TERMINAL_ROUNDS` consecutive
    ///   refusals from the only source that could prove it (armed scenario 09 @
    ///   CI 32644353574 sat at nine such shards).
    ///
    /// Either way the shard stays FENCED — client-invisible on this node — so a
    /// non-zero value is an availability fact, not merely a bookkeeping one.
    pub migration_inbound_refused_retained: AtomicU32,
    /// W11 FIX 4(b) — gauge: shards the LAST orphan-cleanup pass skipped
    /// before it could even reach the #28 evidence check, because they still
    /// carry a pending inbound entry (a forward transfer, a reverse-heal
    /// pull, or a #74 parked fence). Without this, a node sitting on stale
    /// copies reported `orphan_cleanup_retained_no_evidence = 0` and looked
    /// healthy while nothing was being reclaimed at all.
    pub orphan_cleanup_skipped_pending_inbound: AtomicU32,
    /// W17 — gauge: shards the LAST orphan-cleanup pass went on to JUDGE even
    /// though they carry a pending inbound entry, because every one of that
    /// shard's entries is a terminally-refused ORPHAN fence
    /// (`MigrationManager::inbound_is_refused_orphan_fence`).
    ///
    /// The exemption is a gate, and this function's governing rule (W11 FIX
    /// 4(b)) is that a census gap must be visible at the gate that caused it.
    /// Without this gauge the exemption is invisible twice over: the shards
    /// simply LEAVE `orphan_cleanup_skipped_pending_inbound`, which on a
    /// dashboard reads as "the fences resolved" rather than "the fences were
    /// set aside". The two must be read together — this is the count of shards
    /// whose fence was set aside, and it is the count of shards for which a
    /// downstream delete is now reachable.
    ///
    /// Published every pass INCLUDING ZERO, like its sibling above, so a
    /// cleared condition leaves the gauge.
    pub orphan_cleanup_refused_orphan_exempt: AtomicU32,
    /// W11 FIX 4(b) — the per-shard (`cleanup_orphaned_shard_if_settled`)
    /// sibling of the gauge above: reclaim attempts that returned before the
    /// #28 evidence check because the shard still had an unresolved task or a
    /// pending inbound entry. A counter, not a gauge: this site fires once
    /// per completed shard rather than once per sweep.
    pub orphan_cleanup_shard_skipped: PaddedCounter,
    /// W10 review P2-5 — times propose-time member re-validation would have
    /// emptied the settled set and fell back to it unchanged. Expected to
    /// stay ZERO (self is retained unconditionally); a non-zero value means
    /// the proposer judged every member dead-or-departed.
    pub topology_proposal_revalidation_emptied: PaddedCounter,
    /// W11 FIX 1 — times the topology catch-up's re-proposal fallback
    /// produced NO proposal because its member set is constrained to the
    /// committed term (it may no longer widen from the address book) and the
    /// authority had nothing to propose from that set. Expected to rise
    /// whenever a node is genuinely behind on a term whose membership it
    /// cannot fetch; convergence then comes from the catch-up's direct fetch.
    /// A steadily climbing value alongside a stalled `committed_term` means
    /// peers are unreachable, not that membership is churning.
    pub topology_catch_up_reproposal_skipped: PaddedCounter,
    /// GAP 2 (armed scenario 17) — gauge: non-owned shards the LAST orphan-
    /// cleanup pass RETAINED because the #28 committed-handoff evidence is
    /// missing (fail-closed: without positive evidence the data is safe
    /// elsewhere, the local copy may be the last one and is never dropped).
    /// Epoch churn can strip the evidence PERMANENTLY, leaving a third copy
    /// the census would otherwise silently over-count forever — this gauge
    /// makes that gap operator-visible. Updated on every completed cleanup
    /// pass (event-driven or batch-completion); a pass that reclaims (or
    /// finds no retained shard) resets it to the new census.
    pub orphan_cleanup_retained_no_evidence: AtomicU32,
    /// W15 review P2-2 — gauge: non-owned shards the LAST orphan-cleanup pass
    /// retained because a handoff of the shard TERMINALLY ABORTED at this
    /// epoch, split out of `orphan_cleanup_retained_no_evidence`.
    ///
    /// The two states are materially different and W11 FIX 4(b)'s rule is that
    /// a census gap must be attributable to the gate that caused it. "No
    /// evidence" is the SIGKILL / never-handed-off case that the
    /// proof-of-elsewhere path exists to earn its way out of, and it is
    /// expected to be large and slow-moving. An abort veto is POSITIVE
    /// knowledge that a target refused a record this node holds: it is a
    /// data-safety hold, it should be rare, and a non-zero value points at a
    /// specific failing handoff rather than at generic over-replication.
    pub orphan_cleanup_retained_abort_veto: AtomicU32,
    /// W12 — shards reclaimed by the proof-of-elsewhere path: the #28
    /// committed-handoff evidence was missing (and, in the SIGKILL /
    /// never-handed-off case, unearnable), but every CURRENT committed holder
    /// positively confirmed it already holds a superset of this node's copy.
    /// This is the counter that drains the permanent over-replication
    /// `orphan_cleanup_retained_no_evidence` used to gauge forever.
    pub orphan_cleanup_proof_reclaimed: PaddedCounter,
    /// W12 — shards the proof-of-elsewhere path REFUSED: at least one
    /// committed holder did not confirm containment (it is behind on a record,
    /// unreachable, or its address is unknown). Fail-closed and expected to be
    /// non-zero during churn; a value that climbs while
    /// `orphan_cleanup_proof_reclaimed` stays flat means the holders are not
    /// converging, not that reclamation is broken.
    pub orphan_cleanup_proof_refused: PaddedCounter,
    /// W12 P2-4 — shards the holders DID vouch for, but which gave up no
    /// records because every one had moved past the proven generation. Neither
    /// a refusal (the holders agreed) nor a reclaim (the third copy remains),
    /// so it gets its own counter instead of inflating either. A steadily
    /// climbing value means the shard is taking writes faster than a pass can
    /// prove-and-delete it — the copies are safe, just never drained.
    pub orphan_cleanup_proof_stale_no_delete: PaddedCounter,
    /// W12 P2 — shards the proof phase RETAINED without asking anyone, because
    /// their key count exceeds the per-probe manifest cap. Neither refused (no
    /// holder was consulted) nor reclaimed, so without this the census stays
    /// pinned with BOTH proof counters flat — indistinguishable from "the pass
    /// never ran", which is exactly the diagnostic ambiguity W11 FIX 4(b)
    /// forbids in this function. At the 2 B-record design target this is the
    /// STEADY STATE for a full shard, not an edge case: a non-zero value means
    /// space reclamation for those shards needs a mechanism other than a
    /// whole-shard manifest probe.
    pub orphan_cleanup_proof_oversized: PaddedCounter,
    /// W10 composition review P1 — completed LIVE-RECENCY CONFIRM rounds
    /// (`confirm_self_behind_with_live_recency`). Each round costs one
    /// filtered primary-index walk plus the device reads for the shards it
    /// admitted, and runs synchronously on the coordinator event loop, so the
    /// rate is the operator's handle on how much event-loop time the
    /// reverse-heal direction gate is consuming.
    pub reheal_live_confirm_rounds: PaddedCounter,
    /// W10 composition review P1 — shards ADMITTED to a live-recency confirm
    /// (i.e. actually scanned and given a fresh verdict), summed over rounds.
    pub reheal_live_confirm_shards: PaddedCounter,
    /// W10 composition review P1 — shards a confirm round DEFERRED because
    /// the per-round shard/key cap was already spent. Deferred shards are
    /// neither fenced nor backed off, so they are simply re-evaluated next
    /// round; a persistently high value means the divergent set is draining
    /// at cap speed and each round is paying a full index walk.
    pub reheal_live_confirm_deferred: PaddedCounter,
    /// W10 composition review P1 — gauge: wall-clock duration of the most
    /// recent live-recency confirm round, in ms. This is event-loop time the
    /// coordinator spent NOT handling SWIM events, topology commits, or
    /// migration completions; compare against the watchdog's 10 s stall
    /// threshold.
    pub reheal_live_confirm_last_duration_ms: AtomicU32,
}

/// Number of {direction, role} buckets for migration byte counters.
pub const MIGRATION_LABEL_CARDINALITY: usize = 4;

/// Composite direction×role label for migration byte counters.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationLabel {
    /// Bytes sent to another node, for a master shard this node owns.
    OutboundMaster = 0,
    /// Bytes sent to another node, for a replica backfill this node sources.
    OutboundReplica = 1,
    /// Bytes received from another node, for a master shard being taken over.
    InboundMaster = 2,
    /// Bytes received from another node, for a replica backfill landing here.
    InboundReplica = 3,
}

impl MigrationLabel {
    /// Stable Prometheus label value.
    pub fn as_str(self) -> &'static str {
        match self {
            MigrationLabel::OutboundMaster => "outbound_master",
            MigrationLabel::OutboundReplica => "outbound_replica",
            MigrationLabel::InboundMaster => "inbound_master",
            MigrationLabel::InboundReplica => "inbound_replica",
        }
    }

    /// All variants in discriminant order.
    pub fn all() -> &'static [MigrationLabel] {
        &[
            MigrationLabel::OutboundMaster,
            MigrationLabel::OutboundReplica,
            MigrationLabel::InboundMaster,
            MigrationLabel::InboundReplica,
        ]
    }
}

impl Default for MigrationMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl MigrationMetrics {
    /// Create a new, zero-initialized migration metrics table.
    pub const fn new() -> Self {
        Self {
            migration_bytes_transferred_total: LabeledCounter::<MIGRATION_LABEL_CARDINALITY>::new(),
            migration_entries_applied_total: PaddedCounter::new(),
            migration_active: AtomicU32::new(0),
            migration_phase_preparing: AtomicU32::new(0),
            migration_phase_copying: AtomicU32::new(0),
            migration_phase_delta: AtomicU32::new(0),
            migration_phase_serving_new: AtomicU32::new(0),
            migration_lost: AtomicU32::new(0),
            stale_suspect_shards: AtomicU32::new(0),
            migration_stranded_reaped_total: PaddedCounter::new(),
            migration_stranded_held_off: AtomicU32::new(0),
            topology_epoch_mismatch: PaddedCounter::new(),
            phantom_master_relinquished: PaddedCounter::new(),
            heal_deadline_alerts: PaddedCounter::new(),
            heal_source_refused_no_quorum: PaddedCounter::new(),
            under_replication_event_repairs: PaddedCounter::new(),
            under_replication_exchange_repairs: PaddedCounter::new(),
            under_replication_probes: PaddedCounter::new(),
            under_replication_probe_views_dropped: PaddedCounter::new(),
            under_replication_shards_seen: PaddedCounter::new(),
            under_replication_fills_driven: PaddedCounter::new(),
            under_replication_fills_refused: PaddedCounter::new(),
            under_replication_shards_fenced: PaddedCounter::new(),
            replica_abort_forced_resyncs: PaddedCounter::new(),
            migration_completion_manifest_reduced_vetoed: PaddedCounter::new(),
            migration_weak_veto_arbitrations: PaddedCounter::new(),
            migration_weak_veto_arbitrations_honored: PaddedCounter::new(),
            migration_weak_veto_arbitrations_refused_target: PaddedCounter::new(),
            migration_weak_veto_arbitration_refused: PaddedCounter::new(),
            migration_prune_weak_declared_retained: PaddedCounter::new(),
            migration_prune_skipped_cutoff_gate: PaddedCounter::new(),
            migration_prune_retained_omitted: PaddedCounter::new(),
            migration_transfer_request_refused: PaddedCounter::new(),
            migration_dangling_inbound_dropped: PaddedCounter::new(),
            migration_inbound_refused_retained: AtomicU32::new(0),
            orphan_cleanup_skipped_pending_inbound: AtomicU32::new(0),
            orphan_cleanup_refused_orphan_exempt: AtomicU32::new(0),
            orphan_cleanup_shard_skipped: PaddedCounter::new(),
            topology_proposal_revalidation_emptied: PaddedCounter::new(),
            topology_catch_up_reproposal_skipped: PaddedCounter::new(),
            orphan_cleanup_retained_no_evidence: AtomicU32::new(0),
            orphan_cleanup_retained_abort_veto: AtomicU32::new(0),
            orphan_cleanup_proof_reclaimed: PaddedCounter::new(),
            orphan_cleanup_proof_refused: PaddedCounter::new(),
            orphan_cleanup_proof_stale_no_delete: PaddedCounter::new(),
            orphan_cleanup_proof_oversized: PaddedCounter::new(),
            reheal_live_confirm_rounds: PaddedCounter::new(),
            reheal_live_confirm_shards: PaddedCounter::new(),
            reheal_live_confirm_deferred: PaddedCounter::new(),
            reheal_live_confirm_last_duration_ms: AtomicU32::new(0),
        }
    }

    /// Record a byte transfer.
    #[inline(always)]
    pub fn record_bytes(&self, label: MigrationLabel, n: u64) {
        self.migration_bytes_transferred_total
            .inc_by(label as u8 as usize, n);
    }
}

/// SWIM failure-detector metrics.
///
/// Recorded at the probe/ack/gossip sites in `swim.rs` and at state-transition
/// sites in `membership.rs`. Churn events are labeled so operators can
/// distinguish healthy rotation from crash-looping nodes.
#[repr(align(128))]
pub struct SwimMetrics {
    /// Direct probes sent (one per probe interval).
    pub swim_probes_sent_total: PaddedCounter,
    /// Direct probes that did not ACK within the suspect timeout.
    pub swim_probe_timeouts_total: PaddedCounter,
    /// Indirect probe rounds sent (PING_REQ to K peers).
    pub swim_indirect_probes_total: PaddedCounter,
    /// Duration a node spent in Suspect before transitioning to Alive/Dead.
    pub swim_suspicion_duration_ns: LatencyHistogram,
    /// Membership churn events keyed by [`SwimChurnKind`].
    pub swim_membership_churn_total: LabeledCounter<SWIM_CHURN_CARDINALITY>,
    /// PING_REQ forwarding entries evicted because the bounded
    /// forwarding map hit its cap (F-G8-004). Bumped at the eviction
    /// site in `crate::cluster::swim::SwimRunner::ping_req_forwarding_put`.
    /// A sustained increase indicates either (a) probes are timing out
    /// without ACKs at scale, or (b) a peer is flooding PING_REQs for
    /// non-existent NodeIds.
    pub swim_ping_req_dropped_total: PaddedCounter,
}

/// Number of membership-churn kinds tracked by [`SwimMetrics`].
pub const SWIM_CHURN_CARDINALITY: usize = 4;

/// Churn event categories.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwimChurnKind {
    /// A previously unknown node joined the cluster (Dead→Alive first time).
    Join = 0,
    /// A node transitioned into Suspect (probe failure).
    Suspect = 1,
    /// A Suspect node was refuted and returned to Alive.
    AliveFromSuspect = 2,
    /// A node left the cluster (Suspect→Dead or direct Dead).
    Leave = 3,
}

impl SwimChurnKind {
    /// Stable Prometheus label value.
    pub fn as_str(self) -> &'static str {
        match self {
            SwimChurnKind::Join => "join",
            SwimChurnKind::Suspect => "suspect",
            SwimChurnKind::AliveFromSuspect => "alive_from_suspect",
            SwimChurnKind::Leave => "leave",
        }
    }

    /// All variants in discriminant order.
    pub fn all() -> &'static [SwimChurnKind] {
        &[
            SwimChurnKind::Join,
            SwimChurnKind::Suspect,
            SwimChurnKind::AliveFromSuspect,
            SwimChurnKind::Leave,
        ]
    }
}

impl Default for SwimMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl SwimMetrics {
    /// Create a new, zero-initialized SWIM metrics table.
    pub const fn new() -> Self {
        Self {
            swim_probes_sent_total: PaddedCounter::new(),
            swim_probe_timeouts_total: PaddedCounter::new(),
            swim_indirect_probes_total: PaddedCounter::new(),
            swim_suspicion_duration_ns: LatencyHistogram::new(),
            swim_membership_churn_total: LabeledCounter::<SWIM_CHURN_CARDINALITY>::new(),
            swim_ping_req_dropped_total: PaddedCounter::new(),
        }
    }

    /// Record a churn event.
    #[inline(always)]
    pub fn record_churn(&self, kind: SwimChurnKind) {
        self.swim_membership_churn_total.inc(kind as u8 as usize);
    }
}

/// Inter-node authentication metrics (E-4 / E-5).
///
/// Counts the *distinct* reasons an authenticated SWIM/TCP frame is
/// rejected by [`crate::cluster::auth`]. Keeping these separate is
/// load-bearing for operators: a spike in
/// [`Self::auth_skew_rejections_total`] points at an NTP/clock-skew
/// partition (every node is reachable, all share the secret, but their
/// wall-clocks disagree by more than the configured window), whereas a
/// spike in [`Self::auth_hmac_rejections_total`] points at a wrong/rotated
/// secret or an active forgery attempt. Conflating them as one
/// "auth failed" counter (the pre-E-5 behaviour) makes a skew partition
/// indistinguishable from a misconfigured secret on the dashboard.
#[repr(align(128))]
pub struct ClusterAuthMetrics {
    /// Frames rejected because the HMAC tag did not verify (wrong secret,
    /// tampered payload, or forgery). Maps to `io::ErrorKind::PermissionDenied`
    /// from the verifier.
    pub auth_hmac_rejections_total: PaddedCounter,
    /// Frames whose HMAC tag was valid but whose embedded timestamp fell
    /// outside the clock-skew window. A sustained climb means peer clocks
    /// have drifted past [`crate::cluster::auth::max_clock_skew`] and the
    /// cluster is partitioning purely on time, not on connectivity or
    /// secret mismatch.
    pub auth_skew_rejections_total: PaddedCounter,
}

impl Default for ClusterAuthMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterAuthMetrics {
    /// Create a new, zero-initialized cluster-auth metrics table.
    pub const fn new() -> Self {
        Self {
            auth_hmac_rejections_total: PaddedCounter::new(),
            auth_skew_rejections_total: PaddedCounter::new(),
        }
    }
}

/// Device-space allocator metrics.
///
/// Counters + gauges for every allocate/free call on [`crate::allocator::SlotAllocator`].
/// Gauges are refreshed inside `allocate`/`free` so `/metrics` always reports
/// the live freelist shape without a separate stat call.
#[repr(align(128))]
pub struct AllocatorMetrics {
    /// Total successful allocate calls.
    pub alloc_total: PaddedCounter,
    /// Total bytes returned to allocate callers.
    pub alloc_bytes_total: PaddedCounter,
    /// Total successful free calls.
    pub free_total: PaddedCounter,
    /// Total bytes returned to the freelist.
    pub free_bytes_total: PaddedCounter,
    /// Current number of regions in the freelist (gauge).
    pub freelist_region_count: AtomicU32,
    /// Largest contiguous freelist region in bytes (gauge).
    pub freelist_largest_region_bytes: AtomicU64,
    /// Redo entries dropped during recovery because they were corrupt
    /// (F-G1-015). Each increment corresponds to a `tracing::error!` at
    /// the rejection site in
    /// `crate::allocator::SlotAllocator::replay_free` /
    /// `replay_allocate`. Non-zero values let dashboards alert on
    /// recovery-time corruption-rejection rates.
    pub corrupt_redo_entries_total: PaddedCounter,
    /// Generation-number jumps that approach the wrapping-comparison
    /// ambiguity window (F-G1-019). Bumped whenever
    /// [`crate::record::generation_target_ahead`] sees a forward delta
    /// greater than `2^30` (half of the `2^31` order window). A
    /// sustained increase means a record is taking more than ~1B
    /// outstanding mutations between two observed generations and is
    /// approaching the point where wrapping-serial comparison can no
    /// longer disambiguate ahead vs. behind.
    pub generation_wrap_warn_total: PaddedCounter,
    /// Failures to persist the allocator snapshot at the end of crash
    /// recovery. The failure is non-fatal — the next startup re-replays
    /// the same allocator redo entries (idempotent) — but a sustained
    /// climb indicates a real disk/permission problem that will compound
    /// into multi-second replay latencies on subsequent boots. Replaces
    /// the previous `let _ = alloc.persist()` silent drop site at
    /// `recovery.rs:504` per the May-2026 external review.
    pub snapshot_persist_failures_total: PaddedCounter,
}

impl Default for AllocatorMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl AllocatorMetrics {
    /// Create a new, zero-initialized allocator metrics table.
    pub const fn new() -> Self {
        Self {
            alloc_total: PaddedCounter::new(),
            alloc_bytes_total: PaddedCounter::new(),
            free_total: PaddedCounter::new(),
            free_bytes_total: PaddedCounter::new(),
            freelist_region_count: AtomicU32::new(0),
            freelist_largest_region_bytes: AtomicU64::new(0),
            corrupt_redo_entries_total: PaddedCounter::new(),
            generation_wrap_warn_total: PaddedCounter::new(),
            snapshot_persist_failures_total: PaddedCounter::new(),
        }
    }
}

/// Blob-GC quarantine metrics (`teraslab_blob_gc_*`).
///
/// The blob reconciler QUARANTINES (retains + logs) instead of deleting a
/// blob whose primary-index entry exists without the EXTERNAL flag, and any
/// unreferenced blob seen by the recovery pass (see
/// `crate::storage::blob_gc`). These counters are the scrape-visible
/// tripwire for that: `quarantined_not_external_total > 0` means live
/// records are missing their EXTERNAL flag (a flag-fidelity defect upstream
/// — the CI scenario-11 data-loss precursor) and an operator must
/// investigate.
///
/// Semantics: each SWEEP that observes a quarantined blob re-counts it, so
/// a single retained blob grows the counter once per sweep (recovery pass +
/// each periodic tick). Alert on the value/rate being non-zero, not on the
/// magnitude — the magnitude is observations, not distinct blobs.
#[repr(align(128))]
pub struct BlobGcMetrics {
    /// Sweep observations of blobs retained because NO primary-index entry
    /// existed during the RECOVERY pass (boot-time heals may still
    /// re-register the key; the periodic sweep deletes this class instead).
    pub quarantined_no_index_total: PaddedCounter,
    /// Sweep observations of blobs retained because a primary-index entry
    /// exists WITHOUT the EXTERNAL flag (both passes). Non-zero is the
    /// flag-fidelity tripwire.
    pub quarantined_not_external_total: PaddedCounter,
}

impl BlobGcMetrics {
    /// Create a new, zero-initialized blob-GC metrics table.
    pub const fn new() -> Self {
        Self {
            quarantined_no_index_total: PaddedCounter::new(),
            quarantined_not_external_total: PaddedCounter::new(),
        }
    }
}

impl Default for BlobGcMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Process-wide blob-GC metrics. Unlike the OnceLock-installed subsystem
/// metrics below, this is a const-constructed static with an infallible
/// accessor: the counters have no owning subsystem struct, and the FIRST
/// increment site (`recovery::reconcile_blobs_after_recovery`) runs before
/// any subsystem init could have installed a reference.
static BLOB_GC_METRICS: BlobGcMetrics = BlobGcMetrics::new();

/// Borrow the process-wide blob-GC metrics (always available).
pub fn blob_gc_metrics() -> &'static BlobGcMetrics {
    &BLOB_GC_METRICS
}

// ---------------------------------------------------------------------------
// Process-wide OnceLock accessors for the subsystem metrics.
// ---------------------------------------------------------------------------

use std::sync::OnceLock;

static REPLICATION_METRICS: OnceLock<&'static ReplicationMetrics> = OnceLock::new();
static REDO_METRICS: OnceLock<&'static RedoMetrics> = OnceLock::new();
static MIGRATION_METRICS: OnceLock<&'static MigrationMetrics> = OnceLock::new();
static SWIM_METRICS: OnceLock<&'static SwimMetrics> = OnceLock::new();
static ALLOCATOR_METRICS: OnceLock<&'static AllocatorMetrics> = OnceLock::new();
static CLUSTER_AUTH_METRICS: OnceLock<&'static ClusterAuthMetrics> = OnceLock::new();

/// Install the process-wide replication metrics reference.
///
/// Idempotent: subsequent calls are silently ignored so tests that run in
/// parallel inside the same process do not panic.
pub fn init_replication_metrics(m: &'static ReplicationMetrics) {
    let _ = REPLICATION_METRICS.set(m);
}

/// Borrow the process-wide replication metrics, if installed.
pub fn replication_metrics() -> Option<&'static ReplicationMetrics> {
    REPLICATION_METRICS.get().copied()
}

/// Install the process-wide redo metrics reference.
pub fn init_redo_metrics(m: &'static RedoMetrics) {
    let _ = REDO_METRICS.set(m);
}

/// Borrow the process-wide redo metrics, if installed.
pub fn redo_metrics() -> Option<&'static RedoMetrics> {
    REDO_METRICS.get().copied()
}

/// Install the process-wide migration metrics reference.
pub fn init_migration_metrics(m: &'static MigrationMetrics) {
    let _ = MIGRATION_METRICS.set(m);
}

/// Borrow the process-wide migration metrics, if installed.
pub fn migration_metrics() -> Option<&'static MigrationMetrics> {
    MIGRATION_METRICS.get().copied()
}

/// Serializes tests that ASSERT on the process-wide migration gauges against
/// tests that PERTURB them in bulk.
///
/// `MIGRATION_METRICS` is a process-global installed once per test binary, so
/// `migration_active` is shared by every test in the binary. A test that reads
/// the gauge, performs an operation, and reads it again cannot make any claim
/// about the delta while a neighbour registers tasks concurrently — wave-10's
/// bulk registration tests (hundreds of `start_outbound` calls in one test)
/// turned that latent raciness into a routine failure. Any test on either side
/// of that contract takes this lock for its critical section; the guard is
/// deliberately poison-tolerant so one failing test does not cascade.
#[cfg(test)]
pub fn migration_metrics_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// Install the process-wide SWIM metrics reference.
pub fn init_swim_metrics(m: &'static SwimMetrics) {
    let _ = SWIM_METRICS.set(m);
}

/// Borrow the process-wide SWIM metrics, if installed.
pub fn swim_metrics() -> Option<&'static SwimMetrics> {
    SWIM_METRICS.get().copied()
}

/// Install the process-wide allocator metrics reference.
pub fn init_allocator_metrics(m: &'static AllocatorMetrics) {
    let _ = ALLOCATOR_METRICS.set(m);
}

/// Borrow the process-wide allocator metrics, if installed.
pub fn allocator_metrics() -> Option<&'static AllocatorMetrics> {
    ALLOCATOR_METRICS.get().copied()
}

/// Install the process-wide cluster-auth metrics reference.
///
/// Idempotent: subsequent calls are silently ignored so tests that run in
/// parallel inside the same process do not panic.
pub fn init_cluster_auth_metrics(m: &'static ClusterAuthMetrics) {
    let _ = CLUSTER_AUTH_METRICS.set(m);
}

/// Borrow the process-wide cluster-auth metrics, if installed.
pub fn cluster_auth_metrics() -> Option<&'static ClusterAuthMetrics> {
    CLUSTER_AUTH_METRICS.get().copied()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn padded_counter_basic() {
        let c = PaddedCounter::new();
        assert_eq!(c.get(), 0);
        c.inc();
        assert_eq!(c.get(), 1);
        c.add(10);
        assert_eq!(c.get(), 11);
    }

    #[test]
    fn padded_counter_take() {
        let c = PaddedCounter::new();
        c.add(42);
        assert_eq!(c.take(), 42);
        assert_eq!(c.get(), 0);
    }

    #[test]
    fn padded_counter_alignment() {
        // Verify cache-line padding covers both 64-byte and 128-byte architectures
        assert!(std::mem::align_of::<PaddedCounter>() >= 64);
        assert_eq!(std::mem::align_of::<PaddedCounter>(), 128);
    }

    #[test]
    fn histogram_empty() {
        let h = LatencyHistogram::new();
        assert_eq!(h.count(), 0);
        assert_eq!(h.sum_ns(), 0);
        assert_eq!(h.mean_ns(), 0);
        assert_eq!(h.percentile_ns(0.5), 0);
    }

    #[test]
    fn histogram_single_value() {
        let h = LatencyHistogram::new();
        h.record_ns(1000);
        assert_eq!(h.count(), 1);
        assert_eq!(h.sum_ns(), 1000);
        assert_eq!(h.mean_ns(), 1000);
    }

    #[test]
    fn histogram_record_since() {
        let h = LatencyHistogram::new();
        let start = Instant::now();
        // Sleep briefly to guarantee a non-zero elapsed time
        std::thread::sleep(Duration::from_micros(50));
        h.record_since(start);
        assert_eq!(h.count(), 1);
        assert!(h.sum_ns() > 0);
    }

    #[test]
    fn histogram_percentiles() {
        let h = LatencyHistogram::new();
        // Record 100 values at 1000ns each
        for _ in 0..100 {
            h.record_ns(1000);
        }
        assert_eq!(h.count(), 100);
        let p50 = h.percentile_ns(0.50);
        let p99 = h.percentile_ns(0.99);
        // Both should be in the same bucket since all values are identical
        assert!(p50 > 0);
        assert!(p99 > 0);
        // 1000ns falls in bucket 2 ([512, 1024) — log2(1000)=9, 9-7=2), upper bound = 128 << 2 = 512
        // Actually log2(1000) = 9 (since 2^9=512, 2^10=1024, 1000 < 1024)
        // bucket = 9 - 7 = 2, upper bound = 128 << 2 = 512
        // Wait, 1000 > 512 so leading_zeros(1000) = 54, log2 = 63-54 = 9
        // bucket = 9 - 7 = 2, upper bound = 128 << 2 = 512
        // But 1000 > 512 — the bucket boundary is at 512 meaning [512, 1024)
        // and the upper bound returned is 128 << 2 = 512. This is the lower bound.
        // Let's just verify the values are reasonable.
        assert_eq!(p50, p99, "all values identical so percentiles should match");
    }

    #[test]
    fn histogram_bucket_distribution() {
        let h = LatencyHistogram::new();
        // Record values at different orders of magnitude
        h.record_ns(10); // tiny — bucket 0
        h.record_ns(1_000); // 1us — bucket 2
        h.record_ns(1_000_000); // 1ms — bucket 12
        assert_eq!(h.count(), 3);
        assert_eq!(h.sum_ns(), 1_001_010);
    }

    /// F-G6-023 regression guard: `bucket_upper_ns_at` must return the
    /// canonical `128 << i` series for every non-terminal bucket and only
    /// fall back to `u64::MAX` for the very last bucket. The Prometheus
    /// renderer in `src/server/http.rs` depends on this so percentile
    /// estimates retain resolution all the way up to bucket 23.
    #[test]
    fn histogram_bucket_upper_bounds_are_powers_of_two_until_last() {
        let h = LatencyHistogram::new();
        // Bucket 0 is a special-case (128 ns lower-bound floor).
        assert_eq!(h.bucket_upper_ns_at(0), 128);
        // Every interior bucket is 128 << i.
        for i in 1..NUM_BUCKETS - 1 {
            let want = 128u64 << i;
            assert_eq!(
                h.bucket_upper_ns_at(i),
                want,
                "bucket {i} upper bound must be {want} ns (128 << {i}); off-by-one would \
                 alias the [{want}, +Inf) range into the +Inf bucket and lose resolution",
            );
        }
        // The final bucket is open-ended.
        assert_eq!(h.bucket_upper_ns_at(NUM_BUCKETS - 1), u64::MAX);
        // And out-of-range indexes saturate to +Inf rather than panic.
        assert_eq!(h.bucket_upper_ns_at(NUM_BUCKETS), u64::MAX);
        assert_eq!(h.bucket_upper_ns_at(NUM_BUCKETS + 16), u64::MAX);
        // Specifically: bucket 23 must NOT be aliased into +Inf. The
        // F-G6-023 finding suggested a precision loss between ~537 ms
        // and infinity; verify the renderer-visible bound matches the
        // documented half-open layout.
        assert_eq!(h.bucket_upper_ns_at(23), 128u64 << 23);
        // ~1.07 s — well above 1 second, confirming the doc comment fix.
        assert!(h.bucket_upper_ns_at(23) > 1_000_000_000);
        assert!(h.bucket_upper_ns_at(23) < 2_000_000_000);
    }

    #[test]
    fn thread_metrics_const() {
        // Verify ThreadMetrics can be const-initialized (usable as a static)
        static METRICS: ThreadMetrics = ThreadMetrics::new();
        METRICS.spends_attempted.inc();
        assert_eq!(METRICS.spends_attempted.get(), 1);
    }

    #[test]
    fn thread_histograms_const() {
        // Verify ThreadHistograms can be const-initialized (usable as a static)
        static HISTS: ThreadHistograms = ThreadHistograms::new();
        HISTS.spend_latency.record_ns(500);
        assert_eq!(HISTS.spend_latency.count(), 1);
    }

    #[test]
    fn metrics_overhead_under_20ns() {
        // Benchmark: verify counter increment is fast enough for the hot path.
        // In debug builds, atomics are not inlined so we allow a higher threshold.
        // The real performance target (< 20ns) is verified in release builds.
        let c = PaddedCounter::new();
        let iterations = 1_000_000u64;
        let start = Instant::now();
        for _ in 0..iterations {
            std::hint::black_box(&c).inc();
        }
        let elapsed = start.elapsed();
        let ns_per_op = elapsed.as_nanos() as f64 / iterations as f64;

        // In release mode: must be under 20ns (the real target).
        // In debug mode: allow up to 100ns since atomics are not inlined.
        let limit = if cfg!(debug_assertions) { 100.0 } else { 20.0 };
        assert!(
            ns_per_op < limit,
            "counter overhead {ns_per_op:.1}ns exceeds {limit}ns target"
        );
    }

    // -----------------------------------------------------------------------
    // Phase 2: LabeledCounter / OpOutcomeCounters / OpCode / Outcome
    // -----------------------------------------------------------------------

    #[test]
    fn outcome_discriminants_cover_all_variants() {
        // Basic sanity: `all()` matches the discriminant range, each variant
        // has a unique as_str(), and ordering is stable.
        let all = Outcome::all();
        assert_eq!(all.len(), OUTCOME_CARDINALITY);
        for (i, o) in all.iter().enumerate() {
            assert_eq!(*o as u8 as usize, i, "Outcome discriminant mismatch at {i}");
        }
        // Exhaustive match — the compiler will flag any new variants.
        for o in all {
            let s = o.as_str();
            assert!(!s.is_empty(), "empty label string for {o:?}");
        }
    }

    #[test]
    fn opcode_discriminants_cover_all_variants() {
        let all = OpCode::all();
        assert_eq!(all.len(), OP_CARDINALITY);
        for (i, op) in all.iter().enumerate() {
            assert_eq!(*op as u8 as usize, i, "OpCode discriminant mismatch at {i}");
        }
        for op in all {
            let s = op.as_str();
            assert!(!s.is_empty(), "empty label string for {op:?}");
        }
    }

    #[test]
    fn labeled_counter_inc_and_get_roundtrip() {
        // Bump each Outcome a distinct number of times; each cell should
        // report exactly that count and nothing else.
        let lc = LabeledCounter::<OUTCOME_CARDINALITY>::new();
        let expected: [u64; OUTCOME_CARDINALITY] = [1, 2, 3, 4, 5, 6, 7, 8];
        for (i, n) in expected.iter().enumerate() {
            for _ in 0..*n {
                lc.inc(i);
            }
        }
        for (i, n) in expected.iter().enumerate() {
            assert_eq!(lc.get(i), *n, "cell {i} count mismatch");
        }
        // Out-of-range index must not panic and must report 0.
        assert_eq!(lc.get(OUTCOME_CARDINALITY + 7), 0);
        lc.inc(OUTCOME_CARDINALITY + 7); // no-op — must not alter any cell.
        for (i, n) in expected.iter().enumerate() {
            assert_eq!(lc.get(i), *n, "cell {i} altered by OOB inc");
        }
    }

    #[test]
    fn op_outcome_counters_inc_and_get_roundtrip() {
        let c = OpOutcomeCounters::new();
        c.inc(OpCode::Spend, Outcome::Ok);
        c.inc(OpCode::Spend, Outcome::Ok);
        c.inc(OpCode::Spend, Outcome::ErrConflicting);
        c.inc(OpCode::Create, Outcome::Ok);
        c.inc_by(OpCode::Delete, Outcome::ErrFrozen, 5);
        assert_eq!(c.get(OpCode::Spend, Outcome::Ok), 2);
        assert_eq!(c.get(OpCode::Spend, Outcome::ErrConflicting), 1);
        assert_eq!(c.get(OpCode::Spend, Outcome::Idempotent), 0);
        assert_eq!(c.get(OpCode::Create, Outcome::Ok), 1);
        assert_eq!(c.get(OpCode::Delete, Outcome::ErrFrozen), 5);
        // Untouched cells must still be 0.
        assert_eq!(c.get(OpCode::Delete, Outcome::Ok), 0);
    }

    #[test]
    fn op_outcome_counters_const_init() {
        // Must be usable in static position (same contract as ThreadMetrics).
        static OPS: OpOutcomeCounters = OpOutcomeCounters::new();
        OPS.inc(OpCode::Unspend, Outcome::Idempotent);
        assert_eq!(OPS.get(OpCode::Unspend, Outcome::Idempotent), 1);
    }

    #[test]
    fn labeled_counter_inc_is_single_atomic_add() {
        // Perf smoke-test: the labeled table's inc path must be allocation-free
        // and the same order of cost as a scalar PaddedCounter. On the CI host
        // we allow up to 50ms for 1M ops — that's 50ns/op which is well above
        // atomic-fetch-add overhead but below any plausible allocation or
        // string-interning regression.
        let c = OpOutcomeCounters::new();
        let iterations = 1_000_000u64;
        let start = Instant::now();
        for _ in 0..iterations {
            std::hint::black_box(&c).inc(OpCode::Spend, Outcome::Ok);
        }
        let elapsed = start.elapsed();
        // Release target is 50ms. Debug builds don't inline atomics so we
        // allow a generous multiplier; the test's purpose is to catch
        // accidental allocation, not to set an absolute floor.
        let limit_ms: u128 = if cfg!(debug_assertions) { 500 } else { 50 };
        assert!(
            elapsed.as_millis() < limit_ms,
            "labeled counter inc took {}ms for 1M ops (limit {}ms)",
            elapsed.as_millis(),
            limit_ms,
        );
        assert_eq!(c.get(OpCode::Spend, Outcome::Ok), iterations);
    }

    #[test]
    fn writer_gauge_tracks_concurrency_high_water() {
        reset_writers_max();
        assert_eq!(writers_in_flight(), 0);
        {
            let _a = writer_enter();
            assert_eq!(writers_in_flight(), 1);
            {
                let _b = writer_enter();
                assert_eq!(writers_in_flight(), 2);
                assert_eq!(writers_in_flight_max(), 2);
            }
            // _b dropped: current falls, max stays.
            assert_eq!(writers_in_flight(), 1);
            assert_eq!(writers_in_flight_max(), 2);
        }
        assert_eq!(writers_in_flight(), 0);
        assert_eq!(writers_in_flight_max(), 2);
        reset_writers_max();
        assert_eq!(writers_in_flight_max(), 0);
    }

    #[test]
    fn thread_metrics_carries_operations_table() {
        static METRICS: ThreadMetrics = ThreadMetrics::new();
        METRICS.operations.inc(OpCode::Freeze, Outcome::Ok);
        METRICS.operations.inc(OpCode::Freeze, Outcome::ErrFrozen);
        METRICS.operations.inc(OpCode::Freeze, Outcome::ErrFrozen);
        assert_eq!(METRICS.operations.get(OpCode::Freeze, Outcome::Ok), 1);
        assert_eq!(
            METRICS.operations.get(OpCode::Freeze, Outcome::ErrFrozen),
            2
        );
        assert_eq!(
            METRICS.operations.get(OpCode::Freeze, Outcome::Idempotent),
            0
        );
    }
}
