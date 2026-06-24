package cleaner

import (
	"fmt"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// Metric attribute keys (Attr*) and the values they take (Val*) used across
// the cleaner.
const (
	AttrDepth  = "depth"
	AttrKind   = "kind"
	AttrSource = "source"
	AttrResult = "result"
	AttrAction = "action"

	ValKindFile              = "file"
	ValKindDir               = "dir"
	ValKindTrulyEmpty        = "truly_empty"
	ValKindOrphanNoMemRootfs = "orphan_no_memfile_rootfs"
	ValSrcInDir              = "in_dir"
	ValSrcAlone              = "standalone"
	ValResultOk              = "ok"
	ValResultErr             = "err"
	ValResultAGN             = "already_gone"
	ValResultSAC             = "skipped_atime_changed"
	ValActionDeleted         = "deleted"
	ValActionSkippedGrace    = "skipped_grace_period"
	ValActionDeleteFailed    = "delete_failed"
)

// All histogram instruments below are exported as base-2 exponential (native)
// histograms — the cleaner's meter installs a base-2 exponential aggregation
// selector (see newOtelMetrics in main.go), matching the rest of the fleet — so
// buckets are auto-generated at high resolution across any value range (ms
// scans, second-to-month ages) and no explicit boundaries are needed here.

// Metrics holds the OTEL instruments emitted by the cleaner. Construct via
// NewMetrics; for no-op behaviour pass a noop.MeterProvider().Meter("…").
type Metrics struct {
	// Per-directory scan timings & shape.
	ScanReaddirDuration     metric.Int64Histogram // ms; whole READDIR phase; attrs: depth
	ScanReaddirPageDuration metric.Int64Histogram // ms; one ReadDir(2048) page; attrs: depth
	ScanStatPhaseDuration   metric.Int64Histogram // ms; attrs: depth
	ScanEntries             metric.Int64Histogram // count; attrs: depth, kind

	// Per-stat & per-delete timings.
	StatDuration          metric.Int64Histogram // ms
	BatchAssembleDuration metric.Int64Histogram // ms; wall time per BatchN candidates
	DeleteQueueWait       metric.Int64Histogram // ms; enqueue → Deleter pickup
	DeleteUnlinkDuration  metric.Int64Histogram // ms; os.Remove wall time
	DeleteAge             metric.Int64Histogram // s; age (now - atime) of each deleted file

	// Delete throughput (sum/rate replaces the summary log's totals & per-sec).
	DeleteSubmitted metric.Int64Counter // candidates enqueued for deletion
	DeleteBytes     metric.Int64Counter // bytes freed by successful deletes

	// Per-batch resource cost (runtime/metrics deltas; non-STW).
	BatchAllocBytes metric.Int64Histogram // By; bytes allocated during a batch
	BatchGCCycles   metric.Int64Histogram // GC cycles completed during a batch
	BatchReinserted metric.Int64Counter   // too-young candidates returned to the tree

	// In-memory tree size — the cleaner's memory-cost driver.
	TreeFiles metric.Int64Gauge // files currently tracked in the scan tree
	TreeDirs  metric.Int64Gauge // dirs currently tracked in the scan tree

	// Op counters.
	ReaddirOps metric.Int64Counter // attrs: depth
	StatOps    metric.Int64Counter // attrs: source
	UnlinkOps  metric.Int64Counter // attrs: result
	RmdirOps   metric.Int64Counter // attrs: result
	ScanBusy   metric.Int64Counter // ErrBusy retries on scanDir

	// Empty/orphan directory encounters during scan.
	EmptyDirEncountered metric.Int64Counter // attrs: kind, action
}

// NewMetrics builds all instruments from the given meter. A noop meter
// produces noop instruments that are safe to call but record nothing.
func NewMetrics(meter metric.Meter) (*Metrics, error) {
	m := &Metrics{}
	var err error

	if m.ScanReaddirDuration, err = meter.Int64Histogram(
		"nfsclean.scan.readdir.duration",
		metric.WithDescription("Duration of the whole READDIR phase of a directory scan (all batches)"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("scan.readdir.duration: %w", err)
	}

	if m.ScanReaddirPageDuration, err = meter.Int64Histogram(
		"nfsclean.scan.readdir.page.duration",
		metric.WithDescription("Duration of a single ReadDir(2048) page within a scan; exposes per-call cost and degradation across a huge directory"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("scan.readdir.page.duration: %w", err)
	}

	if m.ScanStatPhaseDuration, err = meter.Int64Histogram(
		"nfsclean.scan.stat_phase.duration",
		metric.WithDescription("Duration of the stat phase of a directory scan (submit + drain all per-entry stats)"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("scan.stat_phase.duration: %w", err)
	}

	if m.ScanEntries, err = meter.Int64Histogram(
		"nfsclean.scan.entries",
		metric.WithDescription("Number of entries observed in a directory by a scan, split by kind"),
		metric.WithUnit("{entry}"),
	); err != nil {
		return nil, fmt.Errorf("scan.entries: %w", err)
	}

	if m.StatDuration, err = meter.Int64Histogram(
		"nfsclean.stat.duration",
		metric.WithDescription("Duration of a single statx call (in-dir or standalone)"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("stat.duration: %w", err)
	}

	if m.BatchAssembleDuration, err = meter.Int64Histogram(
		"nfsclean.batch.assemble.duration",
		metric.WithDescription("Wall time to assemble a full batch of BatchN candidates"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("batch.assemble.duration: %w", err)
	}

	if m.DeleteQueueWait, err = meter.Int64Histogram(
		"nfsclean.delete.queue_wait.duration",
		metric.WithDescription("Time a candidate spent waiting in the delete channel before a Deleter picked it up"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("delete.queue_wait.duration: %w", err)
	}

	if m.DeleteUnlinkDuration, err = meter.Int64Histogram(
		"nfsclean.delete.unlink.duration",
		metric.WithDescription("Wall time of a single os.Remove call"),
		metric.WithUnit("ms"),
	); err != nil {
		return nil, fmt.Errorf("delete.unlink.duration: %w", err)
	}

	if m.DeleteAge, err = meter.Int64Histogram(
		"nfsclean.delete.age",
		metric.WithDescription("Age (now - atime) of each successfully deleted file; per-interval distribution shows whether the cleaner is evicting cold files or recently-used ones"),
		metric.WithUnit("s"),
	); err != nil {
		return nil, fmt.Errorf("delete.age: %w", err)
	}

	if m.ReaddirOps, err = meter.Int64Counter(
		"nfsclean.readdir.ops",
		metric.WithDescription("Total ReadDir(2048) syscalls issued during scans"),
	); err != nil {
		return nil, fmt.Errorf("readdir.ops: %w", err)
	}

	if m.StatOps, err = meter.Int64Counter(
		"nfsclean.stat.ops",
		metric.WithDescription("Total statx calls (in-dir during scan, or standalone before delete)"),
	); err != nil {
		return nil, fmt.Errorf("stat.ops: %w", err)
	}

	if m.UnlinkOps, err = meter.Int64Counter(
		"nfsclean.unlink.ops",
		metric.WithDescription("Total file delete attempts, by outcome"),
	); err != nil {
		return nil, fmt.Errorf("unlink.ops: %w", err)
	}

	if m.RmdirOps, err = meter.Int64Counter(
		"nfsclean.rmdir.ops",
		metric.WithDescription("Total empty-directory removals, by outcome"),
	); err != nil {
		return nil, fmt.Errorf("rmdir.ops: %w", err)
	}

	if m.ScanBusy, err = meter.Int64Counter(
		"nfsclean.scan.busy",
		metric.WithDescription("ErrBusy hits when a scanner tried a directory another scanner had already claimed"),
	); err != nil {
		return nil, fmt.Errorf("scan.busy: %w", err)
	}

	if m.EmptyDirEncountered, err = meter.Int64Counter(
		"nfsclean.empty_dir.encountered",
		metric.WithDescription("Directories scanned that were either truly empty or orphaned (no memfile/ or rootfs.ext4/ subdir), split by what we did about it"),
	); err != nil {
		return nil, fmt.Errorf("empty_dir.encountered: %w", err)
	}

	if m.DeleteSubmitted, err = meter.Int64Counter(
		"nfsclean.delete.submitted",
		metric.WithDescription("Candidates enqueued for deletion (before the pre-delete atime recheck)"),
	); err != nil {
		return nil, fmt.Errorf("delete.submitted: %w", err)
	}

	if m.DeleteBytes, err = meter.Int64Counter(
		"nfsclean.delete.bytes",
		metric.WithDescription("Bytes freed by successful deletes; rate() is the cleaner's reclaim throughput"),
		metric.WithUnit("By"),
	); err != nil {
		return nil, fmt.Errorf("delete.bytes: %w", err)
	}

	if m.BatchAllocBytes, err = meter.Int64Histogram(
		"nfsclean.batch.alloc.bytes",
		metric.WithDescription("Bytes allocated while processing one batch (runtime/metrics delta, non-STW) — the allocation cost of a batch"),
		metric.WithUnit("By"),
	); err != nil {
		return nil, fmt.Errorf("batch.alloc.bytes: %w", err)
	}

	if m.BatchGCCycles, err = meter.Int64Histogram(
		"nfsclean.batch.gc.cycles",
		metric.WithDescription("GC cycles completed while processing one batch (runtime/metrics delta)"),
	); err != nil {
		return nil, fmt.Errorf("batch.gc.cycles: %w", err)
	}

	if m.BatchReinserted, err = meter.Int64Counter(
		"nfsclean.batch.reinserted",
		metric.WithDescription("Candidates too young to delete that were returned to the scan tree; high vs deletes = a picked-over cache"),
	); err != nil {
		return nil, fmt.Errorf("batch.reinserted: %w", err)
	}

	if m.TreeFiles, err = meter.Int64Gauge(
		"nfsclean.tree.files",
		metric.WithDescription("Files currently held in the in-memory scan tree"),
	); err != nil {
		return nil, fmt.Errorf("tree.files: %w", err)
	}

	if m.TreeDirs, err = meter.Int64Gauge(
		"nfsclean.tree.dirs",
		metric.WithDescription("Dirs currently held in the in-memory scan tree"),
	); err != nil {
		return nil, fmt.Errorf("tree.dirs: %w", err)
	}

	if err = registerRuntimeObservers(meter); err != nil {
		return nil, fmt.Errorf("runtime observers: %w", err)
	}

	return m, nil
}

// NoopMetrics returns a Metrics whose instruments record nothing. Useful for
// tests and for runs without an OTEL collector endpoint.
func NoopMetrics() *Metrics {
	m, err := NewMetrics(noop.NewMeterProvider().Meter("clean-nfs-cache-noop"))
	if err != nil {
		// noop meter cannot return errors; this is unreachable.
		panic(fmt.Sprintf("noop metrics construction failed: %v", err))
	}
	return m
}
