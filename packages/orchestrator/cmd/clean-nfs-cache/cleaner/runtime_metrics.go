package cleaner

import (
	"context"
	"fmt"
	"runtime/metrics"

	"go.opentelemetry.io/otel/metric"
)

// runtime/metrics names. metrics.Read does NOT stop the world (unlike
// runtime.ReadMemStats), so these are cheap to sample on the batch hot loop and
// at every metric export.
const (
	rmAllocBytes = "/gc/heap/allocs:bytes"      // cumulative bytes allocated
	rmGCCycles   = "/gc/cycles/total:gc-cycles" // cumulative completed GC cycles
	rmHeapLive   = "/memory/classes/heap/objects:bytes"
	rmGoroutines = "/sched/goroutines:goroutines"
	rmGCCPU      = "/cpu/classes/gc/total:cpu-seconds"
	rmCPU        = "/cpu/classes/total:cpu-seconds"
)

// allocSampler reads the cumulative alloc-bytes and GC-cycle counters via
// runtime/metrics (no stop-the-world). The batch loop takes deltas between
// consecutive reads to attribute allocation + GC cost to each batch.
type allocSampler struct {
	s []metrics.Sample
}

func newAllocSampler() *allocSampler {
	return &allocSampler{s: []metrics.Sample{{Name: rmAllocBytes}, {Name: rmGCCycles}}}
}

// read returns the cumulative (allocBytes, gcCycles).
func (a *allocSampler) read() (allocBytes, gcCycles uint64) {
	metrics.Read(a.s)

	return a.s[0].Value.Uint64(), a.s[1].Value.Uint64()
}

// registerRuntimeObservers wires process-level heap/goroutine/GC/CPU as OTEL
// observables fed from runtime/metrics (non-STW), sampled once per export. The
// GC overhead fraction is rate(gc.cpu.seconds) / rate(cpu.seconds).
func registerRuntimeObservers(meter metric.Meter) error {
	heapLive, err := meter.Int64ObservableGauge("nfsclean.runtime.heap.live.bytes",
		metric.WithDescription("Live heap object bytes (/memory/classes/heap/objects:bytes) — the cleaner's in-memory footprint"),
		metric.WithUnit("By"))
	if err != nil {
		return fmt.Errorf("runtime.heap.live.bytes: %w", err)
	}
	goroutines, err := meter.Int64ObservableGauge("nfsclean.runtime.goroutines",
		metric.WithDescription("Goroutine count (/sched/goroutines:goroutines)"))
	if err != nil {
		return fmt.Errorf("runtime.goroutines: %w", err)
	}
	gcCPU, err := meter.Float64ObservableCounter("nfsclean.runtime.gc.cpu.seconds",
		metric.WithDescription("Cumulative GC CPU seconds; rate()/nfsclean.runtime.cpu.seconds = GC overhead fraction"),
		metric.WithUnit("s"))
	if err != nil {
		return fmt.Errorf("runtime.gc.cpu.seconds: %w", err)
	}
	cpu, err := meter.Float64ObservableCounter("nfsclean.runtime.cpu.seconds",
		metric.WithDescription("Cumulative total CPU seconds for the process (/cpu/classes/total:cpu-seconds)"),
		metric.WithUnit("s"))
	if err != nil {
		return fmt.Errorf("runtime.cpu.seconds: %w", err)
	}

	s := []metrics.Sample{{Name: rmHeapLive}, {Name: rmGoroutines}, {Name: rmGCCPU}, {Name: rmCPU}}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		metrics.Read(s)
		o.ObserveInt64(heapLive, int64(s[0].Value.Uint64()))
		o.ObserveInt64(goroutines, int64(s[1].Value.Uint64()))
		o.ObserveFloat64(gcCPU, s[2].Value.Float64())
		o.ObserveFloat64(cpu, s[3].Value.Float64())

		return nil
	}, heapLive, goroutines, gcCPU, cpu)
	if err != nil {
		return fmt.Errorf("register runtime callback: %w", err)
	}

	return nil
}
