//go:build load

package load

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// row is what one phase measured.
type row struct {
	phase, note string
	probe       probeResult
	// counts and sizes are what the relay was sent, by app and kind.
	counts  map[string]int
	sizes   map[string]int64
	peak    int64
	cpu     time.Duration
	elapsed time.Duration
}

func (r row) String() string {
	return fmt.Sprintf("%s: quiet p50 %s p99 %s max %s, %d late, %d slow writes of %d; service peak %d MiB, %.1f cores; sent %s",
		r.phase, ms(r.probe.p50), ms(r.probe.p99), ms(r.probe.maxDelay), r.probe.late, r.probe.slowWrites, r.probe.writes,
		r.peak>>20, r.cpu.Seconds()/r.elapsed.Seconds(), r.sent())
}

// sent lists what the relay was sent, such as "noisy gap 1000 (0 MiB)".
func (r row) sent() string {
	var parts []string
	for _, kind := range slices.Sorted(maps.Keys(r.counts)) {
		parts = append(parts, fmt.Sprintf("%s %d (%d MiB)", kind, r.counts[kind], r.sizes[kind]>>20))
	}
	return strings.Join(parts, "; ")
}

func ms(d time.Duration) string { return fmt.Sprintf("%d ms", d.Milliseconds()) }

// report is the markdown table of every phase.
type report struct{ rows []row }

func newReport() *report { return &report{} }

func (r *report) add(x row) { r.rows = append(r.rows, x) }

func (r *report) String() string {
	var b strings.Builder
	b.WriteString("| Phase | What the noisy app does | Quiet app p50 / p99 / max | Quiet changes over a second late | Service peak memory | Service CPU | Sent to the relay |\n")
	b.WriteString("|---|---|---|---|---|---|---|\n")
	for _, x := range r.rows {
		fmt.Fprintf(&b, "| %s | %s | %s / %s / %s | %d | %d MiB | %.1f cores over %.0f s | %s |\n",
			x.phase, x.note, ms(x.probe.p50), ms(x.probe.p99), ms(x.probe.maxDelay), x.probe.late,
			x.peak>>20, x.cpu.Seconds()/x.elapsed.Seconds(), x.elapsed.Seconds(), x.sent())
	}
	return b.String()
}
