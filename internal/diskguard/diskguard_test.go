package diskguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/tetral-ai/tetral/internal/diskguard"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
)

type records struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *records) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

func (r *records) take(t *testing.T) []string {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var events []string
	for line := range strings.Lines(r.buf.String()) {
		var record struct {
			Msg   string `json:"msg"`
			Level string `json:"level"`
			Path  string `json:"disk.path"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a record is not JSON: %s", line)
		}
		events = append(events, record.Level+" "+record.Msg+" "+record.Path)
	}
	r.buf.Reset()
	return events
}

func guarded(t *testing.T, cfg diskguard.Config, space map[string]diskguard.Space) (*diskguard.Guard, *records) {
	t.Helper()
	out := &records{}
	return diskguard.New(cfg, func(path string) (diskguard.Space, error) {
		found, ok := space[path]
		if !ok {
			return diskguard.Space{}, errors.New("no such folder")
		}
		return found, nil
	}, workloadtest.Logger(t, out, "entry", "../../services/entry/observability/observability.json")), out
}

func TestADiskWarnsOnlyWhenBothChecksFailAndStopsGrowthBelowItsFloorUntilTheSpaceIsWellBack(t *testing.T) {
	t.Parallel()
	space := map[string]diskguard.Space{}
	guard, out := guarded(t, diskguard.Config{Paths: []string{"/data"}, WarnUsedPercent: 80, WarnFreeBytes: 100, StopFreeBytes: 20}, space)
	for _, step := range []struct {
		total, free uint64
		stopped     bool
		events      []string
	}{
		{1000, 500, false, nil},
		{1000, 150, false, nil},
		{400, 90, false, nil},
		{1000, 100, false, nil},
		{1000, 99, false, []string{"WARN disk.space_low /data"}},
		{1000, 20, false, nil},
		{1000, 19, true, []string{"ERROR disk.growth_stopped /data"}},
		{1000, 0, true, nil},
		{1000, 29, true, nil},
		{1000, 30, false, []string{"INFO disk.growth_resumed /data"}},
		{1000, 25, false, nil},
		{1000, 19, true, []string{"ERROR disk.growth_stopped /data"}},
		{1000, 500, false, []string{"INFO disk.space_recovered /data", "INFO disk.growth_resumed /data"}},
	} {
		space["/data"] = diskguard.Space{TotalBytes: step.total, FreeBytes: step.free}
		guard.Check(context.Background())
		if events := out.take(t); guard.GrowthStopped() != step.stopped || !reflect.DeepEqual(events, step.events) {
			t.Fatalf("with %d of %d bytes free growth is stopped %t and the records are %q; want %t and %q", step.free, step.total, guard.GrowthStopped(), events, step.stopped, step.events)
		}
		want := "tetral_disk_growth_stopped gauge 0"
		if step.stopped {
			want = "tetral_disk_growth_stopped gauge 1"
		}
		var read []string
		metrics, err := guard.Metrics(context.Background())
		for _, metric := range metrics {
			read = append(read, fmt.Sprintf("%s %s %g", metric.Name, metric.Type, metric.Value))
		}
		if err != nil || !reflect.DeepEqual(read, []string{want}) {
			t.Fatalf("with %d of %d bytes free the guard's metrics read %q, %v; want %q", step.free, step.total, read, err, want)
		}
	}
}

func TestOneFullDiskOfSeveralStopsGrowthAndADiskThatCannotBeMeasuredKeepsItsLastStanding(t *testing.T) {
	t.Parallel()
	space := map[string]diskguard.Space{"/data": {TotalBytes: 1000, FreeBytes: 500}, "/objects": {TotalBytes: 1000, FreeBytes: 5}}
	guard, out := guarded(t, diskguard.Config{Paths: []string{"/data", "/objects"}, WarnUsedPercent: 80, WarnFreeBytes: 100, StopFreeBytes: 20}, space)
	guard.Check(context.Background())
	if events, want := out.take(t), []string{"WARN disk.space_low /objects", "ERROR disk.growth_stopped /objects"}; !guard.GrowthStopped() || !reflect.DeepEqual(events, want) {
		t.Fatalf("with one of two disks full growth is stopped %t and the records are %q; want it stopped and %q", guard.GrowthStopped(), events, want)
	}
	delete(space, "/objects")
	guard.Check(context.Background())
	if events, want := out.take(t), []string{"ERROR disk.measure_failed /objects"}; !guard.GrowthStopped() || !reflect.DeepEqual(events, want) {
		t.Fatalf("with the full disk not measurable growth is stopped %t and the records are %q; want it still stopped and %q", guard.GrowthStopped(), events, want)
	}
	guard.Check(context.Background())
	if events := out.take(t); !guard.GrowthStopped() || len(events) != 0 {
		t.Fatalf("at the second failed measurement growth is stopped %t and the records are %q; want it still stopped and the failure recorded once", guard.GrowthStopped(), events)
	}
	space["/objects"] = diskguard.Space{TotalBytes: 1000, FreeBytes: 900}
	guard.Check(context.Background())
	if events, want := out.take(t), []string{"INFO disk.space_recovered /objects", "INFO disk.growth_resumed /objects"}; guard.GrowthStopped() || !reflect.DeepEqual(events, want) {
		t.Fatalf("with both disks free growth is stopped %t and the records are %q; want it resumed and %q", guard.GrowthStopped(), events, want)
	}
	var none *diskguard.Guard
	if none.GrowthStopped() {
		t.Fatal("no guard stops growth")
	}
}

func TestARunningGuardMeasuresAgainAndAgainUntilItIsStoppedAndAFolderOfThisHostIsMeasured(t *testing.T) {
	t.Parallel()
	measured := make(chan chan diskguard.Space)
	guard := diskguard.New(diskguard.Config{Paths: []string{"/data"}, WarnUsedPercent: 80, WarnFreeBytes: 100, StopFreeBytes: 20, Interval: 1}, func(string) (diskguard.Space, error) {
		answer := make(chan diskguard.Space)
		measured <- answer
		return <-answer, nil
	}, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		guard.Run(ctx)
	}()
	for round, free := range []uint64{500, 5, 500} {
		answer := <-measured
		if stopped, want := guard.GrowthStopped(), round == 2; stopped != want {
			t.Fatalf("before the measurement %d growth is stopped %t; want %t", round, stopped, want)
		}
		answer <- diskguard.Space{TotalBytes: 1000, FreeBytes: free}
	}
	last := <-measured
	if guard.GrowthStopped() {
		t.Fatal("after the disk was measured free again growth is still stopped")
	}
	cancel()
	for running := true; running; {
		select {
		case last <- diskguard.Space{TotalBytes: 1000, FreeBytes: 500}:
			last = nil
		case last = <-measured:
		case <-ended:
			running = false
		}
	}

	space, err := diskguard.Statfs(t.TempDir())
	if err != nil || space.TotalBytes == 0 || space.FreeBytes > space.TotalBytes {
		t.Fatalf("a folder of this host measures %+v, %v; want a size and no more free than that", space, err)
	}
	if _, err := diskguard.Statfs(t.TempDir() + "/absent"); err == nil {
		t.Fatal("a folder that does not exist was measured")
	}
}

func TestTheDiskSettingsAreReadWithTheirDefaultsAndRefusedWhenTheyCannotHold(t *testing.T) {
	t.Parallel()
	from := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}
	cfg, err := diskguard.ConfigFromEnv(from(nil), "/var/lib/tetral/data")
	if want := (diskguard.Config{Paths: []string{"/var/lib/tetral/data"}, WarnUsedPercent: 80, WarnFreeBytes: 10 << 30, StopFreeBytes: 2 << 30, Interval: cfg.Interval}); err != nil || !reflect.DeepEqual(cfg, want) || cfg.Interval <= 0 {
		t.Fatalf("with nothing set the settings are %+v, %v; want %+v", cfg, err, want)
	}
	cfg, err = diskguard.ConfigFromEnv(from(map[string]string{
		diskguard.EnvPaths: " /var/lib/postgresql , /var/lib/tetral/data,,/var/log ", diskguard.EnvWarnUsedPercent: "70",
		diskguard.EnvWarnFreeBytes: "5000", diskguard.EnvStopFreeBytes: "5000",
	}), "/var/lib/tetral/data")
	if want := []string{"/var/lib/tetral/data", "/var/lib/postgresql", "/var/log"}; err != nil || !reflect.DeepEqual(cfg.Paths, want) || cfg.WarnUsedPercent != 70 || cfg.WarnFreeBytes != 5000 || cfg.StopFreeBytes != 5000 {
		t.Fatalf("the settings read as %+v, %v; want the folders %q once each, 70 percent and 5000 bytes twice", cfg, err, want)
	}
	for name, values := range map[string]map[string]string{
		"a percent of 0":                 {diskguard.EnvWarnUsedPercent: "0"},
		"a percent of 100":               {diskguard.EnvWarnUsedPercent: "100"},
		"a percent that is no number":    {diskguard.EnvWarnUsedPercent: "most"},
		"no warning bytes":               {diskguard.EnvWarnFreeBytes: "0"},
		"negative stop bytes":            {diskguard.EnvStopFreeBytes: "-1"},
		"a stop floor above the warning": {diskguard.EnvWarnFreeBytes: "100", diskguard.EnvStopFreeBytes: "101"},
	} {
		if cfg, err := diskguard.ConfigFromEnv(from(values)); err == nil {
			t.Errorf("%s was read as %+v; want it refused", name, cfg)
		}
	}
}
