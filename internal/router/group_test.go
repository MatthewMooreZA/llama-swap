package router

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/logmon"
	"github.com/mostlygeek/llama-swap/internal/process"
)

// newTestGroup builds a Group directly from the supplied processes and config,
// bypassing NewGroup's call to process.New.
func newTestGroup(t *testing.T, conf config.Config, processes map[string]process.Process) *Group {
	t.Helper()
	modelToGroup := make(map[string]string)
	for gid, gcfg := range conf.Routing.Router.Settings.Groups {
		for _, mid := range gcfg.Members {
			modelToGroup[mid] = gid
		}
	}
	swapper := &groupSwapper{
		config:       conf,
		modelToGroup: modelToGroup,
	}
	base, err := newBaseRouter("group", conf, processes, logmon.NewWriter(io.Discard), swapper)
	if err != nil {
		t.Fatalf("newBaseRouter: %v", err)
	}
	base.testProcessed = make(chan struct{}, 64)
	g := &Group{baseRouter: base}
	go base.run()
	t.Cleanup(func() {
		if !g.shuttingDown.Load() {
			_ = g.Shutdown(time.Second)
		}
	})
	return g
}

func TestGroup_NewGroup_DuplicateMembership(t *testing.T) {
	conf := config.Config{
		Routing: groupRouting(map[string]config.GroupConfig{
			"g1": {Swap: true, Members: []string{"a"}},
			"g2": {Swap: true, Members: []string{"a"}},
		}),
		Models: map[string]config.ModelConfig{
			"a": {},
		},
	}
	if _, err := NewGroup(conf, logmon.NewGroup(io.Discard, true, true, true)); err == nil {
		t.Fatalf("expected error for duplicate membership")
	}
}

func TestGroup_ServeHTTP_SwapStopsPrevious(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()
	go a.Run(0) // park a Run goroutine so Stop has something to release

	b := newFakeProcess("b")
	b.autoReady = true

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g": {Swap: true, Exclusive: true, Members: []string{"a", "b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": b})

	w := httptest.NewRecorder()
	g.ServeHTTP(w, newRequest("b"))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := a.stopCalls.Load(); got != 1 {
		t.Errorf("a.stopCalls=%d want 1", got)
	}
	if got := b.runCalls.Load(); got != 1 {
		t.Errorf("b.runCalls=%d want 1", got)
	}
	if got := b.serveCalls.Load(); got != 1 {
		t.Errorf("b.serveCalls=%d want 1", got)
	}
}

func TestGroup_NonSwapGroup_NoStop(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()

	b := newFakeProcess("b")
	b.autoReady = true

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g": {Swap: false, Exclusive: false, Members: []string{"a", "b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": b})

	w := httptest.NewRecorder()
	g.ServeHTTP(w, newRequest("b"))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := a.stopCalls.Load(); got != 0 {
		t.Errorf("a.stopCalls=%d want 0 (swap=false should not stop siblings)", got)
	}
	if got := b.runCalls.Load(); got != 1 {
		t.Errorf("b.runCalls=%d want 1", got)
	}
}

func TestGroup_CrossGroupExclusive(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()
	go a.Run(0)

	b := newFakeProcess("b")
	b.autoReady = true

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g1": {Swap: true, Exclusive: true, Members: []string{"a"}},
			"g2": {Swap: true, Exclusive: true, Members: []string{"b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": b})

	w := httptest.NewRecorder()
	g.ServeHTTP(w, newRequest("b"))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := a.stopCalls.Load(); got != 1 {
		t.Errorf("a.stopCalls=%d want 1 (cross-group exclusive must stop)", got)
	}
}

// TestGroup_CrossGroupNonExclusiveParallel verifies that two requests for
// models in distinct non-exclusive groups load in parallel rather than
// serializing through the router's run loop.
func TestGroup_CrossGroupNonExclusiveParallel(t *testing.T) {
	a := newFakeProcess("a")
	pb := newFakeProcess("b")

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g1": {Swap: true, Exclusive: false, Members: []string{"a"}},
			"g2": {Swap: true, Exclusive: false, Members: []string{"b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": pb})

	w1 := httptest.NewRecorder()
	done1 := make(chan struct{})
	go func() {
		g.ServeHTTP(w1, newRequest("a"))
		close(done1)
	}()
	waitProcessed(t, g.testProcessed, 1)

	w2 := httptest.NewRecorder()
	done2 := make(chan struct{})
	go func() {
		g.ServeHTTP(w2, newRequest("b"))
		close(done2)
	}()
	waitProcessed(t, g.testProcessed, 1)

	// Both groups load concurrently — both must reach Run() before either is
	// marked ready. If the router still serialised, only one would proceed.
	<-a.runStarted
	<-pb.runStarted

	a.markReady()
	pb.markReady()

	for i, ch := range []chan struct{}{done1, done2} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("request %d did not complete", i)
		}
	}
	if got := a.stopCalls.Load(); got != 0 {
		t.Errorf("a.stopCalls=%d want 0 (parallel groups don't evict each other)", got)
	}
	if got := pb.stopCalls.Load(); got != 0 {
		t.Errorf("b.stopCalls=%d want 0 (parallel groups don't evict each other)", got)
	}
}

// TestGroup_SameGroupSwapSerialises verifies that two same-group requests
// (Swap=true) serialise even when both arrive while neither has reached
// StateStarting yet — the in-flight swap target the scheduler folds into the
// running set closes that race.
func TestGroup_SameGroupSwapSerialises(t *testing.T) {
	a := newFakeProcess("a")
	pb := newFakeProcess("b")

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g": {Swap: true, Exclusive: false, Members: []string{"a", "b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": pb})

	w1 := httptest.NewRecorder()
	done1 := make(chan struct{})
	go func() {
		g.ServeHTTP(w1, newRequest("a"))
		close(done1)
	}()
	waitProcessed(t, g.testProcessed, 1)

	// Request B arrives before A transitions to StateStarting in the process
	// state machine. Without folding the in-flight swap target into the running
	// set, the swapper would not see A as running, and B would start in
	// parallel, violating Swap=true.
	w2 := httptest.NewRecorder()
	done2 := make(chan struct{})
	go func() {
		g.ServeHTTP(w2, newRequest("b"))
		close(done2)
	}()
	waitProcessed(t, g.testProcessed, 1)

	if got := pb.runCalls.Load(); got != 0 {
		t.Errorf("b started in parallel: runCalls=%d want 0", got)
	}

	<-a.runStarted
	a.markReady()
	waitProcessed(t, g.testProcessed, 1) // swapDone(a) → b promoted
	<-pb.runStarted
	pb.markReady()

	for i, ch := range []chan struct{}{done1, done2} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("request %d did not complete", i)
		}
	}
	if got := a.stopCalls.Load(); got != 1 {
		t.Errorf("a.stopCalls=%d want 1 (b's swap must stop a)", got)
	}
}

// TestGroup_PersistentNotEvicted verifies that a group with persistent=true
// is never evicted when another exclusive group starts loading. The running
// model in the persistent group stays alive alongside the new one.
func TestGroup_PersistentNotEvicted(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()
	go a.Run(0)

	b := newFakeProcess("b")
	b.autoReady = true

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"persist": {Swap: true, Exclusive: false, Persistent: true, Members: []string{"a"}},
			"other":   {Swap: true, Exclusive: true, Members: []string{"b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": b})

	w := httptest.NewRecorder()
	g.ServeHTTP(w, newRequest("b"))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := a.stopCalls.Load(); got != 0 {
		t.Errorf("a.stopCalls=%d want 0 (persistent group must not be evicted)", got)
	}
	if a.State() != process.StateStarting && a.State() != process.StateReady {
		t.Errorf("a state=%s want still running", a.State())
	}
	if got := b.runCalls.Load(); got != 1 {
		t.Errorf("b.runCalls=%d want 1", got)
	}
}

// TestGroup_NonExclusiveDoesNotUnloadExclusive pins a backwards-compatible
// gotcha from the original ProcessGroup: when a model in a non-exclusive group
// is loaded, any running exclusive group keeps running. The two coexist.
func TestGroup_NonExclusiveDoesNotUnloadExclusive(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()
	go a.Run(0)

	b := newFakeProcess("b")
	b.autoReady = true

	conf := config.Config{
		HealthCheckTimeout: 5,
		Routing: groupRouting(map[string]config.GroupConfig{
			"g1": {Swap: true, Exclusive: true, Members: []string{"a"}},
			"g2": {Swap: true, Exclusive: false, Members: []string{"b"}},
		}),
	}
	g := newTestGroup(t, conf, map[string]process.Process{"a": a, "b": b})

	w := httptest.NewRecorder()
	g.ServeHTTP(w, newRequest("b"))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	if got := a.stopCalls.Load(); got != 0 {
		t.Errorf("a.stopCalls=%d want 0 (non-exclusive target must not unload exclusive group)", got)
	}
	if a.State() != process.StateStarting && a.State() != process.StateReady {
		t.Errorf("a state=%s want still running", a.State())
	}
	if got := b.runCalls.Load(); got != 1 {
		t.Errorf("b.runCalls=%d want 1", got)
	}
}

// compatibleConfig is chat beside capabilities, plus a third exclusive group and
// an ungrouped model. The compatible lists of chat and capabilities are given.
func compatibleConfig(t *testing.T, chat, capabilities string) config.Config {
	t.Helper()
	conf, err := config.LoadConfigFromReader(strings.NewReader(fmt.Sprintf(`
models:
  gemma: {cmd: "x ${PORT}"}
  video: {cmd: "x ${PORT}"}
  image: {cmd: "x ${PORT}"}
  music: {cmd: "x ${PORT}"}
  third: {cmd: "x ${PORT}"}
  big: {cmd: "x ${PORT}"}
  always: {cmd: "x ${PORT}"}
routing:
  router:
    use: group
    settings:
      groups:
        chat: {swap: false, exclusive: true, compatible: [%s], members: [gemma]}
        capabilities: {swap: true, exclusive: true, compatible: [%s], members: [video, image, music]}
        third: {members: [third]}
        forever: {persistent: true, exclusive: false, members: [always]}
`, chat, capabilities)))
	if err != nil {
		t.Fatalf("LoadConfigFromReader: %v", err)
	}
	return conf
}

func TestGroup_EvictionForCompatible(t *testing.T) {
	tests := []struct {
		name    string
		target  string
		running []string
		want    []string
	}{
		{"chat stays for video", "video", []string{"gemma"}, nil},
		{"capabilities stay for chat", "gemma", []string{"video"}, nil},
		{"only the sibling is evicted", "image", []string{"gemma", "video"}, []string{"video"}},
		{"ungrouped evicts both", "big", []string{"gemma", "video"}, []string{"gemma", "video"}},
		{"chat evicts ungrouped", "gemma", []string{"big", "video"}, []string{"big"}},
		{"capability evicts ungrouped", "music", []string{"big", "gemma"}, []string{"big"}},
		{"chat evicts third group", "gemma", []string{"third"}, []string{"third"}},
		{"capability evicts third group", "video", []string{"gemma", "third"}, []string{"third"}},
		{"third group evicts both", "third", []string{"gemma", "video"}, []string{"gemma", "video"}},
		{"persistent stays", "video", []string{"always", "gemma"}, nil},
		{"persistent stays for ungrouped", "big", []string{"always", "gemma"}, []string{"gemma"}},
	}
	for lists, conf := range map[string]config.Config{
		"both list":              compatibleConfig(t, "capabilities", "chat"),
		"only chat lists":        compatibleConfig(t, "capabilities", ""),
		"only capabilities list": compatibleConfig(t, "", "chat"),
	} {
		modelToGroup := make(map[string]string)
		for gid, gcfg := range conf.Routing.Router.Settings.Groups {
			for _, mid := range gcfg.Members {
				modelToGroup[mid] = gid
			}
		}
		swapper := &groupSwapper{config: conf, modelToGroup: modelToGroup}
		for _, tt := range tests {
			t.Run(lists+"/"+tt.name, func(t *testing.T) {
				got := swapper.EvictionFor(tt.target, tt.running, nil)
				if !slices.Equal(got, tt.want) {
					t.Errorf("EvictionFor(%s, %v) = %v, want %v", tt.target, tt.running, got, tt.want)
				}
			})
		}
	}
}

// A compatible model is left out of the eviction list, so its requests do not
// delay a swap. A busy model that is in the list still does.
func TestGroup_CompatibleInFlight(t *testing.T) {
	tests := []struct {
		name     string
		busy     string
		target   string
		deferred bool
	}{
		{"busy compatible model", "gemma", "image", false},
		{"busy sibling", "video", "image", true},
		{"busy compatible model and ungrouped target", "gemma", "big", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakes := map[string]*fakeProcess{}
			processes := map[string]process.Process{}
			for _, id := range []string{"gemma", "video", "image", "big"} {
				fakes[id] = newFakeProcess(id)
				fakes[id].autoReady = true
				processes[id] = fakes[id]
			}
			g := newTestGroup(t, compatibleConfig(t, "capabilities", "chat"), processes)
			serve := func(model string) <-chan struct{} {
				done := make(chan struct{})
				go func() {
					defer close(done)
					w := httptest.NewRecorder()
					g.ServeHTTP(w, newRequest(model))
					if w.Code != http.StatusOK {
						t.Errorf("%s: status=%d body=%q", model, w.Code, w.Body.String())
					}
				}()
				return done
			}
			for _, id := range []string{"gemma", "video"} {
				if id != tt.busy {
					waitSignal(t, serve(id), id)
				}
			}
			busy := fakes[tt.busy]
			busy.serveBlock = make(chan struct{})
			held := serve(tt.busy)
			waitSignal(t, busy.serveStarted, "busy request")
			for len(g.testProcessed) > 0 {
				<-g.testProcessed
			}

			target := serve(tt.target)
			if tt.deferred {
				waitProcessed(t, g.testProcessed, 1)
				if got := fakes[tt.target].runCalls.Load(); got != 0 {
					t.Errorf("%s started while %s was busy", tt.target, tt.busy)
				}
				close(busy.serveBlock)
				waitSignal(t, target, tt.target)
			} else {
				waitSignal(t, target, tt.target)
				close(busy.serveBlock)
			}
			waitSignal(t, held, "held request")
			if busy.stoppedWhileServing.Load() {
				t.Errorf("%s was stopped while serving", tt.busy)
			}
		})
	}
}
