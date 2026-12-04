package operator

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

type probeFake struct {
	t          *testing.T
	jobs       string // JSON items of the probe job list
	message    string
	runs       string // JSON items of the run list
	createdJob map[string]any
	createdRun map[string]any
	status     map[string]any
}

func (f *probeFake) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/jobs"):
			if !strings.Contains(r.URL.Query().Get("labelSelector"), "crondaemonjob.io/role=probe") {
				f.t.Fatalf("unexpected job selector %q", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{"items":[` + f.jobs + `]}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			m, _ := json.Marshal(f.message)
			_, _ = w.Write([]byte(`{"items":[{"status":{"phase":"Succeeded","containerStatuses":[{"state":{"terminated":{"exitCode":0,"message":` + string(m) + `}}}]}}]}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/crondaemonruns"):
			_, _ = w.Write([]byte(`{"items":[` + f.runs + `]}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/jobs"):
			_ = json.Unmarshal(body, &f.createdJob)
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/crondaemonruns"):
			_ = json.Unmarshal(body, &f.createdRun)
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			_ = json.Unmarshal(body, &f.status)
			_, _ = w.Write([]byte(`{}`))
		default:
			f.t.Fatalf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
}

func probeDef() *CronDaemonJob {
	def := &CronDaemonJob{Metadata: Metadata{Name: "daily-report", Namespace: "test", UID: "def-uid", Generation: 1}}
	def.Spec.Schedule = "0 6 * * *"
	def.Spec.TimeZone = "Asia/Seoul"
	def.Spec.JobTemplate = JobTemplate{Spec: minimalJobSpec("busybox:1.36")}
	def.Spec.Probes = []ProbeSpec{{Name: "request", Schedule: "30 * * * *", JobTemplate: JobTemplate{Spec: minimalJobSpec("busybox:1.36")}}}
	return def
}

func probeRunner(srv *httptest.Server, now time.Time) *Runner {
	return &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}, Now: func() time.Time { return now }}
}

var kst = time.FixedZone("KST", 9*3600)

func TestProbeJobCreatedWhenDue(t *testing.T) {
	f := &probeFake{t: t}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 30, 5, 0, kst))
	if err := r.reconcileProbes(probeDef()); err != nil {
		t.Fatal(err)
	}
	if f.createdJob == nil {
		t.Fatal("expected probe job")
	}
	meta := f.createdJob["metadata"].(map[string]any)
	if meta["name"] != "daily-report-probe-request-20261204-2230" {
		t.Fatalf("job name = %v", meta["name"])
	}
	spec := f.createdJob["spec"].(map[string]any)
	if spec["ttlSecondsAfterFinished"] != float64(3600) || spec["backoffLimit"] != float64(0) {
		t.Fatalf("defaults not applied: %v", spec)
	}
	env, _ := json.Marshal(spec["template"])
	for _, want := range []string{`"CDJ_ROLE","value":"probe"`, `"CDJ_PROBE_NAME","value":"request"`} {
		if !strings.Contains(string(env), want) {
			t.Fatalf("missing %s in %s", want, env)
		}
	}
	if f.createdRun != nil {
		t.Fatal("no run expected before the probe finished")
	}
}

func TestProbeNotDueCreatesNothing(t *testing.T) {
	f := &probeFake{t: t}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 45, 0, 0, kst))
	if err := r.reconcileProbes(probeDef()); err != nil {
		t.Fatal(err)
	}
	if f.createdJob != nil || f.createdRun != nil || f.status != nil {
		t.Fatal("nothing should happen outside the schedule")
	}
}

func TestProbeHandledJobIsNotRecreatedAfterTTL(t *testing.T) {
	f := &probeFake{t: t}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 31, 0, 0, kst))
	def := probeDef()
	def.Status = map[string]any{"probes": map[string]any{"request": map[string]any{"lastJob": "daily-report-probe-request-20261204-2230"}}}
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdJob != nil {
		t.Fatal("handled probe must not be created again")
	}
}

const doneProbe = `{"metadata":{"name":"daily-report-probe-request-20261204-2230"},"status":{"succeeded":1}}`

func TestProbeMessageCreatesRun(t *testing.T) {
	f := &probeFake{t: t, jobs: doneProbe, message: "check-iodd\nabc123\n"}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 45, 0, 0, kst))
	def := probeDef()
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun == nil {
		t.Fatal("expected run")
	}
	if n := f.createdRun["metadata"].(map[string]any)["name"]; n != "daily-report-probe-request-20261204-2230" {
		t.Fatalf("run name = %v", n)
	}
	tr := f.createdRun["spec"].(map[string]any)["trigger"].(map[string]any)
	if tr["type"] != "Probe" || tr["source"] != "request" || tr["reason"] != "check-iodd" || tr["fingerprint"] != "abc123" {
		t.Fatalf("trigger = %v", tr)
	}
	st := probeStatus(def, "request")
	if st["lastResult"] != probeFired || st["lastJob"] != "daily-report-probe-request-20261204-2230" {
		t.Fatalf("status = %v", st)
	}
	// Second pass: nothing new.
	f.createdRun = nil
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun != nil {
		t.Fatal("probe must fire once")
	}
}

func TestProbeEmptyMessageDoesNotFire(t *testing.T) {
	f := &probeFake{t: t, jobs: doneProbe, message: " \n"}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 45, 0, 0, kst))
	def := probeDef()
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun != nil {
		t.Fatal("no run expected")
	}
	if probeStatus(def, "request")["lastResult"] != probeNotFired {
		t.Fatalf("status = %v", def.Status)
	}
}

func TestProbeFailedJobDoesNotFire(t *testing.T) {
	f := &probeFake{t: t, jobs: `{"metadata":{"name":"daily-report-probe-request-20261204-2230"},"status":{"failed":1}}`, message: "x"}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 45, 0, 0, kst))
	def := probeDef()
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun != nil || probeStatus(def, "request")["lastResult"] != probeFailed {
		t.Fatalf("run=%v status=%v", f.createdRun, def.Status)
	}
}

func TestProbeWaitsForActiveRun(t *testing.T) {
	f := &probeFake{t: t, jobs: doneProbe, message: "again",
		runs: `{"metadata":{"name":"daily-report-20261204-2200","namespace":"test"},"spec":{"jobRef":"daily-report"},"status":{"phase":"Running"}}`}
	srv := f.server()
	defer srv.Close()
	r := probeRunner(srv, time.Date(2026, 12, 4, 22, 45, 0, 0, kst))
	def := probeDef()
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun != nil || f.status != nil {
		t.Fatal("probe result must be held while a run is active")
	}
	f.runs = `{"metadata":{"name":"daily-report-20261204-2200","namespace":"test"},"spec":{"jobRef":"daily-report"},"status":{"phase":"Completed"}}`
	if err := r.reconcileProbes(def); err != nil {
		t.Fatal(err)
	}
	if f.createdRun == nil {
		t.Fatal("expected run once the active run finished")
	}
}

func TestValidateProbes(t *testing.T) {
	def := probeDef()
	if err := validateProbes(def.Metadata.Name, def.Spec); err != nil {
		t.Fatal(err)
	}
	bad := []ProbeSpec{
		{Name: "Bad_Name", Schedule: "* * * * *", JobTemplate: def.Spec.JobTemplate},
		{Name: "x", Schedule: "nope", JobTemplate: def.Spec.JobTemplate},
		{Name: "x", Schedule: "* * * * *"},
		{Name: strings.Repeat("x", 40), Schedule: "* * * * *", JobTemplate: def.Spec.JobTemplate},
	}
	for _, p := range bad {
		s := def.Spec
		s.Probes = []ProbeSpec{p}
		if validateProbes(def.Metadata.Name, s) == nil {
			t.Fatalf("expected error for %+v", p.Name)
		}
	}
	s := def.Spec
	s.Probes = append(s.Probes, s.Probes[0])
	if validateProbes(def.Metadata.Name, s) == nil {
		t.Fatal("expected duplicate name error")
	}
}
