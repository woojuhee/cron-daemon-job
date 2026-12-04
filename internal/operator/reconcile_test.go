package operator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

func TestScheduleCreatesCronDaemonRunNotJobs(t *testing.T) {
	createdRun := false
	createdJob := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/crondaemonruns"):
			_, _ = w.Write([]byte(`{"items":[]}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/crondaemonruns"):
			createdRun = true
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/jobs"):
			createdJob = true
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer srv.Close()

	now := time.Date(2026, 9, 10, 3, 0, 0, 0, time.FixedZone("KST", 9*3600))
	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}, Now: func() time.Time { return now }}
	def := &CronDaemonJob{Metadata: Metadata{Name: "daily", Namespace: "test", UID: "def-uid", Generation: 1}}
	def.Spec.Schedule = "0 3 * * *"
	def.Spec.TimeZone = "Asia/Seoul"
	def.Spec.JobTemplate = JobTemplate{Spec: minimalJobSpec("busybox:1.36")}
	if err := r.reconcileDefinition(def); err != nil {
		t.Fatal(err)
	}
	if !createdRun {
		t.Fatal("expected scheduled CronDaemonRun")
	}
	if createdJob {
		t.Fatal("definition reconcile must not create worker jobs directly")
	}
}

func TestRunCreatesOneWorkerPerReadyNode(t *testing.T) {
	createdNodes := map[string]bool{}
	patched := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/crondaemonjobs/daily-report"):
			_, _ = w.Write([]byte(`{"apiVersion":"crondaemonjob.io/v1alpha1","kind":"CronDaemonJob","metadata":{"name":"daily-report","namespace":"test"},"spec":{"schedule":"0 3 * * *","jobTemplate":{"spec":{"template":{"spec":{"containers":[{"name":"worker","image":"busybox:1.36"}]}}}}}}`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/batch/v1/namespaces/test/jobs"):
			_, _ = w.Write([]byte(`{"items":[]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_, _ = w.Write([]byte(`{"items":[
                {"metadata":{"name":"node-a"},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
                {"metadata":{"name":"node-b"},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
                {"metadata":{"name":"node-c"},"status":{"conditions":[{"type":"Ready","status":"False"}]}}
            ]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/apis/batch/v1/namespaces/test/jobs":
			var job map[string]any
			if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
				t.Fatal(err)
			}
			spec := job["spec"].(map[string]any)
			tmpl := spec["template"].(map[string]any)
			pod := tmpl["spec"].(map[string]any)
			createdNodes[pod["nodeName"].(string)] = true
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			patched = true
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer srv.Close()

	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}
	run := &CronDaemonRun{Metadata: Metadata{Name: "daily-report-manual-1", Namespace: "test", UID: "run-uid", Generation: 1}, Spec: RunSpec{JobRef: "daily-report", Trigger: RunTrigger{Type: "Manual"}}}
	if err := r.reconcileRun(run); err != nil {
		t.Fatal(err)
	}
	if len(createdNodes) != 2 || !createdNodes["node-a"] || !createdNodes["node-b"] {
		t.Fatalf("unexpected created nodes: %#v", createdNodes)
	}
	if !patched {
		t.Fatal("expected run status patch")
	}
}

func TestExplicitTargetNarrowsDefinitionSelector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes" {
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"gpu-1"},"status":{"conditions":[{"type":"Ready","status":"True"}]}},{"metadata":{"name":"gpu-2"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`))
			return
		}
		t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
	}))
	defer srv.Close()
	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}
	def := &CronDaemonJob{Spec: Spec{OnlyReady: boolPtr(true)}}
	run := &CronDaemonRun{Spec: RunSpec{Targets: &RunTargets{Nodes: []string{"gpu-2", "missing"}}}}
	nodes, unmatched, err := r.targetNodesForRun(def, run)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Metadata.Name != "gpu-2" {
		t.Fatalf("nodes=%#v", nodes)
	}
	if len(unmatched) != 1 || unmatched[0] != "missing" {
		t.Fatalf("unmatched=%#v", unmatched)
	}
}

func TestCooldownSkipsNewerSameFingerprintRun(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/crondaemonruns") {
			_, _ = w.Write([]byte(`{"items":[
                {"metadata":{"name":"old","namespace":"test","creationTimestamp":"2026-09-10T00:00:00Z"},"spec":{"jobRef":"diag","trigger":{"fingerprint":"abc"}}},
                {"metadata":{"name":"new","namespace":"test","creationTimestamp":"2026-09-10T00:10:00Z"},"spec":{"jobRef":"diag","trigger":{"fingerprint":"abc"}}}
            ]}`))
			return
		}
		t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
	}))
	defer srv.Close()
	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}
	def := &CronDaemonJob{Spec: Spec{TriggerPolicy: &TriggerPolicy{CooldownSeconds: 1800}}}
	cur := &CronDaemonRun{Metadata: Metadata{Name: "new", Namespace: "test", CreationTimestamp: "2026-09-10T00:10:00Z"}, Spec: RunSpec{JobRef: "diag", Trigger: RunTrigger{Fingerprint: "abc"}}}
	skipped, prev, err := r.cooldownMatch(def, cur)
	if err != nil {
		t.Fatal(err)
	}
	if !skipped || prev != "old" {
		t.Fatalf("skipped=%v prev=%s", skipped, prev)
	}
}

func TestCompletionAllFinishedRunsAfterWorkerFailure(t *testing.T) {
	createdCompletion := false
	patchedPhase := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/batch/v1/namespaces/test/jobs"):
			selector := r.URL.Query().Get("labelSelector")
			if strings.Contains(selector, "role=worker") {
				_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"w1"},"status":{"succeeded":1}},{"metadata":{"name":"w2"},"status":{"failed":1}}]}`))
			} else if strings.Contains(selector, "role=completion") {
				_, _ = w.Write([]byte(`{"items":[]}`))
			} else {
				_, _ = w.Write([]byte(`{"items":[]}`))
			}
		case r.Method == http.MethodPost && r.URL.Path == "/apis/batch/v1/namespaces/test/jobs":
			createdCompletion = true
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			patchedPhase = body["status"].(map[string]any)["phase"].(string)
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer srv.Close()

	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}, Namespace: "test"}
	def := &CronDaemonJob{Metadata: Metadata{Name: "daily-report", Namespace: "test"}}
	def.Spec.JobTemplate = JobTemplate{Spec: minimalJobSpec("busybox:1.36")}
	def.Spec.CompletionTemplate = &CompletionTemplate{Policy: "AllFinished", Spec: minimalJobSpec("busybox:1.36")}
	run := &CronDaemonRun{Metadata: Metadata{Name: "run-1", Namespace: "test", UID: "uid-run"}}
	if err := r.progressRun(def, run, "run-1", []string{"node-a", "node-b"}, nil); err != nil {
		t.Fatal(err)
	}
	if !createdCompletion {
		t.Fatal("completion job was not created")
	}
	if patchedPhase != "Completing" {
		t.Fatalf("phase=%s", patchedPhase)
	}
}

func boolPtr(v bool) *bool { return &v }

func TestResolvedTargetsAreFrozenFromRunStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("node API should not be queried after resolvedNodes is frozen: %s %s", r.Method, r.URL.Path)
	}))
	defer srv.Close()
	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}
	def := &CronDaemonJob{}
	run := &CronDaemonRun{Status: map[string]any{"resolvedNodes": []any{"node-a", "node-b"}, "unmatchedTargets": []any{"node-x"}}}
	nodes, unmatched, err := r.targetNodesForRun(def, run)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0].Metadata.Name != "node-a" || nodes[1].Metadata.Name != "node-b" {
		t.Fatalf("nodes=%#v", nodes)
	}
	if len(unmatched) != 1 || unmatched[0] != "node-x" {
		t.Fatalf("unmatched=%#v", unmatched)
	}
}
