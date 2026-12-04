package alertadapter

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

func TestFiringAlertCreatesRun(t *testing.T) {
	var created map[string]any
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/apis/crondaemonjob.io/v1alpha1/namespaces/ops/crondaemonruns" {
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&created); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer api.Close()

	a := &Adapter{K: &kube.Client{BaseURL: api.URL, Token: "x", HTTP: api.Client()}, DefaultNamespace: "ops"}
	body := `{"version":"4","status":"firing","alerts":[{"status":"firing","startsAt":"2026-09-10T03:00:00Z","fingerprint":"abc123","labels":{"alertname":"NodeMemoryPressure","cdj_job":"node-memory-diagnosis","cdj_target_node":"worker-03"}}]}`
	req := httptest.NewRequest(http.MethodPost, "/alerts", strings.NewReader(body))
	rr := httptest.NewRecorder()
	a.handleAlerts(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	spec := created["spec"].(map[string]any)
	if spec["jobRef"] != "node-memory-diagnosis" {
		t.Fatalf("jobRef=%v", spec["jobRef"])
	}
	targets := spec["targets"].(map[string]any)["nodes"].([]any)
	if len(targets) != 1 || targets[0] != "worker-03" {
		t.Fatalf("targets=%#v", targets)
	}
}

func TestResolvedAlertIgnored(t *testing.T) {
	a := &Adapter{DefaultNamespace: "ops"}
	body := `{"version":"4","status":"resolved","alerts":[{"status":"resolved","labels":{"cdj_job":"x"}}]}`
	req := httptest.NewRequest(http.MethodPost, "/alerts", strings.NewReader(body))
	rr := httptest.NewRecorder()
	a.handleAlerts(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status=%d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), `"ignored":1`) {
		t.Fatalf("body=%s", rr.Body.String())
	}
}
