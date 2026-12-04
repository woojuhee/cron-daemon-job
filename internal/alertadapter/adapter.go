package alertadapter

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

const (
	group   = "crondaemonjob.io"
	version = "v1alpha1"

	labelJobRef      = "crondaemonjob.io/job-ref"
	labelTriggerType = "crondaemonjob.io/trigger"

	alertJobLabel       = "cdj_job"
	alertNodeLabel      = "cdj_target_node"
	alertNodesLabel     = "cdj_target_nodes"
	alertNamespaceLabel = "cdj_namespace"
)

type Adapter struct {
	K                *kube.Client
	DefaultNamespace string
	Token            string
}

type webhook struct {
	Version     string            `json:"version"`
	Status      string            `json:"status"`
	Receiver    string            `json:"receiver"`
	GroupKey    string            `json:"groupKey"`
	GroupLabels map[string]string `json:"groupLabels"`
	Alerts      []alert           `json:"alerts"`
}

type alert struct {
	Status      string            `json:"status"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    string            `json:"startsAt"`
	EndsAt      string            `json:"endsAt"`
	Fingerprint string            `json:"fingerprint"`
}

type result struct {
	Accepted int      `json:"accepted"`
	Ignored  int      `json:"ignored"`
	Runs     []string `json:"runs,omitempty"`
	Errors   []string `json:"errors,omitempty"`
}

func Run(ctx context.Context) error {
	k, err := kube.InCluster()
	if err != nil {
		return err
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	ns := os.Getenv("DEFAULT_NAMESPACE")
	if ns == "" {
		ns = kube.Namespace()
	}
	a := &Adapter{K: k, DefaultNamespace: ns, Token: os.Getenv("WEBHOOK_TOKEN")}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/alerts", a.handleAlerts)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Printf("alert adapter started addr=%s default-namespace=%s", addr, ns)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (a *Adapter) handleAlerts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if a.Token != "" {
		if r.Header.Get("Authorization") != "Bearer "+a.Token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	var p webhook
	if err := json.Unmarshal(body, &p); err != nil {
		http.Error(w, "invalid alertmanager webhook JSON", http.StatusBadRequest)
		return
	}

	res := result{}
	for _, al := range p.Alerts {
		if p.Status == "resolved" || al.Status == "resolved" {
			res.Ignored++
			continue
		}
		jobRef := strings.TrimSpace(al.Labels[alertJobLabel])
		if jobRef == "" {
			res.Ignored++
			continue
		}
		ns := strings.TrimSpace(al.Labels[alertNamespaceLabel])
		if ns == "" {
			ns = a.DefaultNamespace
		}
		nodes := targetNodes(al.Labels)
		fp := strings.TrimSpace(al.Fingerprint)
		if fp == "" {
			fp = digest(strings.Join([]string{jobRef, al.StartsAt, canonicalLabels(al.Labels)}, "|"))[:16]
		}
		alertName := al.Labels["alertname"]
		if alertName == "" {
			alertName = "alert"
		}
		runName := safeName(jobRef + "-alert-" + fp + "-" + digest(al.StartsAt)[:8])
		if err := a.createRun(ns, runName, jobRef, alertName, fp, al.StartsAt, nodes); err != nil {
			res.Errors = append(res.Errors, err.Error())
			continue
		}
		res.Accepted++
		res.Runs = append(res.Runs, ns+"/"+runName)
	}
	status := http.StatusAccepted
	if len(res.Errors) > 0 && res.Accepted == 0 {
		status = http.StatusBadGateway
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(res)
}

func targetNodes(labels map[string]string) []string {
	seen := map[string]bool{}
	out := []string{}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	add(labels[alertNodeLabel])
	for _, n := range strings.Split(labels[alertNodesLabel], ",") {
		add(n)
	}
	sort.Strings(out)
	return out
}

func (a *Adapter) createRun(ns, name, jobRef, reason, fingerprint, firedAt string, nodes []string) error {
	labels := map[string]any{labelJobRef: safeName(jobRef), labelTriggerType: "alertmanager"}
	body := map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       "CronDaemonRun",
		"metadata":   map[string]any{"name": name, "namespace": ns, "labels": labels},
		"spec": map[string]any{
			"jobRef": jobRef,
			"trigger": map[string]any{
				"type": "Alertmanager", "source": "alertmanager", "reason": reason,
				"fingerprint": fingerprint, "firedAt": firedAt,
			},
		},
	}
	if len(nodes) > 0 {
		body["spec"].(map[string]any)["targets"] = map[string]any{"nodes": nodes}
	}
	code, _, err := a.K.Do(http.MethodPost, fmt.Sprintf("/apis/%s/%s/namespaces/%s/crondaemonruns", group, version, ns), body, nil)
	if err != nil && code == http.StatusConflict {
		return nil // Alertmanager retries the same notification: deterministic run name makes it idempotent.
	}
	return err
}

func canonicalLabels(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ",")
}

func digest(s string) string {
	h := sha1.Sum([]byte(s))
	return hex.EncodeToString(h[:])
}

func safeName(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	x := strings.Trim(b.String(), "-")
	if x == "" {
		x = "alert-run"
	}
	if len(x) <= 63 {
		return x
	}
	return strings.Trim(x[:54], "-") + "-" + digest(x)[:8]
}
