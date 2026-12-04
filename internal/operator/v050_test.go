package operator

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

func TestPruneKeepsNewestFinishedRuns(t *testing.T) {
	var mu sync.Mutex
	deleted := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		mu.Lock()
		deleted = append(deleted, r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:])
		mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}

	limit := int64(2)
	def := CronDaemonJob{Metadata: Metadata{Name: "daily", Namespace: "test"}}
	def.Spec.RunHistoryLimit = &limit
	mk := func(name, ref, ts, phase string) CronDaemonRun {
		run := CronDaemonRun{Metadata: Metadata{Name: name, Namespace: "test", CreationTimestamp: ts}}
		run.Spec.JobRef = ref
		run.Status = map[string]any{"phase": phase}
		return run
	}
	runs := []CronDaemonRun{
		mk("d1", "daily", "2026-12-01T00:00:00Z", "Completed"),
		mk("d2", "daily", "2026-12-02T00:00:00Z", "Failed"),
		mk("d3", "daily", "2026-12-03T00:00:00Z", "Completed"),
		mk("d4", "daily", "2026-12-04T00:00:00Z", "Completed"),
		mk("live", "daily", "2026-11-01T00:00:00Z", "Running"),
		mk("other", "weekly", "2026-11-01T00:00:00Z", "Completed"),
	}
	r.pruneRuns([]CronDaemonJob{def}, runs)
	if got := strings.Join(deleted, ","); got != "d2,d1" {
		t.Fatalf("deleted %q, want d2,d1", got)
	}

	deleted = nil
	zero := int64(0)
	def.Spec.RunHistoryLimit = &zero
	r.pruneRuns([]CronDaemonJob{def}, runs)
	if len(deleted) != 0 {
		t.Fatalf("limit 0 must keep every run, deleted %v", deleted)
	}
}

func TestDueTimeLooksBackWithinDeadline(t *testing.T) {
	kst := time.FixedZone("KST", 9*3600)
	spec := Spec{Schedule: "0 6 * * *", TimeZone: "Asia/Seoul"}
	deadline := int64(600)
	spec.StartingDeadlineSeconds = &deadline
	want := time.Date(2026, 12, 5, 6, 0, 0, 0, kst)
	for _, tc := range []struct {
		now time.Time
		due bool
	}{
		{time.Date(2026, 12, 5, 5, 59, 59, 0, kst), false},
		{time.Date(2026, 12, 5, 6, 0, 1, 0, kst), true},
		{time.Date(2026, 12, 5, 6, 10, 30, 0, kst), true},
		{time.Date(2026, 12, 5, 6, 11, 0, 0, kst), false},
	} {
		got := dueTime(spec, tc.now)
		if tc.due != !got.IsZero() || (tc.due && !got.Equal(want)) {
			t.Errorf("dueTime(%s) = %s, due=%v", tc.now.Format(time.RFC3339), got, tc.due)
		}
	}
	if !dueTime(Spec{Schedule: "not a cron"}, time.Now()).IsZero() {
		t.Error("invalid schedule must not be due")
	}
}

func TestWatchLoopNotifiesOnChangeNotOnBookmark(t *testing.T) {
	var mu sync.Mutex
	watchRVs := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("watch") != "true" {
			_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"100"},"items":[]}`))
			return
		}
		mu.Lock()
		watchRVs = append(watchRVs, q.Get("resourceVersion"))
		n := len(watchRVs)
		mu.Unlock()
		fl := w.(http.Flusher)
		if n == 1 {
			fmt.Fprintln(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"105"}}}`)
			fmt.Fprintln(w, `{"type":"MODIFIED","object":{"metadata":{"resourceVersion":"110"}}}`)
			fl.Flush()
			return // server-side timeout: stream closes cleanly
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	r := &Runner{K: &kube.Client{BaseURL: srv.URL, Token: "x", HTTP: srv.Client()}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notified := make(chan struct{}, 10)
	go r.watchLoop(ctx, watchTarget{"runs", "/apis/x/v1/crondaemonruns"}, func() { notified <- struct{}{} })

	select {
	case <-notified:
	case <-time.After(3 * time.Second):
		t.Fatal("expected a notification for the MODIFIED event")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n := len(watchRVs)
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(watchRVs) < 2 || watchRVs[0] != "100" || watchRVs[1] != "110" {
		t.Fatalf("watch resourceVersions = %v, want [100 110 ...]", watchRVs)
	}
	if len(notified) != 0 {
		t.Fatalf("bookmark or reconnect must not notify, extra=%d", len(notified))
	}
}
