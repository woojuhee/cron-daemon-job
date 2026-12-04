package operator

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

const group = "crondaemonjob.io"
const version = "v1alpha1"
const jobPlural = "crondaemonjobs"
const runPlural = "crondaemonruns"

const (
	labelName        = "crondaemonjob.io/name"
	labelRunID       = "crondaemonjob.io/run-id"
	labelRole        = "crondaemonjob.io/role"
	labelNode        = "crondaemonjob.io/node"
	labelJobRef      = "crondaemonjob.io/job-ref"
	labelTriggerType = "crondaemonjob.io/trigger"

	roleWorker     = "worker"
	roleCompletion = "completion"
)

type Runner struct {
	K         *kube.Client
	Namespace string
	Poll      time.Duration
	Now       func() time.Time

	// defs is the definition list from the last full reconcile. The minute
	// tick evaluates schedules against it without calling the API.
	defs []CronDaemonJob
	// fired remembers the last scheduled run name handled per definition.
	fired map[string]string
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func envDuration(name string, def time.Duration) time.Duration {
	if s := os.Getenv(name); s != "" {
		if d, e := time.ParseDuration(s); e == nil && d > 0 {
			return d
		}
		log.Printf("ignoring invalid %s=%q", name, s)
	}
	return def
}

func Run(ctx context.Context) error {
	k, err := kube.InCluster()
	if err != nil {
		return err
	}
	watchNS := os.Getenv("WATCH_NAMESPACE")
	scope := "all-namespaces"
	if watchNS != "" {
		scope = "namespace=" + watchNS
	}
	r := &Runner{K: k, Namespace: watchNS, Poll: envDuration("POLL_INTERVAL", 20*time.Second)}

	// RECONCILE_MODE=poll keeps the pre-v0.5.0 behaviour: list everything
	// every POLL_INTERVAL. The default reacts to watch events instead.
	if os.Getenv("RECONCILE_MODE") == "poll" {
		log.Printf("operator started mode=poll watch=%s poll=%s", scope, r.Poll)
		return r.runPolling(ctx)
	}
	resync := envDuration("RESYNC_INTERVAL", 10*time.Minute)
	log.Printf("operator started mode=watch watch=%s resync=%s", scope, resync)
	return r.runWatching(ctx, resync)
}

func (r *Runner) runPolling(ctx context.Context) error {
	if err := r.reconcileAll(); err != nil {
		log.Printf("initial reconcile error: %v", err)
	}
	ticker := time.NewTicker(r.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.reconcileAll(); err != nil {
				log.Printf("reconcile error: %v", err)
			}
		}
	}
}

// runWatching reconciles only when something changed:
//   - a watch event on CronDaemonJobs, CronDaemonRuns or operator-owned Jobs
//   - a minute boundary on which a cached schedule is due
//   - the resync interval, as a safety net for missed events
func (r *Runner) runWatching(ctx context.Context, resync time.Duration) error {
	trigger := make(chan struct{}, 1)
	notify := func() {
		select {
		case trigger <- struct{}{}:
		default:
		}
	}
	for _, w := range r.watchTargets() {
		go r.watchLoop(ctx, w, notify)
	}

	if err := r.reconcileAll(); err != nil {
		log.Printf("initial reconcile error: %v", err)
	}
	resyncTicker := time.NewTicker(resync)
	defer resyncTicker.Stop()
	minute := time.NewTimer(untilNextMinute(time.Now()))
	defer minute.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-trigger:
			// Events arrive in bursts (N worker jobs finishing); handle them once.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
			select {
			case <-trigger:
			default:
			}
			if err := r.reconcileAll(); err != nil {
				log.Printf("reconcile error: %v", err)
			}
		case <-resyncTicker.C:
			if err := r.reconcileAll(); err != nil {
				log.Printf("resync error: %v", err)
			}
		case <-minute.C:
			r.scheduleTick()
			minute.Reset(untilNextMinute(time.Now()))
		}
	}
}

// untilNextMinute returns the wait until one second past the next minute.
func untilNextMinute(now time.Time) time.Duration {
	return now.Truncate(time.Minute).Add(time.Minute + time.Second).Sub(now)
}

// scheduleTick creates scheduled runs for cached definitions that are due.
// It makes no API call unless a schedule actually matches.
func (r *Runner) scheduleTick() {
	if r.fired == nil {
		r.fired = map[string]string{}
	}
	for i := range r.defs {
		def := &r.defs[i]
		due := dueTime(def.Spec, r.now())
		if due.IsZero() {
			continue
		}
		key := def.Metadata.Namespace + "/" + def.Metadata.Name
		name := scheduledRunName(def.Metadata.Name, due)
		if r.fired[key] == name {
			continue
		}
		if err := r.reconcileDefinition(def); err != nil {
			log.Printf("CronDaemonJob %s: schedule: %v", key, err)
			continue
		}
		r.fired[key] = name
	}
}

func (r *Runner) reconcileAll() error {
	defs, err := r.listDefinitions()
	if err != nil {
		return err
	}
	r.defs = defs
	for i := range defs {
		if err := r.reconcileDefinition(&defs[i]); err != nil {
			log.Printf("CronDaemonJob %s/%s: %v", defs[i].Metadata.Namespace, defs[i].Metadata.Name, err)
		}
	}

	// Runs are listed after schedules are reconciled so a freshly created schedule
	// run can be picked up immediately on API servers that make it visible at once.
	runs, err := r.listRuns(r.Namespace, "")
	if err != nil {
		return err
	}
	for i := range runs {
		if err := r.reconcileRun(&runs[i]); err != nil {
			log.Printf("CronDaemonRun %s/%s: %v", runs[i].Metadata.Namespace, runs[i].Metadata.Name, err)
		}
	}
	r.pruneRuns(defs, runs)
	return nil
}

func (r *Runner) listDefinitions() ([]CronDaemonJob, error) {
	path := fmt.Sprintf("/apis/%s/%s/%s", group, version, jobPlural)
	if r.Namespace != "" {
		path = fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", group, version, r.Namespace, jobPlural)
	}
	var list CronDaemonJobList
	_, _, err := r.K.Do(http.MethodGet, path, nil, &list)
	return list.Items, err
}

func (r *Runner) listRuns(ns, selector string) ([]CronDaemonRun, error) {
	var path string
	if ns != "" {
		path = fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", group, version, ns, runPlural)
	} else {
		path = fmt.Sprintf("/apis/%s/%s/%s", group, version, runPlural)
	}
	if selector != "" {
		path += "?labelSelector=" + kube.Q(selector)
	}
	var list CronDaemonRunList
	_, _, err := r.K.Do(http.MethodGet, path, nil, &list)
	return list.Items, err
}
