package operator

import (
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/cronexpr"
	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

const (
	roleProbe  = "probe"
	labelProbe = "crondaemonjob.io/probe"

	probeFired    = "Fired"
	probeNotFired = "NotFired"
	probeFailed   = "Failed"
)

// A probe is a small Job the operator runs on its own schedule to ask
// "should this CronDaemonJob run now?". The probe answers through its
// termination message (/dev/termination-log):
//
//	empty            -> nothing to do
//	line 1           -> trigger.reason of the CronDaemonRun to create
//	line 2 (optional)-> trigger.fingerprint (subject to triggerPolicy cooldown)
//
// The operator knows nothing about what the probe looks at.

type podList struct {
	Items []struct {
		Status struct {
			Phase             string `json:"phase"`
			ContainerStatuses []struct {
				State struct {
					Terminated *struct {
						ExitCode int32  `json:"exitCode"`
						Message  string `json:"message"`
					} `json:"terminated"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

func probeJobPrefix(defName, probeName string) string {
	return defName + "-probe-" + probeName + "-"
}

func probeJobName(defName, probeName string, at time.Time) string {
	return probeJobPrefix(defName, probeName) + at.Format("20060102-1504")
}

func validateProbes(defName string, s Spec) error {
	seen := map[string]bool{}
	for i, p := range s.Probes {
		path := fmt.Sprintf("spec.probes[%d]", i)
		if p.Name == "" || safeName(p.Name) != p.Name {
			return fmt.Errorf("%s.name must be a lowercase DNS label", path)
		}
		if seen[p.Name] {
			return fmt.Errorf("%s.name %q is duplicated", path, p.Name)
		}
		seen[p.Name] = true
		if _, err := cronexpr.Parse(p.Schedule); err != nil {
			return fmt.Errorf("%s.schedule: %v", path, err)
		}
		if err := validateJobSpec(path+".jobTemplate.spec", p.JobTemplate.Spec); err != nil {
			return err
		}
		if defName != "" && len(probeJobPrefix(defName, p.Name))+13 > 63 {
			return fmt.Errorf("%s.name is too long: %q must fit in 63 characters", path, probeJobPrefix(defName, p.Name)+"YYYYMMDD-HHMM")
		}
	}
	return nil
}

func probeStatus(cr *CronDaemonJob, probe string) map[string]any {
	all, _ := asMap(cr.Status["probes"])
	st, _ := asMap(all[probe])
	return st
}

func (r *Runner) setProbeStatus(cr *CronDaemonJob, probe string, st map[string]any) error {
	path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s/status", group, version, cr.Metadata.Namespace, jobPlural, cr.Metadata.Name)
	if err := r.K.PatchMerge(path, map[string]any{"status": map[string]any{"probes": map[string]any{probe: st}}}, nil); err != nil {
		return err
	}
	if cr.Status == nil {
		cr.Status = map[string]any{}
	}
	all, ok := asMap(cr.Status["probes"])
	if !ok {
		all = map[string]any{}
		cr.Status["probes"] = all
	}
	all[probe] = st
	return nil
}

// reconcileProbes starts probe Jobs that are due and turns finished probe
// Jobs into CronDaemonRuns. Progress is kept in status.probes.<name>.lastJob:
// probe Job names sort by time, so anything at or before lastJob is done.
func (r *Runner) reconcileProbes(cr *CronDaemonJob) error {
	if len(cr.Spec.Probes) == 0 || validateSpec(cr.Spec) != nil || validateProbes(cr.Metadata.Name, cr.Spec) != nil {
		return nil
	}
	for i := range cr.Spec.Probes {
		if err := r.reconcileProbe(cr, &cr.Spec.Probes[i]); err != nil {
			return fmt.Errorf("probe %s: %w", cr.Spec.Probes[i].Name, err)
		}
	}
	return nil
}

func (r *Runner) reconcileProbe(cr *CronDaemonJob, p *ProbeSpec) error {
	ns := cr.Metadata.Namespace
	jobs, err := r.listJobs(ns, labels(map[string]string{
		labelName: labelValue(cr.Metadata.Name), labelRole: roleProbe, labelProbe: p.Name,
	}))
	if err != nil {
		return err
	}
	sort.Slice(jobs, func(a, b int) bool { return jobs[a].Metadata.Name < jobs[b].Metadata.Name })
	lastJob := fmt.Sprint(probeStatus(cr, p.Name)["lastJob"])
	if probeStatus(cr, p.Name) == nil {
		lastJob = ""
	}

	// 1. Start the probe when its schedule is due.
	if due := dueAt(p.Schedule, cr.Spec.TimeZone, cr.Spec.StartingDeadlineSeconds, r.now()); !due.IsZero() {
		name := probeJobName(cr.Metadata.Name, p.Name, due)
		exists, active := false, false
		for _, j := range jobs {
			if j.Metadata.Name == name {
				exists = true
			}
			if j.Status.Succeeded == 0 && j.Status.Failed == 0 {
				active = true
			}
		}
		// name <= lastJob: already handled, the Job may be gone through its TTL.
		if !exists && !active && name > lastJob {
			job, err := buildProbeJob(cr, p, name)
			if err != nil {
				return err
			}
			code, _, err := r.K.Do(http.MethodPost, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", ns), job, nil)
			if err != nil && code != http.StatusConflict {
				return err
			}
		}
	}

	// 2. Handle finished probes in time order.
	for _, j := range jobs {
		if j.Metadata.Name <= lastJob {
			continue
		}
		if j.Status.Succeeded == 0 && j.Status.Failed == 0 {
			continue
		}
		st := map[string]any{"lastJob": j.Metadata.Name, "lastCheckedAt": r.now().Format(time.RFC3339)}
		if j.Status.Succeeded == 0 {
			st["lastResult"] = probeFailed
		} else {
			reason, fingerprint, err := r.probeMessage(ns, j.Metadata.Name)
			if err != nil {
				return err
			}
			if reason == "" {
				st["lastResult"] = probeNotFired
			} else {
				busy, err := r.hasActiveRun(ns, cr.Metadata.Name)
				if err != nil {
					return err
				}
				if busy {
					// Leave lastJob alone: the Job events of the running run
					// bring us back here once it is finished.
					return nil
				}
				if err := r.createProbeRun(cr, p, j.Metadata.Name, reason, fingerprint); err != nil {
					return err
				}
				log.Printf("CronDaemonJob %s/%s: probe %s fired: %s", ns, cr.Metadata.Name, p.Name, reason)
				st["lastResult"] = probeFired
				st["lastRunName"] = j.Metadata.Name
				st["lastReason"] = reason
				st["lastFiredAt"] = r.now().Format(time.RFC3339)
			}
		}
		if err := r.setProbeStatus(cr, p.Name, st); err != nil {
			return err
		}
		lastJob = j.Metadata.Name
	}
	return nil
}

func buildProbeJob(cr *CronDaemonJob, p *ProbeSpec, name string) (map[string]any, error) {
	spec, err := cloneMap(p.JobTemplate.Spec)
	if err != nil {
		return nil, err
	}
	tmpl, _ := asMap(spec["template"])
	pod, ok := asMap(tmpl["spec"])
	if !ok {
		return nil, fmt.Errorf("probe jobTemplate.spec.template.spec is required")
	}
	if _, exists := pod["restartPolicy"]; !exists {
		pod["restartPolicy"] = "Never"
	}
	if _, exists := spec["backoffLimit"]; !exists {
		spec["backoffLimit"] = 0
	}
	// The Job must outlive the reconcile that reads its result.
	if _, exists := spec["ttlSecondsAfterFinished"]; !exists {
		spec["ttlSecondsAfterFinished"] = 3600
	}
	if err := injectContextEnv(pod, map[string]string{
		"CDJ_NAME": cr.Metadata.Name, "CDJ_NAMESPACE": cr.Metadata.Namespace,
		"CDJ_ROLE": roleProbe, "CDJ_PROBE_NAME": p.Name,
	}); err != nil {
		return nil, err
	}
	lbl := map[string]string{labelName: labelValue(cr.Metadata.Name), labelRole: roleProbe, labelProbe: p.Name}
	tmplMeta := ensureMap(tmpl, "metadata")
	tmplMeta["labels"] = mergeLabels(tmplMeta["labels"], lbl)
	meta := map[string]any{"name": name, "namespace": cr.Metadata.Namespace, "labels": lbl}
	if cr.Metadata.UID != "" {
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": group + "/" + version, "kind": "CronDaemonJob", "name": cr.Metadata.Name,
			"uid": cr.Metadata.UID, "controller": true, "blockOwnerDeletion": false,
		}}
	}
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": spec}, nil
}

// probeMessage returns the reason and fingerprint a succeeded probe reported.
func (r *Runner) probeMessage(ns, jobName string) (string, string, error) {
	var pods podList
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods?labelSelector=%s", ns, kube.Q("job-name="+jobName))
	if _, _, err := r.K.Do(http.MethodGet, path, nil, &pods); err != nil {
		return "", "", err
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase != "Succeeded" {
			continue
		}
		for _, c := range pod.Status.ContainerStatuses {
			if c.State.Terminated == nil {
				continue
			}
			if reason, fp := parseProbeMessage(c.State.Terminated.Message); reason != "" {
				return reason, fp, nil
			}
		}
	}
	return "", "", nil
}

func parseProbeMessage(msg string) (reason, fingerprint string) {
	lines := []string{}
	for _, l := range strings.Split(msg, "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	if len(lines) == 0 {
		return "", ""
	}
	reason = lines[0]
	if len(reason) > 200 {
		reason = reason[:200]
	}
	if len(lines) > 1 {
		fingerprint = lines[1]
		if len(fingerprint) > 200 {
			fingerprint = fingerprint[:200]
		}
	}
	return reason, fingerprint
}

func (r *Runner) hasActiveRun(ns, defName string) (bool, error) {
	runs, err := r.listRuns(ns, "")
	if err != nil {
		return false, err
	}
	for _, run := range runs {
		if run.Spec.JobRef == defName && !isTerminalPhase(fmt.Sprint(run.Status["phase"])) {
			return true, nil
		}
	}
	return false, nil
}

func (r *Runner) createProbeRun(cr *CronDaemonJob, p *ProbeSpec, name, reason, fingerprint string) error {
	trigger := map[string]any{
		"type": "Probe", "source": p.Name, "reason": reason, "firedAt": r.now().Format(time.RFC3339),
	}
	if fingerprint != "" {
		trigger["fingerprint"] = fingerprint
	}
	meta := map[string]any{
		"name": name, "namespace": cr.Metadata.Namespace,
		"labels": map[string]any{labelJobRef: labelValue(cr.Metadata.Name), labelTriggerType: "probe"},
	}
	if cr.Metadata.UID != "" {
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": group + "/" + version, "kind": "CronDaemonJob", "name": cr.Metadata.Name,
			"uid": cr.Metadata.UID, "controller": true, "blockOwnerDeletion": false,
		}}
	}
	body := map[string]any{
		"apiVersion": group + "/" + version, "kind": "CronDaemonRun", "metadata": meta,
		"spec": map[string]any{"jobRef": cr.Metadata.Name, "trigger": trigger},
	}
	code, _, err := r.K.Do(http.MethodPost, fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", group, version, cr.Metadata.Namespace, runPlural), body, nil)
	if err != nil && code != http.StatusConflict {
		return err
	}
	return nil
}
