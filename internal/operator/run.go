package operator

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

func (r *Runner) reconcileRun(run *CronDaemonRun) error {
	if run.Spec.JobRef == "" {
		return r.setRunStatus(run, "InvalidSpec", map[string]any{"message": "spec.jobRef is required"})
	}
	if isTerminalPhase(fmt.Sprint(run.Status["phase"])) {
		return nil
	}

	def, code, err := r.getDefinition(run.Metadata.Namespace, run.Spec.JobRef)
	if err != nil {
		if code == http.StatusNotFound {
			return r.setRunStatus(run, "DefinitionNotFound", map[string]any{"message": "referenced CronDaemonJob not found"})
		}
		return err
	}
	if err := validateSpec(def.Spec); err != nil {
		return r.setRunStatus(run, "InvalidDefinition", map[string]any{"message": err.Error()})
	}

	if skipped, previous, err := r.cooldownMatch(def, run); err != nil {
		return err
	} else if skipped {
		return r.setRunStatus(run, "SkippedCooldown", map[string]any{
			"jobRef": def.Metadata.Name, "skippedByRun": previous,
		})
	}

	// Jobs are owned by the run. Wait until Kubernetes has assigned the run UID.
	if run.Metadata.UID == "" {
		return r.setRunStatus(run, "Pending", map[string]any{"jobRef": def.Metadata.Name, "message": "waiting for run UID"})
	}

	runID := labelValue(run.Metadata.Name)
	workers, err := r.listJobs(run.Metadata.Namespace, workerSelector(def.Metadata.Name, runID))
	if err != nil {
		return err
	}
	nodes, unmatched, err := r.targetNodesForRun(def, run)
	if err != nil {
		return err
	}
	if len(nodes) == 0 {
		extra := map[string]any{"jobRef": def.Metadata.Name, "runID": runID, "message": "no target nodes matched"}
		if len(unmatched) > 0 {
			extra["unmatchedTargets"] = unmatched
		}
		return r.setRunStatus(run, "NoTargets", extra)
	}

	resolvedNames := make([]string, 0, len(nodes))
	for _, n := range nodes {
		resolvedNames = append(resolvedNames, n.Metadata.Name)
	}

	existingNodes := map[string]bool{}
	for _, j := range workers {
		if j.Spec.Template.Spec.NodeName != "" {
			existingNodes[j.Spec.Template.Spec.NodeName] = true
		}
	}
	created := 0
	for _, n := range nodes {
		if existingNodes[n.Metadata.Name] {
			continue
		}
		if err := r.createWorkerJob(def, run, n.Metadata.Name, runID); err != nil {
			return err
		}
		created++
	}
	if created > 0 {
		extra := map[string]any{"jobRef": def.Metadata.Name, "runID": runID, "targetNodes": len(nodes), "active": len(nodes), "resolvedNodes": resolvedNames}
		if len(unmatched) > 0 {
			extra["unmatchedTargets"] = unmatched
		}
		return r.setRunStatus(run, "Running", extra)
	}
	return r.progressRun(def, run, runID, resolvedNames, unmatched)
}

func (r *Runner) progressRun(def *CronDaemonJob, run *CronDaemonRun, runID string, resolvedNodes []string, unmatched []string) error {
	workers, err := r.listJobs(run.Metadata.Namespace, workerSelector(def.Metadata.Name, runID))
	if err != nil {
		return err
	}
	if len(workers) == 0 {
		return r.setRunStatus(run, "Pending", map[string]any{"jobRef": def.Metadata.Name, "runID": runID})
	}

	succ, fail, active := 0, 0, 0
	for _, j := range workers {
		if j.Status.Succeeded > 0 {
			succ++
		} else if j.Status.Failed > 0 {
			fail++
		} else {
			active++
		}
	}
	status := map[string]any{
		"jobRef": def.Metadata.Name, "runID": runID, "targetNodes": len(resolvedNodes),
		"resolvedNodes": resolvedNodes, "succeeded": succ, "failed": fail, "active": active,
	}
	if len(unmatched) > 0 {
		status["unmatchedTargets"] = unmatched
	}
	if active > 0 {
		return r.setRunStatus(run, "Running", status)
	}

	if def.Spec.CompletionTemplate != nil {
		policy := def.Spec.CompletionTemplate.Policy
		if policy == "" {
			policy = "AllFinished"
		}
		if policy == "AllSucceeded" && fail > 0 {
			status["message"] = "worker failures prevented completion job"
			return r.setRunStatus(run, "Failed", status)
		}

		completions, err := r.listJobs(run.Metadata.Namespace, labels(map[string]string{
			labelName: labelValue(def.Metadata.Name), labelRunID: runID, labelRole: roleCompletion,
		}))
		if err != nil {
			return err
		}
		if len(completions) == 0 {
			if err := r.createCompletionJob(def, run, runID); err != nil {
				return err
			}
			return r.setRunStatus(run, "Completing", status)
		}
		c := completions[0]
		status["completionJob"] = c.Metadata.Name
		if c.Status.Succeeded > 0 {
			if fail > 0 {
				return r.setRunStatus(run, "CompletedWithFailures", status)
			}
			return r.setRunStatus(run, "Completed", status)
		}
		if c.Status.Failed > 0 {
			status["message"] = "completion job failed"
			return r.setRunStatus(run, "Failed", status)
		}
		return r.setRunStatus(run, "Completing", status)
	}

	if fail > 0 {
		return r.setRunStatus(run, "CompletedWithFailures", status)
	}
	return r.setRunStatus(run, "Completed", status)
}

func (r *Runner) targetNodesForRun(def *CronDaemonJob, run *CronDaemonRun) ([]Node, []string, error) {
	// Freeze the resolved target set in Run status once the first reconciliation
	// has selected nodes. This prevents nodes joining mid-run from receiving a
	// worker for an already-started execution.
	if names, ok := statusStringSlice(run.Status["resolvedNodes"]); ok && len(names) > 0 {
		nodes := make([]Node, 0, len(names))
		for _, name := range names {
			var n Node
			n.Metadata.Name = name
			nodes = append(nodes, n)
		}
		unmatched, _ := statusStringSlice(run.Status["unmatchedTargets"])
		return nodes, unmatched, nil
	}

	q := ""
	if len(def.Spec.NodeSelector) > 0 {
		q = "?labelSelector=" + kube.Q(labels(def.Spec.NodeSelector))
	}
	var list NodeList
	if _, _, err := r.K.Do(http.MethodGet, "/api/v1/nodes"+q, nil, &list); err != nil {
		return nil, nil, err
	}
	onlyReady := true
	if def.Spec.OnlyReady != nil {
		onlyReady = *def.Spec.OnlyReady
	}
	explicit := map[string]bool{}
	if run.Spec.Targets != nil {
		for _, n := range run.Spec.Targets.Nodes {
			if strings.TrimSpace(n) != "" {
				explicit[n] = true
			}
		}
	}
	matchedExplicit := map[string]bool{}
	out := []Node{}
	for _, n := range list.Items {
		if len(explicit) > 0 && !explicit[n.Metadata.Name] {
			continue
		}
		if onlyReady && !nodeReady(n) {
			continue
		}
		out = append(out, n)
		matchedExplicit[n.Metadata.Name] = true
	}
	unmatched := []string{}
	for n := range explicit {
		if !matchedExplicit[n] {
			unmatched = append(unmatched, n)
		}
	}
	sort.Strings(unmatched)
	sort.Slice(out, func(i, j int) bool { return out[i].Metadata.Name < out[j].Metadata.Name })
	return out, unmatched, nil
}

func nodeReady(n Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status == "True"
		}
	}
	return false
}

func (r *Runner) cooldownMatch(def *CronDaemonJob, current *CronDaemonRun) (bool, string, error) {
	fp := strings.TrimSpace(current.Spec.Trigger.Fingerprint)
	if fp == "" || def.Spec.TriggerPolicy == nil || def.Spec.TriggerPolicy.CooldownSeconds <= 0 {
		return false, "", nil
	}
	all, err := r.listRuns(current.Metadata.Namespace, "")
	if err != nil {
		return false, "", err
	}
	curTime := parseTimeOr(current.Metadata.CreationTimestamp, r.now())
	cooldown := time.Duration(def.Spec.TriggerPolicy.CooldownSeconds) * time.Second
	for _, other := range all {
		if other.Metadata.Name == current.Metadata.Name || other.Spec.JobRef != current.Spec.JobRef || other.Spec.Trigger.Fingerprint != fp {
			continue
		}
		otherTime := parseTimeOr(other.Metadata.CreationTimestamp, time.Time{})
		if otherTime.IsZero() {
			continue
		}
		older := otherTime.Before(curTime) || (otherTime.Equal(curTime) && other.Metadata.Name < current.Metadata.Name)
		if !older {
			continue
		}
		if curTime.Sub(otherTime) < cooldown {
			return true, other.Metadata.Name, nil
		}
	}
	return false, "", nil
}

func statusStringSlice(v any) ([]string, bool) {
	switch x := v.(type) {
	case []string:
		return append([]string(nil), x...), true
	case []any:
		out := make([]string, 0, len(x))
		for _, raw := range x {
			s, ok := raw.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

func parseTimeOr(s string, fallback time.Time) time.Time {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t
	}
	return fallback
}
