package operator

import (
	"fmt"
	"time"
)

func (r *Runner) setDefinitionStatus(cr *CronDaemonJob, phase string, extra map[string]any) error {
	desired := map[string]any{"phase": phase, "observedGeneration": cr.Metadata.Generation}
	for k, v := range extra {
		desired[k] = v
	}
	if statusContains(cr.Status, desired) {
		return nil
	}
	desired["updatedAt"] = r.now().Format(time.RFC3339)
	path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s/status", group, version, cr.Metadata.Namespace, jobPlural, cr.Metadata.Name)
	return r.K.PatchMerge(path, map[string]any{"status": desired}, nil)
}

func (r *Runner) setRunStatus(run *CronDaemonRun, phase string, extra map[string]any) error {
	desired := map[string]any{"phase": phase, "observedGeneration": run.Metadata.Generation}
	for k, v := range extra {
		desired[k] = v
	}
	if run.Status != nil {
		if started, ok := run.Status["startedAt"]; ok {
			desired["startedAt"] = started
		}
	}
	if phase == "Running" || phase == "Completing" {
		if _, ok := desired["startedAt"]; !ok {
			desired["startedAt"] = r.now().Format(time.RFC3339)
		}
	}
	if isTerminalPhase(phase) {
		desired["finishedAt"] = r.now().Format(time.RFC3339)
	}
	if statusContains(run.Status, desired) {
		return nil
	}
	desired["updatedAt"] = r.now().Format(time.RFC3339)
	path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s/status", group, version, run.Metadata.Namespace, runPlural, run.Metadata.Name)
	return r.K.PatchMerge(path, map[string]any{"status": desired}, nil)
}

func isTerminalPhase(phase string) bool {
	switch phase {
	case "Completed", "CompletedWithFailures", "Failed", "NoTargets", "SkippedCooldown", "InvalidSpec", "InvalidDefinition", "DefinitionNotFound":
		return true
	default:
		return false
	}
}

func statusContains(current map[string]any, desired map[string]any) bool {
	if current == nil {
		return false
	}
	for k, want := range desired {
		got, ok := current[k]
		if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
			return false
		}
	}
	return true
}
