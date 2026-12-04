package operator

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/cronexpr"
)

func (r *Runner) reconcileDefinition(cr *CronDaemonJob) error {
	if err := validateSpec(cr.Spec); err != nil {
		return r.setDefinitionStatus(cr, "InvalidSpec", map[string]any{"message": err.Error()})
	}
	if err := validateProbes(cr.Metadata.Name, cr.Spec); err != nil {
		return r.setDefinitionStatus(cr, "InvalidSpec", map[string]any{"message": err.Error()})
	}
	expr, err := cronexpr.Parse(cr.Spec.Schedule)
	if err != nil {
		return r.setDefinitionStatus(cr, "InvalidSchedule", map[string]any{"message": err.Error()})
	}
	loc := time.Local
	if cr.Spec.TimeZone != "" {
		loc, err = time.LoadLocation(cr.Spec.TimeZone)
		if err != nil {
			return r.setDefinitionStatus(cr, "InvalidTimeZone", map[string]any{"message": err.Error()})
		}
	}

	now := r.now().In(loc).Truncate(time.Minute)
	deadline := int64(300)
	if cr.Spec.StartingDeadlineSeconds != nil {
		deadline = *cr.Spec.StartingDeadlineSeconds
	}
	var scheduled time.Time
	for i := int64(0); i <= deadline/60; i++ {
		candidate := now.Add(-time.Duration(i) * time.Minute)
		if expr.Match(candidate) {
			scheduled = candidate
			break
		}
	}
	if scheduled.IsZero() {
		return r.setDefinitionStatus(cr, "Ready", nil)
	}

	runName := scheduledRunName(cr.Metadata.Name, scheduled)
	runs, err := r.listRuns(cr.Metadata.Namespace, labels(map[string]string{labelJobRef: labelValue(cr.Metadata.Name)}))
	if err != nil {
		return err
	}
	for _, run := range runs {
		if run.Metadata.Name == runName {
			return r.setDefinitionStatus(cr, "Ready", map[string]any{
				"lastScheduleTime": scheduled.Format(time.RFC3339), "lastRunName": runName,
			})
		}
	}

	body := map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       "CronDaemonRun",
		"metadata": map[string]any{
			"name":      runName,
			"namespace": cr.Metadata.Namespace,
			"labels": map[string]any{
				labelJobRef:      labelValue(cr.Metadata.Name),
				labelTriggerType: "schedule",
			},
		},
		"spec": map[string]any{
			"jobRef": cr.Metadata.Name,
			"trigger": map[string]any{
				"type": "Schedule", "source": "cron-daemon-job-operator", "reason": "scheduled",
				"firedAt": scheduled.Format(time.RFC3339),
			},
		},
	}
	if cr.Metadata.UID != "" {
		meta := body["metadata"].(map[string]any)
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": group + "/" + version, "kind": "CronDaemonJob", "name": cr.Metadata.Name,
			"uid": cr.Metadata.UID, "controller": true, "blockOwnerDeletion": false,
		}}
	}
	code, _, err := r.K.Do(http.MethodPost, fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", group, version, cr.Metadata.Namespace, runPlural), body, nil)
	if err != nil && code != http.StatusConflict {
		return err
	}
	return r.setDefinitionStatus(cr, "Ready", map[string]any{
		"lastScheduleTime": scheduled.Format(time.RFC3339), "lastRunName": runName,
	})
}

func validateSpec(s Spec) error {
	if s.Schedule == "" {
		return fmt.Errorf("spec.schedule is required")
	}
	if err := validateJobSpec("spec.jobTemplate.spec", s.JobTemplate.Spec); err != nil {
		return err
	}
	if s.HostAccess != nil && s.HostAccess.Enabled {
		mountPath := s.HostAccess.MountPath
		if mountPath == "" {
			mountPath = "/host"
		}
		if !strings.HasPrefix(mountPath, "/") || mountPath == "/" {
			return fmt.Errorf("spec.hostAccess.mountPath must be an absolute non-root path")
		}
		switch s.HostAccess.RecursiveReadOnly {
		case "", "Disabled", "IfPossible", "Enabled":
		default:
			return fmt.Errorf("spec.hostAccess.recursiveReadOnly must be Disabled, IfPossible, or Enabled")
		}
	}
	if s.TriggerPolicy != nil && s.TriggerPolicy.CooldownSeconds < 0 {
		return fmt.Errorf("spec.triggerPolicy.cooldownSeconds must be >= 0")
	}
	if s.CompletionTemplate != nil {
		p := s.CompletionTemplate.Policy
		if p != "" && p != "AllFinished" && p != "AllSucceeded" {
			return fmt.Errorf("spec.completionTemplate.policy must be AllFinished or AllSucceeded")
		}
		if err := validateJobSpec("spec.completionTemplate.spec", s.CompletionTemplate.Spec); err != nil {
			return err
		}
	}
	return nil
}

func validateJobSpec(path string, spec map[string]any) error {
	if len(spec) == 0 {
		return fmt.Errorf("%s is required", path)
	}
	tmpl, ok := asMap(spec["template"])
	if !ok {
		return fmt.Errorf("%s.template is required", path)
	}
	pod, ok := asMap(tmpl["spec"])
	if !ok {
		return fmt.Errorf("%s.template.spec is required", path)
	}
	containers, ok := asSlice(pod["containers"])
	if !ok || len(containers) == 0 {
		return fmt.Errorf("%s.template.spec.containers requires at least one container", path)
	}
	return nil
}

func (r *Runner) getDefinition(ns, name string) (*CronDaemonJob, int, error) {
	var cr CronDaemonJob
	code, _, err := r.K.Do(http.MethodGet, fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s", group, version, ns, jobPlural, name), nil, &cr)
	return &cr, code, err
}

func scheduledRunName(defName string, scheduled time.Time) string {
	return safeName(defName + "-" + scheduled.Format("20060102-1504"))
}

// dueTime returns the schedule time that should have a run at now, looking
// back startingDeadlineSeconds exactly like reconcileDefinition. It returns
// the zero time when nothing is due or the spec cannot be evaluated.
func dueTime(spec Spec, now time.Time) time.Time {
	return dueAt(spec.Schedule, spec.TimeZone, spec.StartingDeadlineSeconds, now)
}

// dueAt is dueTime for an arbitrary schedule.
func dueAt(schedule, timeZone string, startingDeadlineSeconds *int64, now time.Time) time.Time {
	expr, err := cronexpr.Parse(schedule)
	if err != nil {
		return time.Time{}
	}
	loc := time.Local
	if timeZone != "" {
		if loc, err = time.LoadLocation(timeZone); err != nil {
			return time.Time{}
		}
	}
	now = now.In(loc).Truncate(time.Minute)
	deadline := int64(300)
	if startingDeadlineSeconds != nil {
		deadline = *startingDeadlineSeconds
	}
	for i := int64(0); i <= deadline/60; i++ {
		candidate := now.Add(-time.Duration(i) * time.Minute)
		if expr.Match(candidate) {
			return candidate
		}
	}
	return time.Time{}
}
