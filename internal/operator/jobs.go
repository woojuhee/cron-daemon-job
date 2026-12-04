package operator

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

func (r *Runner) createWorkerJob(def *CronDaemonJob, run *CronDaemonRun, node, runID string) error {
	name := safeName(run.Metadata.Name + "-" + node)
	lbl := map[string]string{
		labelName: labelValue(def.Metadata.Name), labelRunID: runID, labelRole: roleWorker, labelNode: labelValue(node),
	}
	ctx := runContext(def, run, runID, roleWorker)
	ctx["CDJ_NODE_NAME"] = node
	if def.Spec.HostAccess != nil && def.Spec.HostAccess.Enabled {
		mountPath := def.Spec.HostAccess.MountPath
		if mountPath == "" {
			mountPath = "/host"
		}
		ctx["CDJ_HOST_ROOT"] = mountPath
	}
	job, err := buildJob(def, run, name, lbl, node, def.Spec.JobTemplate.Spec, ctx)
	if err != nil {
		return err
	}
	code, _, err := r.K.Do(http.MethodPost, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", run.Metadata.Namespace), job, nil)
	if err != nil && code == http.StatusConflict {
		return nil
	}
	return err
}

func (r *Runner) createCompletionJob(def *CronDaemonJob, run *CronDaemonRun, runID string) error {
	name := safeName(run.Metadata.Name + "-completion")
	lbl := map[string]string{labelName: labelValue(def.Metadata.Name), labelRunID: runID, labelRole: roleCompletion}
	ctx := runContext(def, run, runID, roleCompletion)
	ctx["CDJ_WORKER_LABEL_SELECTOR"] = workerSelector(def.Metadata.Name, runID)
	job, err := buildJob(def, run, name, lbl, "", def.Spec.CompletionTemplate.Spec, ctx)
	if err != nil {
		return err
	}
	code, _, err := r.K.Do(http.MethodPost, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", run.Metadata.Namespace), job, nil)
	if err != nil && code == http.StatusConflict {
		return nil
	}
	return err
}

func runContext(def *CronDaemonJob, run *CronDaemonRun, runID, role string) map[string]string {
	return map[string]string{
		"CDJ_NAME":                def.Metadata.Name,
		"CDJ_NAMESPACE":           run.Metadata.Namespace,
		"CDJ_RUN_ID":              runID,
		"CDJ_RUN_NAME":            run.Metadata.Name,
		"CDJ_ROLE":                role,
		"CDJ_TRIGGER_TYPE":        run.Spec.Trigger.Type,
		"CDJ_TRIGGER_SOURCE":      run.Spec.Trigger.Source,
		"CDJ_TRIGGER_REASON":      run.Spec.Trigger.Reason,
		"CDJ_TRIGGER_FINGERPRINT": run.Spec.Trigger.Fingerprint,
	}
}

func buildJob(def *CronDaemonJob, run *CronDaemonRun, name string, lbl map[string]string, node string, templateSpec map[string]any, contextEnv map[string]string) (map[string]any, error) {
	spec, err := cloneMap(templateSpec)
	if err != nil {
		return nil, err
	}

	tmpl, ok := asMap(spec["template"])
	if !ok {
		return nil, fmt.Errorf("job template.spec.template is required")
	}
	pod, ok := asMap(tmpl["spec"])
	if !ok {
		return nil, fmt.Errorf("job template.spec.template.spec is required")
	}
	if _, exists := pod["restartPolicy"]; !exists {
		pod["restartPolicy"] = "Never"
	}
	if node != "" {
		pod["nodeName"] = node
	}
	if err := injectContextEnv(pod, contextEnv); err != nil {
		return nil, err
	}
	if node != "" && def.Spec.HostAccess != nil && def.Spec.HostAccess.Enabled {
		if err := injectReadOnlyHostRoot(pod, def.Spec.HostAccess); err != nil {
			return nil, err
		}
	}

	tmplMeta := ensureMap(tmpl, "metadata")
	tmplMeta["labels"] = mergeLabels(tmplMeta["labels"], lbl)

	meta := map[string]any{"name": name, "namespace": run.Metadata.Namespace, "labels": lbl}
	if run.Metadata.UID != "" {
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": group + "/" + version,
			"kind":       "CronDaemonRun", "name": run.Metadata.Name, "uid": run.Metadata.UID,
			"controller": true, "blockOwnerDeletion": false,
		}}
	}
	return map[string]any{"apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": spec}, nil
}

func injectReadOnlyHostRoot(pod map[string]any, cfg *HostAccessSpec) error {
	const volumeName = "cdj-host-root"
	mountPath := cfg.MountPath
	if mountPath == "" {
		mountPath = "/host"
	}

	containers, ok := asSlice(pod["containers"])
	if !ok || len(containers) == 0 {
		return fmt.Errorf("job template requires at least one container")
	}
	first, ok := asMap(containers[0])
	if !ok {
		return fmt.Errorf("job template first container must be an object")
	}

	volumes, _ := asSlice(pod["volumes"])
	hostVolume := map[string]any{"name": volumeName, "hostPath": map[string]any{"path": "/", "type": "Directory"}}
	foundVolume := false
	for i, raw := range volumes {
		m, ok := asMap(raw)
		if ok && fmt.Sprint(m["name"]) == volumeName {
			volumes[i] = hostVolume
			foundVolume = true
			break
		}
	}
	if !foundVolume {
		volumes = append(volumes, hostVolume)
	}
	pod["volumes"] = volumes

	mounts, _ := asSlice(first["volumeMounts"])
	hostMount := map[string]any{"name": volumeName, "mountPath": mountPath, "readOnly": true}
	if cfg.RecursiveReadOnly != "" && cfg.RecursiveReadOnly != "Disabled" {
		hostMount["recursiveReadOnly"] = cfg.RecursiveReadOnly
	}
	foundMount := false
	for i, raw := range mounts {
		m, ok := asMap(raw)
		if ok && fmt.Sprint(m["name"]) == volumeName {
			mounts[i] = hostMount
			foundMount = true
			break
		}
	}
	if !foundMount {
		mounts = append(mounts, hostMount)
	}
	first["volumeMounts"] = mounts
	containers[0] = first
	pod["containers"] = containers
	return nil
}

func injectContextEnv(pod map[string]any, values map[string]string) error {
	containers, ok := asSlice(pod["containers"])
	if !ok || len(containers) == 0 {
		return fmt.Errorf("job template requires at least one container")
	}
	first, ok := asMap(containers[0])
	if !ok {
		return fmt.Errorf("job template first container must be an object")
	}
	env, _ := asSlice(first["env"])
	for name, value := range values {
		env = upsertEnv(env, name, value)
	}
	first["env"] = env
	containers[0] = first
	pod["containers"] = containers
	return nil
}

func upsertEnv(env []any, name, value string) []any {
	for i, raw := range env {
		m, ok := asMap(raw)
		if !ok || fmt.Sprint(m["name"]) != name {
			continue
		}
		m["value"] = value
		delete(m, "valueFrom")
		env[i] = m
		return env
	}
	return append(env, map[string]any{"name": name, "value": value})
}

func mergeLabels(existing any, injected map[string]string) map[string]any {
	out := map[string]any{}
	if m, ok := asMap(existing); ok {
		for k, v := range m {
			out[k] = v
		}
	}
	for k, v := range injected {
		out[k] = v
	}
	return out
}

func ensureMap(parent map[string]any, key string) map[string]any {
	if m, ok := asMap(parent[key]); ok {
		return m
	}
	m := map[string]any{}
	parent[key] = m
	return m
}

func cloneMap(in map[string]any) (map[string]any, error) {
	b, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func asMap(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

func asSlice(v any) ([]any, bool) {
	s, ok := v.([]any)
	return s, ok
}

func (r *Runner) listJobs(ns, selector string) ([]Job, error) {
	var l JobList
	_, _, e := r.K.Do(http.MethodGet, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs?labelSelector=%s", ns, kube.Q(selector)), nil, &l)
	return l.Items, e
}

func workerSelector(name, runID string) string {
	return labels(map[string]string{labelName: labelValue(name), labelRunID: runID, labelRole: roleWorker})
}

func labels(m map[string]string) string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	p := make([]string, 0, len(ks))
	for _, k := range ks {
		p = append(p, k+"="+m[k])
	}
	return strings.Join(p, ",")
}

func safeName(s string) string {
	s = strings.ToLower(s)
	b := strings.Builder{}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('-')
		}
	}
	x := strings.Trim(b.String(), "-")
	if x == "" {
		x = "run"
	}
	if len(x) <= 63 {
		return x
	}
	h := sha1.Sum([]byte(x))
	suffix := hex.EncodeToString(h[:])[:8]
	return strings.Trim(x[:54], "-") + "-" + suffix
}

func labelValue(s string) string { return safeName(s) }
