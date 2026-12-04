package operator

import "testing"

func TestSafeName(t *testing.T) {
	got := safeName("My_Report/" + string(make([]byte, 80)))
	if len(got) > 63 {
		t.Fatalf("name too long: %d", len(got))
	}
}

func TestBuildJobPinsNodePreservesTemplateAndInjectsContext(t *testing.T) {
	def := &CronDaemonJob{}
	def.Metadata.Name = "daily-report"
	def.Metadata.Namespace = "test"
	run := &CronDaemonRun{}
	run.Metadata.Name = "daily-report-manual-001"
	run.Metadata.Namespace = "test"
	run.Metadata.UID = "run-uid-1"

	tmpl := map[string]any{
		"backoffLimit": float64(2),
		"template": map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"user-label": "keep"}},
			"spec": map[string]any{
				"serviceAccountName": "worker-sa",
				"containers": []any{map[string]any{
					"name": "worker", "image": "busybox:1.36",
					"command":      []any{"/bin/sh", "/scripts/run.sh"},
					"volumeMounts": []any{map[string]any{"name": "scripts", "mountPath": "/scripts"}},
				}},
				"volumes": []any{map[string]any{"name": "scripts", "configMap": map[string]any{"name": "scripts"}}},
			},
		},
	}

	job, err := buildJob(def, run, "x", map[string]string{labelRole: roleWorker}, "worker-1", tmpl, map[string]string{"CDJ_NODE_NAME": "worker-1"})
	if err != nil {
		t.Fatal(err)
	}
	spec := job["spec"].(map[string]any)
	if spec["backoffLimit"] != float64(2) {
		t.Fatalf("backoffLimit lost: %#v", spec["backoffLimit"])
	}
	pod := spec["template"].(map[string]any)["spec"].(map[string]any)
	if pod["nodeName"] != "worker-1" {
		t.Fatalf("nodeName=%v", pod["nodeName"])
	}
	if pod["serviceAccountName"] != "worker-sa" {
		t.Fatalf("serviceAccountName lost: %v", pod["serviceAccountName"])
	}
	if _, ok := pod["volumes"]; !ok {
		t.Fatal("volumes were not preserved")
	}
	owner := job["metadata"].(map[string]any)["ownerReferences"].([]any)[0].(map[string]any)
	if owner["kind"] != "CronDaemonRun" || owner["uid"] != "run-uid-1" {
		t.Fatalf("unexpected owner: %#v", owner)
	}
}

func TestValidateCompletionPolicy(t *testing.T) {
	s := Spec{
		Schedule:           "0 3 * * *",
		JobTemplate:        JobTemplate{Spec: minimalJobSpec("busybox:1.36")},
		CompletionTemplate: &CompletionTemplate{Policy: "Sometimes", Spec: minimalJobSpec("busybox:1.36")},
	}
	if err := validateSpec(s); err == nil {
		t.Fatal("expected invalid policy error")
	}
}

func minimalJobSpec(image string) map[string]any {
	return map[string]any{
		"template": map[string]any{
			"spec": map[string]any{
				"containers": []any{map[string]any{"name": "runner", "image": image}},
			},
		},
	}
}

func TestBuildJobInjectsReadOnlyHostRootForWorkerOnly(t *testing.T) {
	def := &CronDaemonJob{}
	def.Metadata.Name = "host-inspect"
	def.Metadata.Namespace = "test"
	def.Spec.HostAccess = &HostAccessSpec{Enabled: true, MountPath: "/host"}
	run := &CronDaemonRun{Metadata: Metadata{Name: "run-1", Namespace: "test", UID: "uid-run"}}

	job, err := buildJob(def, run, "worker", map[string]string{labelRole: roleWorker}, "node-a", minimalJobSpec("busybox:1.36"), map[string]string{"CDJ_HOST_ROOT": "/host"})
	if err != nil {
		t.Fatal(err)
	}
	pod := job["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	volumes := pod["volumes"].([]any)
	if len(volumes) != 1 {
		t.Fatalf("volumes=%#v", volumes)
	}
	v := volumes[0].(map[string]any)
	hp := v["hostPath"].(map[string]any)
	if hp["path"] != "/" || hp["type"] != "Directory" {
		t.Fatalf("unexpected hostPath: %#v", hp)
	}
	first := pod["containers"].([]any)[0].(map[string]any)
	mounts := first["volumeMounts"].([]any)
	m := mounts[0].(map[string]any)
	if m["mountPath"] != "/host" || m["readOnly"] != true {
		t.Fatalf("unexpected host mount: %#v", m)
	}
}

func TestBuildCompletionDoesNotInjectHostRoot(t *testing.T) {
	def := &CronDaemonJob{}
	def.Metadata.Name = "host-inspect"
	def.Metadata.Namespace = "test"
	def.Spec.HostAccess = &HostAccessSpec{Enabled: true, MountPath: "/host"}
	run := &CronDaemonRun{Metadata: Metadata{Name: "run-1", Namespace: "test", UID: "uid-run"}}

	job, err := buildJob(def, run, "completion", map[string]string{labelRole: roleCompletion}, "", minimalJobSpec("busybox:1.36"), map[string]string{"CDJ_ROLE": roleCompletion})
	if err != nil {
		t.Fatal(err)
	}
	pod := job["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if _, ok := pod["volumes"]; ok {
		t.Fatalf("completion unexpectedly received host volume: %#v", pod["volumes"])
	}
}

func TestValidateHostAccessAndCooldown(t *testing.T) {
	s := Spec{
		Schedule:    "0 3 * * *",
		JobTemplate: JobTemplate{Spec: minimalJobSpec("busybox:1.36")},
		HostAccess:  &HostAccessSpec{Enabled: true, MountPath: "/", RecursiveReadOnly: "Nope"},
	}
	if err := validateSpec(s); err == nil {
		t.Fatal("expected invalid host access error")
	}

	s.HostAccess = &HostAccessSpec{Enabled: true, MountPath: "/host", RecursiveReadOnly: "IfPossible"}
	s.TriggerPolicy = &TriggerPolicy{CooldownSeconds: -1}
	if err := validateSpec(s); err == nil {
		t.Fatal("expected invalid cooldown")
	}
	s.TriggerPolicy.CooldownSeconds = 1800
	if err := validateSpec(s); err != nil {
		t.Fatalf("expected valid spec: %v", err)
	}
}
