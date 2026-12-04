package operator

type CronDaemonJobList struct {
	Items []CronDaemonJob `json:"items"`
}

type CronDaemonRunList struct {
	Items []CronDaemonRun `json:"items"`
}

type CronDaemonJob struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Metadata   Metadata       `json:"metadata"`
	Spec       Spec           `json:"spec"`
	Status     map[string]any `json:"status,omitempty"`
}

type CronDaemonRun struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Metadata   Metadata       `json:"metadata"`
	Spec       RunSpec        `json:"spec"`
	Status     map[string]any `json:"status,omitempty"`
}

type Metadata struct {
	Name              string            `json:"name"`
	GenerateName      string            `json:"generateName,omitempty"`
	Namespace         string            `json:"namespace"`
	UID               string            `json:"uid"`
	Generation        int64             `json:"generation,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
}

type Spec struct {
	Schedule                string              `json:"schedule"`
	TimeZone                string              `json:"timeZone,omitempty"`
	NodeSelector            map[string]string   `json:"nodeSelector,omitempty"`
	OnlyReady               *bool               `json:"onlyReady,omitempty"`
	StartingDeadlineSeconds *int64              `json:"startingDeadlineSeconds,omitempty"`
	JobTemplate             JobTemplate         `json:"jobTemplate"`
	CompletionTemplate      *CompletionTemplate `json:"completionTemplate,omitempty"`
	HostAccess              *HostAccessSpec     `json:"hostAccess,omitempty"`
	TriggerPolicy           *TriggerPolicy      `json:"triggerPolicy,omitempty"`
	// Probes are scheduled Jobs that decide whether a run should start.
	Probes []ProbeSpec `json:"probes,omitempty"`
	// RunHistoryLimit is how many finished CronDaemonRuns to keep per definition.
	// Unset means defaultRunHistoryLimit; 0 keeps every run.
	RunHistoryLimit *int64 `json:"runHistoryLimit,omitempty"`
}

// ProbeSpec runs JobTemplate on Schedule (in the definition's timeZone). A
// probe that succeeds with a non-empty termination message starts a run.
type ProbeSpec struct {
	Name        string      `json:"name"`
	Schedule    string      `json:"schedule"`
	JobTemplate JobTemplate `json:"jobTemplate"`
}

type TriggerPolicy struct {
	// CooldownSeconds applies only when a CronDaemonRun has a non-empty
	// trigger.fingerprint. Schedule/manual runs without a fingerprint are unaffected.
	CooldownSeconds int64 `json:"cooldownSeconds,omitempty"`
}

// HostAccessSpec is an opt-in, worker-only host filesystem view.
// When enabled, the operator mounts the node root filesystem (/) read-only
// into the first worker container. The operator never grants privileged mode.
type HostAccessSpec struct {
	Enabled           bool   `json:"enabled,omitempty"`
	MountPath         string `json:"mountPath,omitempty"`
	RecursiveReadOnly string `json:"recursiveReadOnly,omitempty"`
}

// JobTemplate contains a Kubernetes batch/v1 JobSpec. The operator only adds
// its own labels/context environment variables and pins worker jobs to a node.
type JobTemplate struct {
	Spec map[string]any `json:"spec"`
}

type CompletionTemplate struct {
	// AllFinished (default): run after every worker is terminal, even if some failed.
	// AllSucceeded: run only when every worker succeeded.
	Policy string         `json:"policy,omitempty"`
	Spec   map[string]any `json:"spec"`
}

type RunSpec struct {
	JobRef  string      `json:"jobRef"`
	Trigger RunTrigger  `json:"trigger,omitempty"`
	Targets *RunTargets `json:"targets,omitempty"`
}

type RunTrigger struct {
	Type        string `json:"type,omitempty"`
	Source      string `json:"source,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	FiredAt     string `json:"firedAt,omitempty"`
}

type RunTargets struct {
	// Nodes narrows the CronDaemonJob's nodeSelector. It never expands beyond it.
	Nodes []string `json:"nodes,omitempty"`
}

type NodeList struct {
	Items []Node `json:"items"`
}

type Node struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Unschedulable bool `json:"unschedulable"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
}

type JobList struct {
	Items []Job `json:"items"`
}

type Job struct {
	Metadata struct {
		Name              string            `json:"name"`
		Labels            map[string]string `json:"labels"`
		CreationTimestamp string            `json:"creationTimestamp"`
	} `json:"metadata"`
	Spec struct {
		Template struct {
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
	Status struct {
		Succeeded  int32 `json:"succeeded"`
		Failed     int32 `json:"failed"`
		Active     int32 `json:"active"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
}
