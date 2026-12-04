package operator

import (
	"fmt"
	"log"
	"net/http"
	"sort"
)

const defaultRunHistoryLimit = 10

func runHistoryLimit(s Spec) int64 {
	if s.RunHistoryLimit == nil {
		return defaultRunHistoryLimit
	}
	return *s.RunHistoryLimit
}

// pruneRuns deletes the oldest finished runs of each definition beyond its
// runHistoryLimit. Runs still in progress are never counted or deleted.
// Jobs are owned by their run, so Kubernetes garbage-collects them with it.
func (r *Runner) pruneRuns(defs []CronDaemonJob, runs []CronDaemonRun) {
	for i := range defs {
		def := &defs[i]
		limit := runHistoryLimit(def.Spec)
		if limit <= 0 {
			continue
		}
		var done []CronDaemonRun
		for _, run := range runs {
			if run.Metadata.Namespace == def.Metadata.Namespace && run.Spec.JobRef == def.Metadata.Name &&
				isTerminalPhase(fmt.Sprint(run.Status["phase"])) {
				done = append(done, run)
			}
		}
		if int64(len(done)) <= limit {
			continue
		}
		// Newest first; RFC3339 UTC timestamps sort lexically.
		sort.Slice(done, func(a, b int) bool {
			if done[a].Metadata.CreationTimestamp != done[b].Metadata.CreationTimestamp {
				return done[a].Metadata.CreationTimestamp > done[b].Metadata.CreationTimestamp
			}
			return done[a].Metadata.Name > done[b].Metadata.Name
		})
		for _, old := range done[limit:] {
			path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s", group, version, old.Metadata.Namespace, runPlural, old.Metadata.Name)
			code, _, err := r.K.Do(http.MethodDelete, path, nil, nil)
			if err != nil && code != http.StatusNotFound {
				log.Printf("CronDaemonRun %s/%s: prune: %v", old.Metadata.Namespace, old.Metadata.Name, err)
				continue
			}
			log.Printf("pruned CronDaemonRun %s/%s (runHistoryLimit=%d)", old.Metadata.Namespace, old.Metadata.Name, limit)
		}
	}
}
