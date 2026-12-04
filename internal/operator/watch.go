package operator

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/woojuhee/cron-daemon-job/internal/kube"
)

type watchTarget struct {
	name string
	path string // collection path, may already carry a query string
}

func (r *Runner) watchTargets() []watchTarget {
	crd := fmt.Sprintf("/apis/%s/%s", group, version)
	jobs := "/apis/batch/v1"
	if r.Namespace != "" {
		crd += "/namespaces/" + r.Namespace
		jobs += "/namespaces/" + r.Namespace
	}
	return []watchTarget{
		{"crondaemonjobs", crd + "/" + jobPlural},
		{"crondaemonruns", crd + "/" + runPlural},
		// Only Jobs created by this operator carry the name label.
		{"jobs", jobs + "/jobs?labelSelector=" + kube.Q(labelName)},
	}
}

func withQuery(path, q string) string {
	if strings.Contains(path, "?") {
		return path + "&" + q
	}
	return path + "?" + q
}

// watchLoop keeps one watch stream open and calls notify whenever an object
// changes. It never reads object contents: the reconcile it triggers lists
// the current state, so a missed or duplicated event cannot corrupt anything.
func (r *Runner) watchLoop(ctx context.Context, w watchTarget, notify func()) {
	rv := ""
	first := true
	for ctx.Err() == nil {
		if rv == "" {
			var list struct {
				Metadata struct {
					ResourceVersion string `json:"resourceVersion"`
				} `json:"metadata"`
			}
			if _, _, err := r.K.Do(http.MethodGet, withQuery(w.path, "limit=1"), nil, &list); err != nil {
				log.Printf("watch %s: list: %v", w.name, err)
				sleepCtx(ctx, 10*time.Second)
				continue
			}
			rv = list.Metadata.ResourceVersion
			if !first {
				// Events may have been missed while the stream was down.
				notify()
			}
			first = false
		}
		expired := false
		err := r.K.Watch(ctx, withQuery(w.path, "watch=true&allowWatchBookmarks=true&timeoutSeconds=300&resourceVersion="+kube.Q(rv)), func(ev kube.WatchEvent) {
			switch ev.Type {
			case "BOOKMARK":
				if v := ev.Object.Metadata.ResourceVersion; v != "" {
					rv = v
				}
			case "ERROR":
				// Typically 410 Gone: the resourceVersion is too old.
				expired = true
			default:
				if v := ev.Object.Metadata.ResourceVersion; v != "" {
					rv = v
				}
				notify()
			}
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Printf("watch %s: %v", w.name, err)
			rv = ""
			sleepCtx(ctx, 5*time.Second)
			continue
		}
		if expired {
			rv = ""
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
