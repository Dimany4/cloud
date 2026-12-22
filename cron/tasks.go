// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"hanzo.ai/tasks/pkg/sdk/activity"
	"hanzo.ai/tasks/pkg/sdk/temporal"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// taskTimeout bounds a single in-process native task execution.
const (
	taskTimeout        = 2 * time.Hour
	defaultTaskTimeout = 30 * time.Minute
)

// taskSpec is the task.json payload of an in-process cron entry.
// Entries of kindTask execute directly inside the cloud-cron leader process on
// the durable hanzoai/tasks engine — ZERO Kubernetes CronJobs and ZERO ad-hoc
// Job pods are spawned.
type taskSpec struct {
	Task    string          `json:"task"`
	Timeout string          `json:"timeout,omitempty"` // Go duration, default 30m
	Params  json.RawMessage `json:"params,omitempty"`
}

// TaskFunc executes one named in-process cron task and returns a concise
// human-readable receipt summary (recorded in TaskResult, cron-status, and logs).
type TaskFunc func(ctx context.Context, params json.RawMessage) (string, error)

// nativeTasks is the registry of built-in in-process Go task executors.
var (
	taskRegMu   sync.RWMutex
	nativeTasks = map[string]TaskFunc{
		"oci-pull-refresh":  runOCIPullRefresh,
		"sql-backup":        runSQLBackup,
		"kv-backup":         runKVBackup,
		"datastore-backup":  runDatastoreBackup,
		"base-backup":       runBaseBackup,
		"s3-backup":         runS3Backup,
		"git-standby-sync":  runGitStandbySync,
		"git-backup":        runGitBackup,
		"synthetic-qualify": runSyntheticQualify,
	}
)

// lookupTask returns the registered in-process executor for name.
func lookupTask(name string) (TaskFunc, bool) {
	taskRegMu.RLock()
	defer taskRegMu.RUnlock()
	fn, ok := nativeTasks[name]
	return fn, ok
}

// RegisteredTasks returns the sorted names of all in-process task executors.
func RegisteredTasks() []string {
	taskRegMu.RLock()
	defer taskRegMu.RUnlock()
	out := make([]string, 0, len(nativeTasks))
	for k := range nativeTasks {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// activeTasks enforces Forbid concurrency across overlapping schedule ticks or
// manual triggers for in-process tasks on the leader replica.
var (
	activeTaskMu sync.Mutex
	activeTasks  = map[string]struct{}{}
)

func acquireTaskSlot(name string) bool {
	activeTaskMu.Lock()
	defer activeTaskMu.Unlock()
	if _, busy := activeTasks[name]; busy {
		return false
	}
	activeTasks[name] = struct{}{}
	return true
}

func releaseTaskSlot(name string) {
	activeTaskMu.Lock()
	delete(activeTasks, name)
	activeTaskMu.Unlock()
}

func isTaskActive(name string) bool {
	activeTaskMu.Lock()
	defer activeTaskMu.Unlock()
	_, busy := activeTasks[name]
	return busy
}

// RunTaskActivity resolves the entry's current task.json, enforces Forbid
// concurrency, heartbeats the durable engine while executing the registered Go
// handler in-process, and records the outcome into telemetry and cron-status.
// Scheduled ticks are deduplicated cluster-wide by the durable tasks engine
// (tick idempotency key in PostgreSQL), while manual admin triggers can arrive
// on any replica, so RunTaskActivity executes directly on the owning replica.
func RunTaskActivity(ctx context.Context, in EntryInput) (TaskResult, error) {
	out, err := runTask(ctx, in)
	made := out.Summary
	if made == "" {
		made = out.Task
	}
	report("task", in.Name, made, err)
	record(ctx, "task", in.Name, made, err)
	return out, err
}

func runTask(ctx context.Context, in EntryInput) (TaskResult, error) {
	e, err := activityKube().getEntry(ctx, in.Name)
	if err != nil {
		return TaskResult{}, err
	}
	if e.Kind != kindTask {
		return TaskResult{}, fmt.Errorf("cron entry %q is not a task", in.Name)
	}
	name := strings.TrimSpace(e.Task.Task)
	fn, ok := lookupTask(name)
	if !ok {
		return TaskResult{Task: name}, temporal.NewError(
			fmt.Sprintf("task %q: unknown in-process task %q", in.Name, name), "UnknownTask", true)
	}
	if !acquireTaskSlot(in.Name) {
		return TaskResult{Task: name, Summary: "(skipped: previous run still active)"}, nil
	}
	defer releaseTaskSlot(in.Name)

	timeout := defaultTaskTimeout
	if e.Task.Timeout != "" {
		if d, perr := time.ParseDuration(e.Task.Timeout); perr == nil && d > 0 {
			timeout = d
		}
	}
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Heartbeat periodically so long-running in-process backups never trip
	// HeartbeatTimeout on the durable tasks worker.
	hbInterval := activityPace().watch
	if hbInterval <= 0 || hbInterval > 30*time.Second {
		hbInterval = 30 * time.Second
	}
	stopHB := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(hbInterval)
		defer t.Stop()
		for {
			select {
			case <-stopHB:
				return
			case <-tctx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()

	summary, runErr := fn(tctx, e.Task.Params)
	close(stopHB)
	<-hbDone

	if runErr != nil {
		return TaskResult{Task: name, Summary: summary}, temporal.NewError(
			fmt.Sprintf("task %s failed: %v", name, runErr), "TaskRan", true)
	}
	return TaskResult{Task: name, Summary: summary}, nil
}

// reapFinishedCronJobs deletes terminal (Complete or Failed) Kubernetes Jobs
// carrying cron.hanzo.ai/name older than olderThan so legacy/external Job pods
// never pile up in the cluster namespace.
func reapFinishedCronJobs(ctx context.Context, olderThan time.Duration) (int, error) {
	cs := activityKube().kubeClient()
	if cs == nil {
		return 0, nil
	}
	ns := kubeNamespace()
	jobs, err := cs.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{
		LabelSelector: nameLabel,
	})
	if err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-olderThan)
	policy := metav1.DeletePropagationBackground
	deleted := 0
	for _, j := range jobs.Items {
		if !isTerminalJob(&j) {
			continue
		}
		finishedAt := jobFinishedAt(&j)
		if !finishedAt.IsZero() && finishedAt.After(cutoff) {
			continue
		}
		if derr := cs.BatchV1().Jobs(ns).Delete(ctx, j.Name, metav1.DeleteOptions{
			PropagationPolicy: &policy,
		}); derr == nil {
			deleted++
		}
	}
	return deleted, nil
}

func isTerminalJob(j *batchv1.Job) bool {
	return j.Status.CompletionTime != nil || jobFailed(j)
}

func jobFinishedAt(j *batchv1.Job) time.Time {
	if j.Status.CompletionTime != nil {
		return j.Status.CompletionTime.Time
	}
	for _, c := range j.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == "True" && !c.LastTransitionTime.IsZero() {
			return c.LastTransitionTime.Time
		}
	}
	return j.CreationTimestamp.Time
}
