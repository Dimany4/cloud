package platform

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/k8s"
	"hanzo.ai/cloud/sdk"
	mintid "hanzo.ai/cloud/sdk/mint"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"zap-proto.io/zip"
)

// job.go — a queued workflow job becomes one runner.
//
// The forge and GitHub each say when a job is queued, and that one delivery
// becomes one Job here: a runner that registers for that job, takes it, and
// exits. Capacity is therefore the cluster's, not a fixed pool's, and an idle
// fleet costs nothing. A GitHub delivery that starts no runner is picked up by
// the queue loop (queue.go).
//
// Platform holds the cluster and nothing about either provider. GitHub's
// just-in-time configuration is minted by the receiver that verified the
// delivery and arrives here as a value in the event. A Factory runner is its
// org's: it registers with the runner credential held for the org the job bills
// to (broker.go), and no event carries one.

const (
	// runnerImageEnv is an optional cluster-manifest image pin when no live
	// admin.hanzo.ai platform setting overrides RunnerImage. When both are
	// unset, defaultRunnerImage is used out of the box.
	runnerImageEnv = "RUNNER_IMAGE"
	// The runner image may live on either registry, so the Job carries both.
	ghcrPullSecret = "ghcr-secret"
	ociPullSecret  = "oci-hanzo-ai"
	// runnerPriorityClass ranks a runner below every serving workload, so a
	// build waits for capacity rather than taking it from a customer.
	runnerPriorityClass = "hanzo-ci"
	// deployPriorityClass is a platform job whose labels say deploy
	// (deploy-linux-amd64): a site going live. It is still below every serving
	// workload, and above every other runner, so it is placed first when a node
	// frees and may evict a test shard for one (universe infra/k8s/priority).
	deployPriorityClass = "hanzo-deploy"
	deployPart          = "deploy"
	// deployOrg is the one org whose jobs may take deployPriorityClass: the
	// reserved SuperAdmin org (owner == "admin"). A label is the job author's to
	// write, and the class preempts every other runner.
	deployOrg = "admin"
	// runnerDeadline bounds one job in seconds: three hours, the limit the
	// runner holds (act_runner's default) and the forge holds ([actions]
	// ENDLESS_TASK_TIMEOUT in universe's hanzo-git values). A job past it is
	// dead, and the pod goes with it. cloud's gate, the longest job, runs 1h40m
	// on a node of its own.
	runnerDeadline = int64(3 * 60 * 60)
	// How a forge runner polls the forge. The forge's own limit on a request is Cloudflare's
	// 100 s; 30 s covers a forge answering slowly under load, which the runner's default 5 s did not.
	runnerFetchTimeout     = "30s"
	runnerFetchInterval    = "6s"
	runnerFetchIntervalMax = "15s"
	// runnerTTL keeps a finished Job for its log, then lets it go.
	runnerTTL = int64(600)
	// cleanupTimeout bounds the delete of a Job a launch made and could not
	// finish, which runs past the launch's own context.
	cleanupTimeout = 30 * time.Second
)

// safeLabel is what a runner label or a repository segment may be. It is an
// INPUT guard — it keeps anything a provider sends from reaching a shell or a
// Job name unquoted — and it deliberately admits `_`, because a repository may
// carry one and refusing the repo is not ours to do.
//
// It is NOT the Kubernetes alphabet, which is the mistake the old comment here
// invited by calling it "the same alphabet a hostname allows": a hostname has no
// underscore, and neither does an object name. Composing a name straight from
// this alphabet produced `runner-factory-hanzoai_extension-3903`, which the API
// server refuses outright — so every repository with `_` in its name could never
// launch a runner and 500'd its webhook. [cloud.RunnerName] maps the repository
// onto the object alphabet — mapping rather than refusing, because the name is an
// ADDRESS this code chooses, and the job id that follows keeps it unique.
var safeLabel = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// safeSegment is a name that is one segment of a path: a label that is neither `.` nor `..`. An org
// is a segment of the path its runner credential is read from, and a repository of the Job's, so a
// name that climbs out of its segment is refused where it is read.
func safeSegment(s string) bool { return safeLabel.MatchString(s) && s != "." && s != ".." }

// forgeRunnerLabels maps the labels a Factory workflow job requested to the
// `<label>:host` entries the ephemeral Kata runner advertises. Standard Ubuntu
// 24.04 / Linux amd64 jobs (`linux-amd64`, `ubuntu-24.04`, `ubuntu-latest`)
// advertise all three standard Ubuntu 24.04 labels out of the box so workflows
// targeting `runs-on: ubuntu-24.04` or `ubuntu-latest` match ephemeral Kata
// runners cleanly without retired static runners or env-var configuration.
// Specialized labels (build, deploy, arm64, gpu) stay scoped to what was asked.
func forgeRunnerLabels(requested []string) []string {
	var out []string
	seen := make(map[string]bool, len(requested)+3)
	add := func(label string) {
		entry := label + ":host"
		key := strings.ToLower(entry)
		if !seen[key] {
			seen[key] = true
			out = append(out, entry)
		}
	}
	standardUbuntu := false
	for _, l := range requested {
		add(l)
		switch strings.ToLower(strings.TrimSpace(l)) {
		case "linux-amd64", "ubuntu-24.04", "ubuntu-latest":
			standardUbuntu = true
		}
	}
	if standardUbuntu {
		add("linux-amd64")
		add("ubuntu-24.04")
		add("ubuntu-latest")
	}
	return out
}

// runnerNode is the architecture a job's labels name, linux-amd64 or
// linux-arm64. A job that names none runs on either node. macOS and Windows
// have no node here and are refused ([cloud.Podless]). Labels are read in any
// case, as GitHub matches them: its own runners answer to X64 and ARM64.
func runnerNode(labels []string) (string, error) {
	arch := ""
	for _, l := range labels {
		if cloud.Podless(l) {
			return "", fmt.Errorf("runner: label %q names a platform with no node in this cluster", l)
		}
		for part := range strings.SplitSeq(strings.ToLower(l), "-") {
			switch part {
			case "arm64", "aarch64":
				arch = "arm64"
			case "amd64", "x64", "x86_64":
				arch = "amd64"
			}
		}
	}
	return arch, nil
}

// runnerPriority is the priority class of org's job with these labels: a
// platform deploy job's above every other runner, every other job's hanzo-ci. A
// deploy part is read as the architecture is, a part between hyphens in any
// case, and only for deployOrg.
func runnerPriority(org string, labels []string) string {
	if org != deployOrg {
		return runnerPriorityClass
	}
	for _, l := range labels {
		for part := range strings.SplitSeq(strings.ToLower(l), "-") {
			if part == deployPart {
				return deployPriorityClass
			}
		}
	}
	return runnerPriorityClass
}

// errRunnerLocalMode reports that the process is running locally (outside a
// Kubernetes cluster) with no RunnerNamespace configured in live platform settings.
var errRunnerLocalMode = errors.New("runner: local execution mode (not in a Kubernetes cluster and no runnerNamespace configured)")

// runnerNamespace resolves the Kubernetes namespace for ephemeral CI runner
// Jobs without requiring any operational environment variable:
//   - live admin.hanzo.ai PlatformSettings.RunnerNamespace when set in hanzo-sql,
//   - "hanzo-ci" automatically when running in a Kubernetes cluster
//     (KUBERNETES_SERVICE_HOST present),
//   - errRunnerLocalMode when running locally outside Kubernetes.
func runnerNamespace(ctx context.Context, s *cloud.Service[state]) (string, error) {
	cfg, _, _, err := effectivePlatformSettings(ctx, s)
	if err != nil {
		return "", fmt.Errorf("runner namespace: %w", err)
	}
	if cfg.RunnerNamespace != "" {
		return cfg.RunnerNamespace, nil
	}
	return "", errRunnerLocalMode
}

// exposeJob publishes the launcher on the plane, for the process that verified
// a delivery when platform is not the one that received it.
func exposeJob() {
	cloud.Plane().Post("/platform/job",
		func(ctx context.Context, in *client.JobIn) (*client.Launched, error) {
			who := cloud.Who(ctx)
			if who.Org == "" {
				return nil, zip.ErrForbidden("platform job: org required")
			}
			s := mounted
			if s == nil {
				return nil, zip.Errorf(503, "platform job: platform not mounted")
			}
			name, err := launch(s, ctx, cloud.JobEvent{
				Org: who.Org, Provider: in.Provider, Repo: in.Repo, ID: in.ID,
				Labels: in.Labels, URL: in.URL, Token: in.Token, Try: in.Try,
			})
			if err != nil {
				// A full cluster, or one with no node of the job's architecture, is
				// 429; a GitHub job is started by the queue loop once a node has room for
				// it, a Factory job by its delivery sent again.
				if errors.Is(err, cloud.ErrRunnerCapacity) {
					return nil, zip.Errorf(429, "platform job: %v", err)
				}
				// A job the Factory pairs no runner for is not started now or later: 422.
				if errors.Is(err, cloud.ErrRunnerRefused) {
					return nil, zip.Errorf(422, "platform job: %v", err)
				}
				return nil, err
			}
			return &client.Launched{Job: name}, nil
		},
		zip.WithOperationID(client.PlatformJob),
		zip.WithSummary("Run one queued workflow job on a runner that lives for it"))
}

// runnerRuntimeClass checks the same Kata handler required for build Jobs.
func runnerRuntimeClass(ctx context.Context, k *k8sClient) (string, error) {
	rc, err := resolveSandboxRuntime(ctx, k, runnerRuntimeEnv)
	if err != nil {
		return "", fmt.Errorf("runner: %w", err)
	}
	return rc, nil
}

// The registration is a credential: whoever holds it can register a runner and
// take the owner's jobs. So it rides a Secret named for the Job and owned by it —
// garbage-collected with the Job — and the pod reads it by reference. Nothing in
// the Job object carries it, so `get job` shows no credential. A Factory runner's
// is the org's runner credential, which only the pod's broker mounts (broker.go).
func registration(name, secret string) map[string]any {
	return map[string]any{"name": name, "valueFrom": map[string]any{
		"secretKeyRef": map[string]any{"name": secret, "key": "token"},
	}}
}

// runnerSecret writes the credential beside its Job, as Secret name. It is
// created after the Job, because the owner reference needs the Job's uid; a pod
// that starts first waits in CreateContainerConfigError and the kubelet retries
// once it exists. The name is the Job's own (registrationName), so a former
// runner's Secret the garbage collector has not reached yet is never this one.
func runnerSecret(ctx context.Context, k *k8sClient, ns, name string, job *unstructured.Unstructured, token string) error {
	secret := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"labels":    map[string]any{"hanzo.ai/managed-by": "platform"},
			"ownerReferences": []any{map[string]any{
				"apiVersion": "batch/v1", "kind": "Job",
				"name": job.GetName(), "uid": string(job.GetUID()),
				"blockOwnerDeletion": true,
			}},
		},
		"type":       "Opaque",
		"stringData": map[string]any{"token": token},
	}}
	if _, err := k.dyn.Resource(secretsGVR).Namespace(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("runner: registration secret: %w", err)
	}
	return nil
}

// registrationName is the name of runner Job name's registration Secret: the
// Job's name and a random part, one Secret to one Job.
func registrationName(name string) string { return strings.ReplaceAll(mintid.ID(name), "_", "-") }

// forgeURL is where a Factory runner registers: the Factory this deployment dials (forgeHost, from
// forge.Host), never an address that came with a job.
func forgeURL() (string, error) {
	if forgeHost == "" || strings.Contains(forgeHost, "/") {
		return "", fmt.Errorf("runner: no Factory host to register with")
	}
	return "https://" + forgeHost, nil
}

// launch creates the Job for one queued workflow job and answers its name.
func launch(s *cloud.Service[state], ctx context.Context, ev cloud.JobEvent) (string, error) {
	if forgeProvider(ev.Provider) {
		owner, _, _ := strings.Cut(ev.Repo, "/")
		if err := runnerPaired(ctx, s, ev.Org, owner); err != nil {
			if firstRefusal(ev.Org, owner) {
				s.Log.Warn("forge runner refused: no pair", "org", ev.Org, "namespace", owner, "err", err)
			}
			return "", err
		}
	}
	k := s.State.k8s
	if err := k.ready(); err != nil {
		return "", err
	}
	cfg, _, _, err := effectivePlatformSettings(ctx, s)
	if err != nil {
		return "", fmt.Errorf("runner settings: %w", err)
	}
	image := cfg.RunnerImage
	if image == "" {
		image = defaultRunnerImage
	}
	ns, err := runnerNamespace(ctx, s)
	if err != nil {
		return "", err
	}
	arch, err := runnerNode(ev.Labels)
	if err != nil {
		return "", err
	}
	owner, repo, ok := strings.Cut(ev.Repo, "/")
	if !ok || !safeSegment(owner) || !safeSegment(repo) || ev.ID <= 0 || ev.Try < 0 {
		return "", fmt.Errorf("runner: malformed job coordinate")
	}
	for _, l := range ev.Labels {
		if !safeLabel.MatchString(l) {
			return "", fmt.Errorf("runner: malformed label")
		}
	}
	if !forgeProvider(ev.Provider) && strings.TrimSpace(ev.Token) == "" {
		return "", fmt.Errorf("runner: no registration for the job")
	}
	name := cloud.RunnerName(ev.Provider, repo, ev.ID, ev.Try)
	secret := registrationName(name)
	var env []any
	credential := ev.Token // a GitHub runner's one-use configuration, or a forge runner's runner credential held for its org
	registered := name     // what the runner calls itself to the forge
	switch ev.Provider {
	case "factory", "forge":
		if len(ev.Labels) == 0 {
			return "", fmt.Errorf("runner: a forge job needs labels")
		}
		// The runner presents the org's credential to the Factory this deployment dials, and to no address
		// a caller names: the URL on the event is not read.
		var err error
		if ev.URL, err = forgeURL(); err != nil {
			return "", err
		}
		// A runner is the org's, started with the runner credential its owner holds for the org, and with none there is
		// no runner: no platform pool takes the job in its place.
		if credential, err = s.State.runnerCredential(ctx, ev.Org); err != nil {
			return "", fmt.Errorf("runner: %w", err)
		}
		if registered, err = runnerName(name); err != nil {
			return "", err
		}
		labels := forgeRunnerLabels(ev.Labels)
		// The names are the ones the runner image's entrypoint reads (git-runner), and the
		// Factory organization the runner is registered for is the owner of the repository.
		env = []any{
			map[string]any{"name": "GIT_INSTANCE_URL", "value": ev.URL},
			map[string]any{"name": "GIT_RUNNER_LABELS", "value": strings.Join(labels, ",")},
			map[string]any{"name": "GIT_RUNNER_OWNER", "value": owner},
			map[string]any{"name": "GIT_TERMINAL_PROMPT", "value": "0"},
			// A forge that answers a poll after the runner stopped waiting has already assigned
			// the task the runner then never hears of. These stop the runner giving up early
			// and polling a loaded forge every 2 s (git-runner config.go).
			map[string]any{"name": "RUNNER_FETCH_TIMEOUT", "value": runnerFetchTimeout},
			map[string]any{"name": "RUNNER_FETCH_INTERVAL", "value": runnerFetchInterval},
			map[string]any{"name": "RUNNER_FETCH_INTERVAL_MAX", "value": runnerFetchIntervalMax},
		}
	case "github":
		env = []any{
			registration("RUNNER_JITCONFIG", secret),
			map[string]any{"name": "GIT_TERMINAL_PROMPT", "value": "0"},
		}
	default:
		return "", fmt.Errorf("runner: unknown provider %q", ev.Provider)
	}
	nameVar := "RUNNER_NAME" // a GitHub runner's own
	if forgeProvider(ev.Provider) {
		nameVar = "GIT_RUNNER_NAME"
	}
	env = append(env, map[string]any{"name": nameVar, "value": registered})
	runtimeClass, err := runnerRuntimeClass(ctx, k)
	if err != nil {
		return "", err
	}
	// One delivery becomes one runner, and a runner's memory is its node's, so a
	// runner starts only where the namespace's quota and a node's room hold it
	// (capacity.go), and one launch at a time decides that (admitting). A refused
	// job stays queued, and starts once room frees: GitHub's by the queue loop, the
	// Factory's by its delivery sent again.
	nd := need{arch: arch, accel: runnerAccel(ev.Labels)}
	priority := runnerPriority(ev.Org, ev.Labels)
	work := workload(ev.Provider, ev.Repo, ev.Labels)
	var tolerations []any
	for _, t := range runnerTolerations() {
		tolerations = append(tolerations, t.render())
	}
	annotations := map[string]any{
		"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
		workloadAnnotation: work,
		orgAnnotation:      ev.Org,
	}
	container := map[string]any{
		"name":            "runner",
		"image":           image,
		"env":             env,
		"securityContext": hardenedContainerSecurityContext(runnerUID, runnerGID),
	}
	job := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"labels": map[string]any{
				"hanzo.ai/org":        ev.Org,
				"hanzo.ai/managed-by": "platform",
				"hanzo.ai/runner":     ev.Provider,
			},
			// What the job bills to: the org, and the owner and job on the Factory that asked
			// for it. A runner has no other owner and no unbilled pool exists.
			"annotations": map[string]any{
				"hanzo.ai/billed-org": ev.Org,
				"hanzo.ai/job":        ev.Provider + "/" + ev.Repo + "/" + strconv.FormatInt(ev.ID, 10),
			},
		},
		"spec": map[string]any{
			// No retry. GitHub's just-in-time registration is single-use, so a
			// retried pod holds a slot it cannot use; a failed runner frees its
			// slot, and the queue loop starts a fresh one while its job is queued.
			"backoffLimit":            int64(0),
			"activeDeadlineSeconds":   runnerDeadline,
			"ttlSecondsAfterFinished": runnerTTL,
			"template": map[string]any{
				// The cluster autoscaler drains a node it reads as idle, runner and
				// all. A runner evicted mid-job leaves the forge holding a task
				// nobody will finish until ENDLESS_TASK_TIMEOUT, three hours later
				// (cloud's runs on 2026-10-30 lost their gate and unit jobs so, to
				// TaintManagerEviction). A runner keeps its node until it ends.
				//
				// The workload, org and arch are what the usage sampler records the
				// runner's peak under (usage.go).
				"metadata": map[string]any{
					"labels":      map[string]any{"hanzo.ai/runner": ev.Provider, "hanzo.ai/org": ev.Org},
					"annotations": annotations,
				},
				"spec": map[string]any{
					"restartPolicy":                "Never",
					"runtimeClassName":             runtimeClass,
					"hostNetwork":                  false,
					"hostPID":                      false,
					"hostIPC":                      false,
					"securityContext":              hardenedPodSecurityContext(runnerUID, runnerGID, true),
					"priorityClassName":            priority,
					"tolerations":                  tolerations,
					"automountServiceAccountToken": false,
					"imagePullSecrets": []any{
						map[string]any{"name": ghcrPullSecret},
						map[string]any{"name": ociPullSecret},
					},
					"containers": []any{container},
				},
			},
		},
	}}
	pod := podSpec(job.Object)
	var broker map[string]any // a forge runner's credential container
	if forgeProvider(ev.Provider) {
		if broker, err = addRunnerBroker(pod, image, secret, ev); err != nil {
			return "", err
		}
	}
	selector := map[string]any{microVMNodeLabelFor(runtimeClass): "true"}
	if arch != "" {
		selector["kubernetes.io/arch"] = arch
	}
	pod["nodeSelector"] = selector
	// An org's launch counts as its demand while it runs, and as its waiting
	// when refused for room, on the architecture the refusal binds it to
	// (waitsOn, view.share). A deploy runner is the platform's: it holds no
	// org's share and is no org's demand.
	deploy := priority == deployPriorityClass
	if !deploy {
		defer s.State.demand.enter(ev.Org)()
	}
	err = admitting(s, ctx, func(ctx context.Context) error {
		pick, v, err := admitRunner(s, ctx, ns, ev, nd, priority, work)
		if err != nil {
			return err
		}
		annotations[archAnnotation] = pick.arch
		// The CPU request is what the workload used before and its limit what the
		// namespace and the node allow; the memory request is the limit, the
		// microVM's whole size (capacity.go size).
		container["resources"] = pick.shape.resources()
		if broker != nil {
			broker["resources"] = brokerShape(v.bounds).resources()
		}
		pin(pod, pick.node)
		k8s.AvoidPressure(pod)
		// The lease is asked again as the Job is made: a process that stalled
		// since it read the cluster may have lost it to one admitting now.
		if err := s.Coord.Lead(queueLease).Hold(ctx); err != nil {
			return fmt.Errorf("%w: runners are admitted by the replica that holds %s", errElsewhere, queueLease)
		}
		if err := microVMOnly(pod); err != nil {
			return fmt.Errorf("runner: %w", err)
		}
		created, err := k.dyn.Resource(jobsGVR).Namespace(ns).Create(ctx, job, metav1.CreateOptions{})
		if err != nil {
			// A quota on Jobs themselves (count/jobs.batch) refuses here, and is
			// capacity like any other: the job waits its turn.
			if apierrors.IsForbidden(err) && strings.Contains(err.Error(), "exceeded quota") {
				return fmt.Errorf("%w: %v", errTooManyRunners, err)
			}
			return err
		}
		if err := runnerSecret(ctx, k, ns, secret, created, credential); err != nil {
			// A Job without its credential would start a runner that cannot
			// register; it goes, and with it the name a later launch needs. ctx
			// may be what ended (the lease lost, the caller gone), so the delete
			// runs on its own; a Job it cannot delete is reaped (stranded).
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			defer cancel()
			if derr := deleteJob(dctx, k, ns, name, created.GetUID()); derr != nil {
				s.Log.Error("runner: Job without its registration not deleted", "runner", name, "err", derr)
			}
			return err
		}
		if !deploy {
			serves(s, ctx, ev.Org, pick.arch)
		}
		if !forgeProvider(ev.Provider) {
			contends(s, ctx, ev.Provider, "") // a provider served one job at a time may have more behind it
		}
		// The runner takes the oldest job of its pool its labels cover, which may
		// be another repository's than the one that queued it.
		s.Log.Info("runner launched", "org", ev.Org, "provider", ev.Provider, "repo", ev.Repo, "queued", ev.ID, "name", name,
			"workload", work, "node", pick.node, "arch", pick.arch, "accelerator", nd.accel, "priority", priority,
			"cpu", milli(pick.shape.req.cpu), "memory", binary(pick.shape.req.mem),
			"cpu_limit", milli(pick.shape.lim.cpu), "memory_limit", binary(pick.shape.lim.mem),
			"memory_max", binary(pick.shape.lim.mem+v.runtime.overhead.mem),
			"sized_by_runs", pick.runs, "score", fmt.Sprintf("%.3f", pick.score), "metrics", v.metrics,
			"limit_clamped_by", pick.clamped)
		return nil
	})
	if err != nil {
		if errors.Is(err, errTooManyRunners) {
			if !deploy {
				waits(s, ctx, ev.Org, waitsOn(err, arch))
			}
			if !forgeProvider(ev.Provider) && !errors.Is(err, errShare) && !errors.Is(err, errElsewhere) {
				contends(s, ctx, ev.Provider, waitsOn(err, arch)) // refused for room, not for its org's share or the lease
			}
			s.Log.Info("runner deferred", "org", ev.Org, "provider", ev.Provider, "repo", ev.Repo, "queued", ev.ID, "err", err)
		}
		return "", err
	}
	return name, nil
}
