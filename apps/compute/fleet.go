// fleet.go — BYO ("bring your own") compute: the operator's OWN machines that
// dialed IN via `hanzo link`, as opposed to the DOKS/DigitalOcean machines
// Visor provisions. A BYO worker is an outbound agent behind NAT: it can't be
// listed by Visor (Visor never provisioned it), so its presence lives as a
// heartbeating standalone activity in the org's `fleet` namespace of the durable
// engine. This file reads that registry and folds it into the SAME machineView /
// gpuView the console already renders, tagged provider="byo", so the existing
// Machines and GPUs pages light up for free — no parallel UI. It also serves the
// raw list at GET /v1/compute/fleet/workers.
//
// Registration is written by the CLI over the public engine surface
// (POST /v1/workflow/namespaces/fleet/activities + heartbeat) — this subsystem only
// READS, and only ever the caller's own tenant (principal.Org → org shard).
//
// That surface belongs to the WORKFLOW app, and the engine behind it is per-process
// (durable.go), so the registry is not in visor's address space at all: the read
// crosses to workflow over ZAP on its unix socket (allActivitiesForOrg). Opening a
// local engine here is what made an online, heartbeating GPU read as no fleet.

package compute

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/client/workflow"
	"hanzo.ai/cloud/samples"
	"hanzo.ai/cloud/sdk"
	tasks "hanzo.ai/tasks/pkg/tasks"
	"zap-proto.io/zip"
)

// fleetNamespace is the tasks namespace a BYO worker registers its presence in.
// gpu-jobs (the work queue it claims from) is a SEPARATE namespace — presence and
// work never mix.
const fleetNamespace = "fleet"

// byoLiveWindow bounds heartbeat freshness: a worker whose last heartbeat is older
// is reported offline. ~1.5× the CLI's default 60s heartbeat so one missed beat
// does not flap it offline.
const byoLiveWindow = 90 * time.Second

// byoGPU is one accelerator reported by nvidia-smi on the connecting machine.
type byoGPU struct {
	// Name is the card's model exactly as its own tooling named it ("NVIDIA
	// GB10"), never normalized — an operator matches what they see here against
	// what nvidia-smi tells them on the box.
	Name string `json:"name"`
	// MemoryTotal is the card's VRAM in the units the host reported it in
	// ("122880 MiB") — a display string, not a byte count. On a unified part it is
	// the shared CPU/GPU pool, so it is not memory reserved for the GPU.
	MemoryTotal string `json:"memoryTotal,omitempty"` // VRAM (or unified pool), e.g. "122880 MiB"
	// Arch is the card's native compile target ("gfx1151"), which is what a kernel
	// has to be built for. AMD reports one; NVIDIA cards leave it empty.
	Arch string `json:"arch,omitempty"` // native target, e.g. "gfx1151"
	// Unified reports that CPU and GPU share one memory pool (an APU or SoC), so
	// MemoryTotal is not private to the GPU and the host competes for it.
	Unified bool `json:"unified,omitempty"` // unified CPU/GPU memory pool (APU / SoC)
}

// engineAdvertisement is a hanzo-engine model server a BYO worker runs on its node
// (advertised by `hanzo link --serve-engine`). hanzo-engine serves the OpenAI
// AND Anthropic HTTP APIs from one port, so the gateway can route model calls to this
// GPU on the standard chat-completions provider. Surfaced verbatim on GET /v1/compute/fleet/workers.
type engineAdvertisement struct {
	// URL is the base address the node advertised its engine on — where a model
	// call to this GPU is sent. The node chose it, so reaching it is a question
	// about the node's network, not about this surface.
	URL string `json:"url"`
	// APIs are the wire formats the engine serves on that one port: "openai",
	// "anthropic", or both.
	APIs []string `json:"apis,omitempty"` // ["openai","anthropic"]
	// Models are the model ids the node's own GET /v1/models answered with — what
	// this GPU can actually be asked for.
	Models []string `json:"models,omitempty"` // ids from the node's GET /v1/models
	// Status is "ready" when the node's engine answered, "unreachable" when it did
	// not. Advertised is not the same as serving, and this is the difference.
	Status string `json:"status,omitempty"` // "ready" | "unreachable"
}

// byoWorker is a connected BYO machine, normalized from its `fleet` presence
// activity. It is the raw shape GET /v1/compute/fleet/workers returns and the source the
// machine/gpu unions map from.
type byoWorker struct {
	// ID is the node's id in the fleet — the sanitized hostname it registered
	// under, which is also the `unit` its samples and its gpu-jobs lane key on.
	// This is the id to use everywhere else on the compute surface.
	ID string `json:"id"`
	// Hostname is what the host calls itself. It equals ID for any hostname already
	// in the [a-z0-9-] alphabet, and differs when sanitizing had to change it.
	Hostname string `json:"hostname"`
	// Provider is always "byo": this machine is the operator's, not one Hanzo
	// provisioned. It exists so a fold into the machines/GPUs pages says which
	// rows are rented and which are the customer's own.
	Provider string `json:"provider"` // always "byo"
	// Location is always "on-prem" — a machine that dialed in has no cloud region,
	// and inventing one would put it somewhere it is not.
	Location string `json:"location"` // "on-prem" (BYO has no cloud region)
	// Status is "online" when the last heartbeat landed within 90s, else
	// "offline" — so it is a fact about heartbeat freshness, not about the box
	// being powered on. A worker that has never beaten reads offline.
	Status string `json:"status"` // online | offline
	// Rocm is the host's ROCm version. AMD hosts report it; empty otherwise.
	Rocm string `json:"rocm,omitempty"`
	// Hip is the host's HIP runtime version, the AMD counterpart to Cuda.
	Hip string `json:"hip,omitempty"`
	// Cuda is the host's CUDA toolkit version. NVIDIA hosts report it.
	Cuda string `json:"cuda,omitempty"`
	// Driver is the host's NVIDIA kernel driver version — distinct from Cuda, and
	// the one that bounds which CUDA versions can run on this box.
	Driver string `json:"driver,omitempty"`
	// GPUs are the accelerators the host found on itself. Empty is a real answer:
	// a CPU-only machine can dial in and take non-GPU work.
	GPUs []byoGPU `json:"gpus"`
	// LastHeartbeat is the most recent beat this node sent, RFC 3339. It is what
	// Status is computed from, so a reader can check the judgement.
	LastHeartbeat string `json:"lastHeartbeat,omitempty"`
	// FirstSeen is when this node first dialed in, RFC 3339 — the start of its
	// presence record, which `hanzo unlink` ends.
	FirstSeen string `json:"firstSeen,omitempty"`
	// Os is the host's operating system: linux, darwin or windows.
	Os string `json:"os,omitempty"`
	// Arch/CPUs/Memory are the connecting host's static CPU spec, mirrored from the
	// registration: Arch is runtime.GOARCH (amd64 | arm64), Memory is total RAM in
	// BYTES — the same fields a code-linked run-target carries, so the /v1/compute/fleet
	// board renders a linked node's arch + cores + RAM like any other unit.
	Arch string `json:"arch,omitempty"`
	// CPUs is the host's logical core count.
	CPUs int `json:"cpus,omitempty"`
	// CPUModel is the processor as the host names it ("Apple M3 Max"), for display.
	CPUModel string `json:"cpuModel,omitempty"`
	// Memory is the host's total RAM in BYTES.
	Memory int64 `json:"memory,omitempty"`
	// Version is the `hanzo` CLI version running on the node. It is what to check
	// when a worker is missing a field a newer registration reports.
	Version string `json:"version,omitempty"`
	// JobQueue is the tasks NAMESPACE this worker claims render jobs out of —
	// "gpu-jobs" unless `hanzo link` was pointed at another. Within it, a job aimed
	// at this node alone rides the task-queue value "gpu:<device id>", the id the device
	// registry issued it.
	JobQueue string `json:"jobQueue,omitempty"`
	// Capabilities is what this worker offers the org: "studio.render" when the
	// node can render, "engine.serve" when it serves a model endpoint. A node
	// advertises one only once it can honour it, so an absent list means a node
	// that has dialed in but is not ready to serve any of them yet.
	Capabilities []string `json:"capabilities,omitempty"`
	// Engine is the hanzo-engine model server this node runs, when it runs one
	// (`hanzo link --serve-engine`). Absent means the node takes jobs but serves
	// no model endpoint.
	Engine *engineAdvertisement `json:"engine,omitempty"`
	// Lanes are the Studio render lanes the node's engine can run now (image.zen,
	// edit.qwen, video.wan, mesh, ...): advertised only when every weight file a
	// lane loads is on the node, so a page offers a GPU card only where it renders.
	Lanes []string `json:"lanes,omitempty"`
	// Models are the weights behind those lanes, each with its SPDX licence.
	Models []laneModel `json:"models,omitempty"`
	// Busy reports whether this linked machine is currently occupied (for example
	// holding a local research GPU lock or running above its GPU utilization
	// ceiling) and will defer idle-only work until free.
	Busy bool `json:"busy"`
	// BusyReason names why Busy is true (e.g. "local_gpu_lock_held" or
	// "gpu_utilization_high"); omitted when the node is idle.
	BusyReason string `json:"busyReason,omitempty"`
}

// laneModel is one weight set a node holds: its id, the lane it serves first, and
// its SPDX licence. Mirror of the CLI's (cloud/cli/gpu.go).
type laneModel struct {
	// ID is the weight set's id, as the node's engine loads it (triposr, wan2.2, ...).
	ID string `json:"id"`
	// Lane is the Studio render lane these weights serve first (mesh, video.wan, ...).
	Lane string `json:"lane"`
	// Licence is the weights' SPDX licence identifier (MIT, Apache-2.0, ...).
	Licence string `json:"licence"`
}

// fleetRegistration is the JSON the CLI stores as the presence activity's Input.
// Mirror of the CLI's `registration` (cloud/cli/gpu.go) — extend both in lockstep.
type fleetRegistration struct {
	Hostname     string               `json:"hostname"`
	Os           string               `json:"os"`
	Arch         string               `json:"arch,omitempty"`
	CPUs         int                  `json:"cpus,omitempty"`
	Memory       int64                `json:"memory,omitempty"`
	CPUModel     string               `json:"cpuModel,omitempty"`
	Version      string               `json:"version"`
	JobQueue     string               `json:"jobQueue"`
	Rocm         string               `json:"rocm,omitempty"`
	Hip          string               `json:"hip,omitempty"`
	Cuda         string               `json:"cuda,omitempty"`
	Driver       string               `json:"driver,omitempty"`
	GPUs         []byoGPU             `json:"gpus"`
	Capabilities []string             `json:"capabilities,omitempty"`
	Engine       *engineAdvertisement `json:"engine,omitempty"`
	Lanes        []string             `json:"lanes,omitempty"`
	Models       []laneModel          `json:"models,omitempty"`
	Busy         bool                 `json:"busy,omitempty"`
	BusyReason   string               `json:"busyReason,omitempty"`
}

// heartbeatBusyState decodes optional busy telemetry attached to a worker's
// fleet presence heartbeat details (`{"busy":true,"busyReason":"..."}`).
type heartbeatBusyState struct {
	Busy       *bool  `json:"busy,omitempty"`
	BusyReason string `json:"busyReason,omitempty"`
}

// fleetActivityRow extends tasks.StandaloneActivity with optional heartbeat
// detail payloads so byoWorkers reflects live busy/idle flips reported via
// LastHeartbeat details as well as presence registration Input.
type fleetActivityRow struct {
	tasks.StandaloneActivity
	LastHeartbeatDetails json.RawMessage `json:"lastHeartbeatDetails,omitempty"`
	HeartbeatDetails     json.RawMessage `json:"heartbeatDetails,omitempty"`
	Details              json.RawMessage `json:"details,omitempty"`
}

func resolveWorkerBusy(reg fleetRegistration, row fleetActivityRow) (bool, string) {
	busy := reg.Busy
	reason := strings.TrimSpace(reg.BusyReason)
	for _, raw := range []json.RawMessage{row.LastHeartbeatDetails, row.HeartbeatDetails, row.Details} {
		if len(raw) == 0 {
			continue
		}
		var hb heartbeatBusyState
		if json.Unmarshal(raw, &hb) == nil && hb.Busy != nil {
			busy = *hb.Busy
			if busy {
				reason = cmp.Or(strings.TrimSpace(hb.BusyReason), reason)
			} else {
				reason = ""
			}
			break
		}
	}
	if !busy {
		reason = ""
	}
	return busy, reason
}

// byoWorkers reads the org's BYO fleet from the in-process tasks engine and
// normalizes each presence activity. Fail-soft: a nil engine (not yet wired) or a
// read error yields an empty list, never an error — a BYO read must never break the
// Visor-backed machine/gpu listing it augments. Terminal (disconnected) presence
// records are excluded so a `hanzo unlink` removes the row.
func byoWorkers(ctx context.Context, org string) []byoWorker {
	// ALL pages, not the first 100: an online worker must never be truncated away
	// (dropping it from Machines/GPUs/status) because terminal presence rows crowd
	// the hash-ordered first page. allFleetActivitiesForOrg is fail-soft (nil on no engine).
	acts := allFleetActivitiesForOrg(ctx, org)
	now := time.Now().UTC()
	out := make([]byoWorker, 0, len(acts))
	for _, a := range acts {
		switch a.Status {
		case "ACTIVITY_TASK_STATE_COMPLETED", "ACTIVITY_TASK_STATE_FAILED", "ACTIVITY_TASK_STATE_CANCELED":
			continue // disconnected — drop from the fleet
		}
		var reg fleetRegistration
		if b, err := json.Marshal(a.Input); err == nil {
			_ = json.Unmarshal(b, &reg)
		}
		busy, busyReason := resolveWorkerBusy(reg, a)
		host := cmp.Or(strings.TrimSpace(reg.Hostname), a.Execution.WorkflowId)
		out = append(out, byoWorker{
			ID:            a.Execution.WorkflowId,
			Hostname:      host,
			Provider:      "byo",
			Location:      "on-prem",
			Status:        byoStatus(a.LastHeartbeatTime, now),
			Rocm:          reg.Rocm,
			Hip:           reg.Hip,
			Cuda:          reg.Cuda,
			Driver:        reg.Driver,
			GPUs:          reg.GPUs,
			LastHeartbeat: a.LastHeartbeatTime,
			FirstSeen:     a.StartTime,
			Os:            reg.Os,
			Arch:          reg.Arch,
			CPUs:          reg.CPUs,
			CPUModel:      reg.CPUModel,
			Memory:        reg.Memory,
			Version:       reg.Version,
			JobQueue:      reg.JobQueue,
			Capabilities:  reg.Capabilities,
			Engine:        reg.Engine,
			Lanes:         reg.Lanes,
			Models:        reg.Models,
			Busy:          busy,
			BusyReason:    busyReason,
		})
	}
	return out
}

// byoStatus is "online" when the last heartbeat is within byoLiveWindow, else
// "offline". A never-heartbeated worker (just registered) is offline until its
// first beat lands.
func byoStatus(lastHeartbeat string, now time.Time) string {
	if lastHeartbeat == "" {
		return "offline"
	}
	t, err := time.Parse(time.RFC3339, lastHeartbeat)
	if err != nil {
		return "offline"
	}
	if now.Sub(t.UTC()) <= byoLiveWindow {
		return "online"
	}
	return "offline"
}

// workerList is the raw BYO inventory: the machines that dialed IN, as they
// reported themselves.
type workerList struct {
	// Workers is one row per connected BYO machine, each carrying the host's own
	// report (GPUs, driver versions, capabilities) rather than a normalized view.
	Workers []byoWorker `json:"workers"`
}

// listFleetWorkers returns the caller org's BYO machines — the ones that dialed in
// via `hanzo link` — with everything each host reported about itself. The Machines
// and GPUs pages fold the same data into their normalized shapes; this is the
// canonical raw list a fleet view (or the CLI's `status`) reads.
//
// Response: {"workers":[{"id":"spark","hostname":"spark","provider":"byo","location":"on-prem","status":"online","gpus":[{"name":"NVIDIA GB10","memoryTotal":"122880 MiB"}],"arch":"arm64","cpus":20}]}
func (o ops) listFleetWorkers(ctx context.Context, _ *cloud.Unit) (*workerList, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return &workerList{Workers: byoWorkers(ctx, org)}, nil
}

// ---- unions into the existing console shapes ----

// byoMachineView maps a BYO worker to the machineView the console's Machines page
// renders. provider="byo" and region="on-prem" distinguish it from a Visor machine;
// the GPU summary lists the accelerators (e.g. "NVIDIA GB10" or "2× NVIDIA GB10").
func byoMachineView(w byoWorker) machineView {
	return machineView{
		ID:          w.ID,
		Name:        w.Hostname,
		Region:      w.Location,
		Type:        "byo-gpu",
		Status:      w.Status,
		Provider:    "byo",
		CreatedTime: w.FirstSeen,
		GPU:         byoGPUSummary(w.GPUs),
		Os:          w.Os,
	}
}

// byoGPUViews expands a BYO worker into one gpuView per accelerator for the GPUs
// page, carrying the real model name + VRAM nvidia-smi reported.
func byoGPUViews(w byoWorker) []gpuView {
	out := make([]gpuView, 0, len(w.GPUs))
	for i, g := range w.GPUs {
		out = append(out, gpuView{
			ID:       w.ID + "#" + strconv.Itoa(i),
			Name:     w.Hostname,
			Model:    g.Name,
			Region:   w.Location,
			Status:   w.Status,
			Location: w.Location,
			Machine:  w.ID,
			Provider: "byo",
			Memory:   g.MemoryTotal,
		})
	}
	return out
}

// byoGPUSummary renders the accelerator set as one line for the machineView.GPU
// field: "NVIDIA GB10" for a single card, "2× NVIDIA GB10" for a homogeneous pair,
// else a comma-joined list. Empty when the worker reported no GPU (CPU-only).
func byoGPUSummary(gpus []byoGPU) string {
	if len(gpus) == 0 {
		return ""
	}
	same := true
	for _, g := range gpus {
		if g.Name != gpus[0].Name {
			same = false
			break
		}
	}
	if same {
		if len(gpus) == 1 {
			return gpus[0].Name
		}
		return strconv.Itoa(len(gpus)) + "× " + gpus[0].Name
	}
	names := make([]string, len(gpus))
	for i, g := range gpus {
		names[i] = g.Name
	}
	return strings.Join(names, ", ")
}

// ---- /v1/compute/fleet/jobs* thin aliases over the ONE GPU queue in gpus.go ----

func allFleetActivitiesForOrg(ctx context.Context, org string) []fleetActivityRow {
	var out []fleetActivityRow
	cursor := ""
	for range maxActivityPages {
		page, err := workflow.WorkflowActivities(asCaller(ctx, org),
			&client.ActivitiesIn{Namespace: fleetNamespace, Cursor: cursor, Size: activityPageSize})
		if err != nil || page == nil {
			return out
		}
		var rows []fleetActivityRow
		if err := json.Unmarshal(page.Rows, &rows); err != nil {
			return out
		}
		out = append(out, rows...)
		if page.Next == "" || len(rows) == 0 {
			break
		}
		cursor = page.Next
	}
	return out
}

// jobFilter narrows the queue WITHIN the caller's tenant. Both are optional; the
// org is never one of them.
type jobFilter struct {
	// GPU selects one machine's lane: jobs TARGETED at it (gpu:<device id>) or CLAIMED by
	// it. The literal "shared" selects the any-GPU lane — no target, no claimant.
	// Matched case-insensitively.
	GPU string `json:"gpu"`
	// Status selects one lifecycle state: queued, running, stalled, completed,
	// failed or canceled.
	Status string `json:"status"`
}

// jobList is the org's GPU queue.
type jobList struct {
	// Jobs is the queue, most-recent-first. Every LIVE job is present; terminal
	// history is capped, so a busy org's running work is never crowded out.
	Jobs []gpuJob `json:"jobs"`
}

// listFleetJobs returns the caller org's GPU queue (canonical "gpu" + rolling-upgrade
// "gpu-jobs"), each row tagged with the GPU it targets (empty = the shared any-GPU lane)
// and the node claiming it, optionally narrowed to one GPU's queue and/or one status.
//
// A job whose worker died — STARTED with an elapsed lease and not yet reclaimed —
// reads "stalled". An incomplete queue read returns 503.
//
// Response: {"jobs":[{"id":"job-1","runId":"job-1","type":"studio.render","status":"running","gpu":"spark","worker":"spark","label":"hero","attempt":1}]}
func (o ops) listFleetJobs(ctx context.Context, in *jobFilter) (*jobList, error) {
	return o.listGPUQueue(ctx, &gpuQueueFilter{GPU: in.GPU, Status: in.Status})
}

// jobSubmit enqueues one job onto the caller org's canonical "gpu" fleet queue.
type jobSubmit struct {
	// ID is an optional caller-chosen job id for idempotent submission; re-submitting
	// an existing id returns the existing job unchanged. Generated when omitted.
	ID string `json:"id,omitempty"`
	// Type is the worker handler to invoke: "research.bench", "engine.serve",
	// "studio.render", "fn.run", "hanzod.run", or "echo". Defaults to "research.bench"
	// when omitted. Types that begin "eval." are the eval service's own and are refused here.
	Type string `json:"type,omitempty"`
	// GPU targets one linked machine by its device id (routing to "gpu:<id>"): the id the
	// device registry issued it, never what it is called. Omit or pass "shared" to
	// broadcast on the shared "gpu" lane.
	GPU string `json:"gpu,omitempty"`
	// Input is the handler-specific JSON payload handed verbatim to the claiming worker
	// (at most 1 MiB; defaults to {} when empty).
	Input json.RawMessage `json:"input,omitempty"`
	// Command is an optional top-level shell command string or argv array folded into
	// input.command when input.command is not already set.
	Command json.RawMessage `json:"command,omitempty"`
	// Backend is an optional top-level compute backend ("cuda", "metal", "rocm", "cpu")
	// folded into input.required_backend (uppercased) when not already set.
	Backend string `json:"backend,omitempty"`
	// MemoryGB is an optional top-level required GPU memory in GiB folded into
	// input.memory_gb as a whole-GiB ceiling integer when not already set.
	MemoryGB *float64 `json:"memory_gb,omitempty"`
	// TimeoutSeconds bounds one execution attempt in seconds (default 3600, max 14400).
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`
	// Attempts is the maximum number of claim attempts before permanent failure (default 1, max 10).
	Attempts int `json:"attempts,omitempty"`
	// ReservationID authorizes this job to run on a machine held under an active exclusive
	// fleet reservation owned by the caller.
	ReservationID string `json:"reservation_id,omitempty"`
	// WhenIdleOnly refuses or defers submission with 409 Conflict when the target machine
	// (or any machine on the shared lane) currently has an active exclusive reservation,
	// and sets input.when_idle_only=true for the claiming worker.
	WhenIdleOnly bool `json:"when_idle_only,omitempty"`
	// WhenIdle is an alias for when_idle_only accepted for top-level convenience and folded
	// into input.when_idle_only=true.
	WhenIdle bool `json:"when_idle,omitempty"`
}

// jobSubmitted is the acknowledgement returned when a fleet job is enqueued.
type jobSubmitted struct {
	// ID is the job's activity id on the gpu namespace, used to poll or cancel it.
	ID string `json:"id"`
	// RunID identifies this execution of the job in the durable engine.
	RunID string `json:"runId"`
	// Type is the worker handler the job dispatches to (e.g. "research.bench").
	Type string `json:"type"`
	// Status is the job's current normalized lifecycle state ("queued" on fresh submission).
	Status string `json:"status"`
	// GPU is the targeted device id when pinned to "gpu:<id>", or omitted for the shared lane.
	GPU string `json:"gpu,omitempty"`
}

// submitFleetJob enqueues a job onto the caller org's canonical `gpu` fleet queue —
// targeting a specific linked machine (`gpu: "dev_…"` → queue `gpu:dev_…`) or broadcasting
// on `gpu` when `gpu` is omitted. `type` defaults to `research.bench` when
// omitted. Idempotent on `id`: re-submitting an existing job id returns that job
// without duplicating or resetting an active claim.
//
// Example: {"gpu":"dev_0123456789abcdef0123456789abcdef","type":"research.bench","input":{"name":"gb10-probe","command":"nvidia-smi"}}
// Response: {"id":"job-1","runId":"job-1","type":"research.bench","status":"queued","gpu":"dev_0123456789abcdef0123456789abcdef"}
func (o ops) submitFleetJob(ctx context.Context, in *jobSubmit) (*jobSubmitted, error) {
	c, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.enqueueGPUJob(ctx, c, org, in, true)
}

// jobRef addresses one fleet job on the caller org's GPU queue by path `:id`.
type jobRef struct {
	// ID is the job (activity) id on the gpu namespace, bound from the URL path.
	ID string `json:"id"`
}

// getFleetJob returns one job from the caller org's GPU queue by id,
// including its normalized status, claiming worker, `failureCause` when failed,
// and `result` JSON once completed — the poll companion to `submitFleetJob`.
//
// Response: {"id":"job-1","runId":"job-1","type":"research.bench","status":"completed","gpu":"dgx","worker":"dgx","attempt":1,"result":{"exitCode":0}}
func (o ops) getFleetJob(ctx context.Context, in *jobRef) (*gpuJob, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.getJob(ctx, org, in.ID)
}

// jobCancel identifies the job to cancel and why.
type jobCancel struct {
	// ID is the job (activity) id, from the URL path.
	ID string `json:"id"`
	// Run is the run id; empty defaults to the job id, which is what the dispatcher
	// sets (runId == activityId == prompt_id), so the common case sends no body.
	Run string `json:"run"`
	// Reason is recorded on the cancellation; empty records "canceled from console".
	Reason string `json:"reason"`
}

// jobCanceled names the job a cancel stopped.
type jobCanceled struct {
	// Canceled is the job id that was canceled.
	Canceled string `json:"canceled"`
	// Run is the run id the cancel was applied to.
	Run string `json:"run"`
}

// cancelFleetJob cancels a queued or running job in the caller's org, through the
// workflow app, which lets a caller cancel what they sent, what is on a machine they
// own, and, for an org admin, anything on the org's queues. A job that is another
// person's is 404, exactly like one in another tenant's shard or one that never
// existed. An already-finished job is 409.
//
// Example: {"reason":"superseded"}
// Response: {"canceled":"job-1","run":"job-1"}
func (o ops) cancelFleetJob(ctx context.Context, in *jobCancel) (*jobCanceled, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.cancelJob(ctx, org, in.ID, in.Run, in.Reason)
}

// asCaller is the context a call to the workflow app is made in: the request's own
// caller, org admin and all, when a request is behind ctx, so the workflow app decides
// on who actually asked; the org alone otherwise.
func asCaller(ctx context.Context, org string) context.Context {
	if c, ok := cloud.Request(ctx); ok {
		return cloud.As(c, org)
	}
	return cloud.For(ctx, org)
}

// ---- fleet utilization ingest ----

const sampleIngestTimeout = 10 * time.Second

// sampleIngest is a BYO worker's self-reported utilization (POST /v1/compute/fleet/samples).
// Only the metrics a worker can measure locally; Org/Source/Kind are
// server-authoritative — a worker cannot claim to be another tenant or source.
type sampleIngest struct {
	// Unit is the reporting node's own id — the same id it registered under, and
	// the key the board joins this series onto. Required.
	Unit string `json:"unit"`
	// Host is the node's hostname, for display.
	Host string `json:"host"`
	// GPUUtil is accelerator utilization as a fraction 0..1; the warehouse clamps
	// anything outside that.
	GPUUtil float64 `json:"gpuUtil"`
	// GPUs is how many accelerators this reading covers.
	GPUs int `json:"gpus"`
	// GPUModel names the representative accelerator ("GB10"); GPUs carries how
	// many. A heterogeneous host names its first card rather than inventing a
	// summary.
	GPUModel string `json:"gpuModel"`
	// MemUsed is host memory in use, in BYTES.
	MemUsed int64 `json:"memUsed"`
	// MemFree is host memory still available, in BYTES.
	MemFree int64 `json:"memFree"`
}

// sampleAccepted acknowledges an ingested reading.
type sampleAccepted struct {
	// Recorded is always true: the response is an acknowledgement, and the
	// warehouse write is detached, so it reports acceptance, not durability.
	Recorded bool `json:"recorded"`
}

// sample builds the warehouse Sample for org from the worker's report. Source/Kind
// are fixed (byo/worker); the warehouse sanitizes (clamps util to 0..1) and validates
// (requires unit) on Record.
func (r sampleIngest) sample(org string) (samples.Sample, error) {
	unit := strings.TrimSpace(r.Unit)
	if unit == "" {
		return samples.Sample{}, fmt.Errorf("'unit' is required")
	}
	return samples.Sample{
		Org: org, Source: samples.SourceBYO, Kind: samples.KindWorker,
		Unit: unit, Host: strings.TrimSpace(r.Host), At: time.Now().UTC(),
		GPUUtil: r.GPUUtil, GPUs: r.GPUs, GPUModel: r.GPUModel,
		MemUsed: r.MemUsed, MemFree: r.MemFree,
	}, nil
}

// ingestSample records a BYO worker's live GPU utilization into the SAME series the
// fleet board overlays. The org is the validated principal and source/kind are fixed
// server-side, so a worker names only its own metrics — never another tenant or
// another source. Answers 202: the warehouse write is DETACHED (its own bounded
// context, never in the response path), so a slow or absent warehouse cannot stall a
// heartbeat.
//
// Example: {"unit":"spark","host":"spark","gpuUtil":0.42,"gpus":1,"gpuModel":"GB10","memUsed":100,"memFree":200}
// Response: {"recorded":true}
func (o ops) ingestSample(ctx context.Context, in *sampleIngest) (*sampleAccepted, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	smp, err := in.sample(org)
	if err != nil {
		return nil, zip.ErrBadRequest(err.Error())
	}
	go func() {
		wctx, cancel := context.WithTimeout(cloud.AsSystem(context.Background(), "background"), sampleIngestTimeout)
		defer cancel()
		if err := samples.Record(wctx, smp); err != nil {
			o.Log.Warn("byo fleet sample ingest failed", "org", org, "unit", smp.Unit, "err", err)
		}
	}()
	cloud.Accepted(ctx)
	return &sampleAccepted{Recorded: true}, nil
}
