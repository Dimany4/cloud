// gpus.go — Top-level /v1/gpus resource group and the ONE canonical GPU queue
// implementation (namespace "gpu", with rolling-upgrade compatibility folding
// legacy "gpu-jobs" reads/cancels).
//
// Composes orthogonally with /v1/devices: 1 linked device can host 0..N
// independently addressable physical GPUs (<device_id>:<index>), alongside
// dialed-in BYO fleet workers and Visor-provisioned cloud GPU machines.
//
// Existing /v1/compute/fleet/jobs* routes are thin aliases over the exact same
// queue functions defined here — zero duplicated queue or admission logic.

package compute

import (
	"cmp"
	"context"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"hanzo.ai/cloud/client"
	devicespeer "hanzo.ai/cloud/client/devices"
	"hanzo.ai/cloud/samples"
	"hanzo.ai/cloud/sdk"
	"zap-proto.io/zip"
)

const (
	// gpuNamespace is the canonical tasks namespace for the org's GPU queue.
	gpuNamespace = "gpu"
	// legacyGPUNamespace is the deprecated pre-canonical namespace retained during
	// rolling upgrades so existing hanzod workers polling "gpu-jobs" stay visible
	// and manageable with zero dropped in-flight jobs.
	legacyGPUNamespace = "gpu-jobs"
	// jobsNamespace aliases gpuNamespace for callers inside this package.
	jobsNamespace  = gpuNamespace
	gpuQueuePrefix = "gpu:"
	// evalJobPrefix begins the type of every job the eval service makes. The queue
	// takes them from the service and from nobody else.
	evalJobPrefix = "eval."
)

const maxGPUIndex = 64

var fleetJobRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

// deviceRE is the id the device registry issues a machine at link: dev_ (or src_, for
// one linked before /v1/devices) and 32 lowercase hex digits. A queue names a machine
// by it and by nothing its owner typed.
var deviceRE = regexp.MustCompile(`^(?:dev|src)_[0-9a-f]{32}$`)

// mountGPURoutes wires the top-level /v1/gpus resource group onto app.
// Static routes register before /:id so "queue" and "run" are never captured as ids.
func mountGPURoutes(app cloud.Router, o ops) {
	gpus := app.Group("/v1/gpus")
	gpus.Get("", o.listOrgGPUs,
		zip.WithOperationID("listOrgGpus"), zip.WithTags("gpus"))
	gpus.Get("/queue", o.listGPUQueue,
		zip.WithOperationID("listGpuQueue"), zip.WithTags("gpus"))
	gpus.Get("/queue/:id", o.getGPUQueueJob,
		zip.WithOperationID("getGpuQueueJob"), zip.WithTags("gpus"))
	gpus.Delete("/queue/:id", o.cancelGPUQueueJob,
		zip.WithOperationID("deleteGpuQueueJob"), zip.WithTags("gpus"))
	gpus.Post("/queue/:id/cancel", o.cancelGPUQueueJob,
		zip.WithOperationID("cancelGpuQueueJob"), zip.WithTags("gpus"))
	gpus.Post("/run", o.runGPU,
		zip.WithOperationID("runGpu"), zip.WithTags("gpus"))
	gpus.Get("/:id", o.getOrgGPU,
		zip.WithOperationID("getOrgGpu"), zip.WithTags("gpus"))
	gpus.Post("/:id/run", o.runGPUByID,
		zip.WithOperationID("runGpuById"), zip.WithTags("gpus"))
}

// ---- first-class GPU shapes (/v1/gpus) ----

// GPU is a single independently addressable physical accelerator in the caller
// org's fleet, composed across linked devices (/v1/devices), BYO fleet workers,
// and Visor-provisioned cloud GPU machines.
type GPU struct {
	// ID is this physical accelerator's stable address ("<device_id>:<index>",
	// e.g. "dev_0123...cdef:0" or "gpu-1:0").
	ID string `json:"id"`
	// DeviceID is the /v1/devices identifier of the host device holding this GPU,
	// or the host machine id for a cloud-provisioned GPU.
	DeviceID string `json:"device_id"`
	// Index is the zero-based ordinal of this physical accelerator on its host
	// device (0..N-1). Legacy single-GPU devices synthesize index 0.
	Index int `json:"index"`
	// Name is the accelerator model name as reported by the host or provider
	// (e.g. "NVIDIA H100 80GB", "NVIDIA GB10", "AMD Strix Halo").
	Name string `json:"name"`
	// Backend is the compute runtime backend ("cuda", "rocm", "metal", or "vulkan").
	Backend string `json:"backend,omitempty"`
	// MemoryGB is the accelerator's VRAM or unified memory capacity in GiB, when reported.
	MemoryGB int `json:"memory_gb,omitempty"`
	// UtilizationPct is the latest observed GPU utilization percentage (0..100).
	// Omitted when no live telemetry has been reported, never fabricated as 0.
	UtilizationPct *float64 `json:"utilization_pct,omitempty"`
	// Status is the accelerator's operational state: "idle", "busy", "offline", or
	// "unknown" when a queue outage prevents confirming idleness.
	Status string `json:"status"`
	// ActiveJobID is the id of the GPU queue job currently running on this GPU or device.
	ActiveJobID string `json:"active_job_id,omitempty"`
	// Queued is how many jobs are currently waiting in this GPU or device's queue.
	Queued int `json:"queued"`
	// Source identifies the inventory plane this GPU came from: "device", "byo", or "cloud".
	Source string `json:"source,omitempty"`
	// Hostname is the human-readable display label of the host device or machine.
	Hostname string `json:"hostname,omitempty"`
}

// gpuDeviceLink links a GPU back to its host /v1/devices record.
type gpuDeviceLink struct {
	// ID is the host device identifier in /v1/devices.
	ID string `json:"id"`
	// Name is the host device's display label.
	Name string `json:"name,omitempty"`
	// State is the host device's liveness state ("online" or "offline").
	State string `json:"state,omitempty"`
	// Fleet reports whether the org owns this device (true) or an individual member owns it.
	Fleet bool `json:"fleet,omitempty"`
	// ExecutionClasses lists the host device's advertised execution classes.
	ExecutionClasses []string `json:"execution_classes,omitempty"`
}

// gpuDetail is the detailed view of one physical accelerator returned by GET /v1/gpus/:id.
type gpuDetail struct {
	// ID is this physical accelerator's stable address ("<device_id>:<index>").
	ID string `json:"id"`
	// DeviceID is the /v1/devices identifier of the host device holding this GPU,
	// or the host machine id for a cloud-provisioned GPU.
	DeviceID string `json:"device_id"`
	// Index is the zero-based ordinal of this physical accelerator on its host device (0..N-1).
	Index int `json:"index"`
	// Name is the accelerator model name as reported by the host or provider.
	Name string `json:"name"`
	// Backend is the compute runtime backend ("cuda", "rocm", "metal", or "vulkan").
	Backend string `json:"backend,omitempty"`
	// MemoryGB is the accelerator's VRAM or unified memory capacity in GiB, when reported.
	MemoryGB int `json:"memory_gb,omitempty"`
	// UtilizationPct is the latest observed GPU utilization percentage (0..100).
	UtilizationPct *float64 `json:"utilization_pct,omitempty"`
	// Status is the accelerator's operational state: "idle", "busy", "offline", or
	// "unknown" when a queue outage prevents confirming idleness.
	Status string `json:"status"`
	// ActiveJobID is the id of the GPU queue job currently running on this GPU or device.
	ActiveJobID string `json:"active_job_id,omitempty"`
	// Queued is how many jobs are currently waiting in this GPU or device's queue.
	Queued int `json:"queued"`
	// Source identifies the inventory plane this GPU came from: "device", "byo", or "cloud".
	Source string `json:"source,omitempty"`
	// Hostname is the human-readable display label of the host device or machine.
	Hostname string `json:"hostname,omitempty"`
	// Device links back to the host /v1/devices record when hosted on a linked device.
	Device *gpuDeviceLink `json:"device,omitempty"`
	// ActiveJob is the full queue record of the job currently executing on this GPU, when any.
	ActiveJob *gpuJob `json:"active_job,omitempty"`
	// ActiveReservation is the exclusive reservation currently holding this device, when any.
	ActiveReservation *FleetReservation `json:"active_reservation,omitempty"`
	// QueueDepth is the number of queued jobs targeting this GPU or its host device.
	QueueDepth int `json:"queue_depth"`
	// Degraded identifies unavailable sources. Queue depth and active job
	// are unknown when the queue is listed here.
	Degraded []sourceFailure `json:"degraded,omitempty"`
}

// gpuQuery filters GET /v1/gpus within the caller's validated tenant org.
type gpuQuery struct {
	// DeviceID narrows results to GPUs hosted on one device (matched against device_id).
	DeviceID string `json:"device_id"`
	// Backend narrows results to one compute runtime backend ("cuda", "rocm", "metal", or "vulkan").
	Backend string `json:"backend"`
	// Idle, when true, returns only online GPUs that are currently idle (no active job, not busy).
	Idle bool `json:"idle"`
	// MinMemoryGB returns only GPUs with at least this many GiB of reported memory.
	MinMemoryGB int `json:"min_memory_gb"`
}

// orgGPUList is the caller org's first-class GPU inventory returned by GET /v1/gpus.
type orgGPUList struct {
	// GPUs is the caller org's physical accelerators matching the query filters,
	// one entry per physical card across linked devices, BYO workers, and cloud GPU machines.
	GPUs []GPU `json:"gpus"`
	// Degraded identifies unavailable sources. Queue counts and active jobs
	// are unknown when the queue is listed here.
	Degraded []sourceFailure `json:"degraded,omitempty"`
}

// gpuRef addresses one physical GPU by path :id.
type gpuRef struct {
	// ID is the physical GPU identifier ("<device_id>:<index>" or "<device_id>"), bound from the URL path.
	ID string `json:"id"`
}

// ---- peer lookup seams (replaced in unit tests) ----

// deviceOf is the active device of org that id names, as the registry answers for the
// caller. A device the org does not hold is a refusal and a registry that cannot answer
// is an error, never a job or a reservation that skips the check. A test replaces it.
var deviceOf = func(ctx context.Context, org, id string) (client.HostDevice, error) {
	out, err := devicespeer.DevicesHosts(asCaller(ctx, org), &client.HostIn{ID: id})
	if err != nil {
		return client.HostDevice{}, zip.Errorf(http.StatusServiceUnavailable, "device registry: %v", err)
	}
	if len(out.Devices) != 1 {
		return client.HostDevice{}, zip.ErrBadRequest("no machine of this org has that device id")
	}
	return out.Devices[0], nil
}

// orgDevices returns all active devices visible to the caller in org from the
// device registry over the internal ZAP plane. Fail-soft on /v1/gpus inventory
// reads. A test replaces it.
var orgDevices = func(ctx context.Context, org string) ([]client.HostDevice, error) {
	out, err := devicespeer.DevicesHosts(asCaller(ctx, org), &client.HostIn{All: true})
	if err != nil {
		return nil, err
	}
	return out.Devices, nil
}

// ---- GPU inventory composition (devices + BYO workers + cloud machines) ----

// listOrgGPUs returns the caller org's physical GPUs across all devices (linked
// /v1/devices nodes, dialed-in BYO workers, and Visor-provisioned cloud GPU
// machines), each as an independently addressable GPU object. Multi-GPU devices
// emit one entry per accelerator (index 0..N-1); legacy single-GPU devices
// synthesize index 0; CPU-only devices emit none.
//
// Supports query filters ?device_id=, ?backend=, ?idle=true, and ?min_memory_gb=.
//
// Response: {"gpus":[{"id":"dev_0123456789abcdef0123456789abcdef:0","device_id":"dev_0123456789abcdef0123456789abcdef","index":0,"name":"NVIDIA H100 80GB","backend":"cuda","memory_gb":80,"status":"idle","queued":0,"source":"device"}]}
func (o ops) listOrgGPUs(ctx context.Context, in *gpuQuery) (*orgGPUList, error) {
	c, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	if in != nil && in.MinMemoryGB < 0 {
		return nil, zip.ErrBadRequest("min_memory_gb must be non-negative")
	}
	gpus, meta := o.composeOrgGPUs(ctx, c, org)
	return &orgGPUList{GPUs: filterOrgGPUs(gpus, in), Degraded: meta.degraded}, nil
}

// getOrgGPU returns detailed status for one physical GPU in the caller's org,
// including its linked /v1/devices metadata, latest telemetry, active job,
// active exclusive reservation, and queue depth. Accepts "<device_id>:<index>"
// or bare "<device_id>" (resolving to index 0).
//
// Response: {"id":"dev_0123456789abcdef0123456789abcdef:0","device_id":"dev_0123456789abcdef0123456789abcdef","index":0,"name":"NVIDIA H100 80GB","backend":"cuda","memory_gb":80,"status":"idle","queued":0,"queue_depth":0}
func (o ops) getOrgGPU(ctx context.Context, in *gpuRef) (*gpuDetail, error) {
	c, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return nil, zip.ErrBadRequest("gpu id required")
	}
	gpus, meta := o.composeOrgGPUs(ctx, c, org)
	match, ok := findOrgGPU(gpus, id)
	if !ok {
		return nil, zip.ErrNotFound("gpu not found")
	}
	detail := gpuDetail{
		ID:             match.ID,
		DeviceID:       match.DeviceID,
		Index:          match.Index,
		Name:           match.Name,
		Backend:        match.Backend,
		MemoryGB:       match.MemoryGB,
		UtilizationPct: match.UtilizationPct,
		Status:         match.Status,
		ActiveJobID:    match.ActiveJobID,
		Queued:         match.Queued,
		Source:         match.Source,
		Hostname:       match.Hostname,
		QueueDepth:     match.Queued,
		Degraded:       meta.degraded,
	}
	if d, ok := meta.devices[match.DeviceID]; ok {
		detail.Device = &gpuDeviceLink{
			ID:               d.ID,
			Name:             d.Name,
			State:            d.State,
			Fleet:            d.Fleet,
			ExecutionClasses: d.ExecutionClasses,
		}
	}
	if match.ActiveJobID != "" {
		if j, ok := meta.jobsByID[match.ActiveJobID]; ok {
			cp := j
			detail.ActiveJob = &cp
		}
	}
	if o.State.reservations != nil && deviceRE.MatchString(match.DeviceID) {
		if st, err := o.reservationsFor(org); err == nil {
			if resList, err := st.list(ctx, o.now(), match.DeviceID, false); err == nil && len(resList.Reservations) > 0 {
				cp := resList.Reservations[0]
				detail.ActiveReservation = &cp
			}
		}
	}
	return &detail, nil
}

type gpuComposeMeta struct {
	devices  map[string]client.HostDevice
	jobsByID map[string]gpuJob
	degraded []sourceFailure
}

func (o ops) composeOrgGPUs(ctx context.Context, c *zip.Ctx, org string) ([]GPU, gpuComposeMeta) {
	meta := gpuComposeMeta{
		devices:  map[string]client.HostDevice{},
		jobsByID: map[string]gpuJob{},
	}
	devs, err := orgDevices(ctx, org)
	if err != nil {
		devs = nil
	}
	workers := byoWorkers(ctx, org)
	workersByKey := map[string]byoWorker{}
	for _, w := range workers {
		workersByKey[strings.ToLower(w.ID)] = w
		if w.Hostname != "" {
			workersByKey[strings.ToLower(w.Hostname)] = w
		}
	}
	matchedWorkers := map[string]bool{}

	out := make([]GPU, 0, len(devs)+len(workers))
	for _, d := range devs {
		meta.devices[d.ID] = d
		var matched *byoWorker
		if w, ok := workersByKey[strings.ToLower(d.ID)]; ok {
			cp := w
			matched = &cp
			matchedWorkers[w.ID] = true
		} else if d.Name != "" {
			if w, ok := workersByKey[strings.ToLower(d.Name)]; ok {
				cp := w
				matched = &cp
				matchedWorkers[w.ID] = true
			}
		}
		out = append(out, gpusFromDevice(d, matched)...)
	}

	// Fold in any BYO fleet workers not linked in /v1/devices.
	for _, w := range workers {
		if matchedWorkers[w.ID] {
			continue
		}
		for i, g := range w.GPUs {
			out = append(out, GPU{
				ID:       w.ID + ":" + strconv.Itoa(i),
				DeviceID: w.ID,
				Index:    i,
				Name:     g.Name,
				Backend:  inferGPUBackend("", g.Name, nil, w.Cuda, w.Rocm, w.Hip),
				MemoryGB: parseMemoryGB(g.MemoryTotal),
				Status:   workerGPUStatus(w),
				Source:   "byo",
				Hostname: w.Hostname,
			})
		}
	}

	// Fold in Visor-provisioned cloud GPU machines.
	if o.Service != nil && o.State.backend != nil && c != nil {
		for _, m := range managedMachines(o.Service, c, org) {
			slug := cmp.Or(strings.TrimSpace(m.Size), m.Type)
			sp, ok := gpuSpecOf(slug)
			if !ok {
				continue
			}
			mid := cmp.Or(strings.TrimSpace(m.Name), m.Id)
			memPerCard := cloudPerCardMemoryGB(slug, sp.perNode)
			st := cloudGPUStatus(m.State)
			backend := inferGPUBackend("", sp.model, nil, "", "", "")
			for i := 0; i < sp.perNode; i++ {
				out = append(out, GPU{
					ID:       mid + ":" + strconv.Itoa(i),
					DeviceID: mid,
					Index:    i,
					Name:     sp.model,
					Backend:  backend,
					MemoryGB: memPerCard,
					Status:   st,
					Source:   "cloud",
					Hostname: cmp.Or(m.DisplayName, mid),
				})
			}
		}
	}

	// Overlay live GPU queue jobs (canonical "gpu" + legacy "gpu-jobs").
	jobs, err := o.gpuJobs(ctx, org)
	if err != nil {
		meta.degraded = queueDown()
		for i := range out {
			if out[i].Status == "idle" {
				out[i].Status = "unknown"
			}
		}
	} else {
		for _, j := range jobs {
			meta.jobsByID[j.ID] = j
		}
		overlayQueueOnGPUs(out, jobs)
	}

	// Overlay latest utilization samples for GPUs without heartbeat telemetry.
	if c != nil {
		if latest, err := samples.Latest(c.Context(), org); err == nil && len(latest) > 0 {
			for i := range out {
				if out[i].UtilizationPct != nil {
					continue
				}
				for _, key := range []string{out[i].DeviceID, out[i].Hostname} {
					if key == "" {
						continue
					}
					if smp, ok := latest[key]; ok && smp.Source == samples.SourceBYO {
						pct := math.Round(smp.GPUUtil*1000) / 10
						out[i].UtilizationPct = &pct
						break
					}
				}
			}
		}
	}

	return out, meta
}

func gpusFromDevice(d client.HostDevice, w *byoWorker) []GPU {
	baseStatus := deviceGPUStatus(d.State)
	if w != nil {
		if baseStatus == "offline" && w.Status == "online" {
			baseStatus = "idle"
		}
		if baseStatus == "idle" && w.Busy {
			baseStatus = "busy"
		}
	}
	var cuda, rocm, hip string
	if w != nil {
		cuda, rocm, hip = w.Cuda, w.Rocm, w.Hip
	}
	if len(d.GPUs) > 0 {
		out := make([]GPU, 0, len(d.GPUs))
		for i, g := range d.GPUs {
			idx := g.Index
			if idx < 0 {
				idx = i
			}
			mem := g.MemoryGB
			if mem == 0 && len(d.GPUs) == 1 {
				mem = d.MemoryGB
			}
			var util *float64
			if g.UtilizationPct != nil {
				u := *g.UtilizationPct
				util = &u
			}
			out = append(out, GPU{
				ID:             d.ID + ":" + strconv.Itoa(idx),
				DeviceID:       d.ID,
				Index:          idx,
				Name:           g.Name,
				Backend:        inferGPUBackend(g.Backend, g.Name, d.ExecutionClasses, cuda, rocm, hip),
				MemoryGB:       mem,
				UtilizationPct: util,
				Status:         baseStatus,
				Source:         "device",
				Hostname:       d.Name,
			})
		}
		return out
	}
	// If the linked device has not yet reported per-GPU telemetry but its matching
	// BYO worker reported multiple physical GPUs, emit one entry per physical card.
	if w != nil && len(w.GPUs) > 0 {
		out := make([]GPU, 0, len(w.GPUs))
		for i, g := range w.GPUs {
			mem := parseMemoryGB(g.MemoryTotal)
			if mem == 0 && len(w.GPUs) == 1 {
				mem = d.MemoryGB
			}
			out = append(out, GPU{
				ID:       d.ID + ":" + strconv.Itoa(i),
				DeviceID: d.ID,
				Index:    i,
				Name:     cmp.Or(g.Name, d.Accelerator),
				Backend:  inferGPUBackend("", g.Name, d.ExecutionClasses, cuda, rocm, hip),
				MemoryGB: mem,
				Status:   baseStatus,
				Source:   "device",
				Hostname: d.Name,
			})
		}
		return out
	}
	// Legacy single-GPU device: synthesize index 0 when an accelerator or GPU
	// execution class is declared; CPU-only devices emit 0 GPUs.
	if !deviceHasGPU(d) {
		return nil
	}
	name := cmp.Or(strings.TrimSpace(d.Accelerator), inferGPUNameFromClasses(d.ExecutionClasses))
	return []GPU{{
		ID:       d.ID + ":0",
		DeviceID: d.ID,
		Index:    0,
		Name:     name,
		Backend:  inferGPUBackend("", name, d.ExecutionClasses, cuda, rocm, hip),
		MemoryGB: d.MemoryGB,
		Status:   baseStatus,
		Source:   "device",
		Hostname: d.Name,
	}}
}

func deviceHasGPU(d client.HostDevice) bool {
	if strings.TrimSpace(d.Accelerator) != "" {
		return true
	}
	for _, ec := range d.ExecutionClasses {
		switch strings.ToLower(strings.TrimSpace(ec)) {
		case "cuda", "rocm", "metal", "vulkan":
			return true
		}
	}
	return false
}

func inferGPUNameFromClasses(classes []string) string {
	for _, ec := range classes {
		switch strings.ToLower(strings.TrimSpace(ec)) {
		case "cuda":
			return "CUDA GPU"
		case "rocm":
			return "ROCm GPU"
		case "metal":
			return "Apple GPU"
		case "vulkan":
			return "Vulkan GPU"
		}
	}
	return "GPU"
}

func inferGPUBackend(explicit, name string, classes []string, cuda, rocm, hip string) string {
	if b := strings.ToLower(strings.TrimSpace(explicit)); b != "" {
		return b
	}
	for _, ec := range classes {
		switch strings.ToLower(strings.TrimSpace(ec)) {
		case "cuda", "rocm", "metal", "vulkan":
			return strings.ToLower(strings.TrimSpace(ec))
		}
	}
	if cuda != "" {
		return "cuda"
	}
	if rocm != "" || hip != "" {
		return "rocm"
	}
	lower := strings.ToLower(name)
	switch {
	case strings.Contains(lower, "nvidia"), strings.Contains(lower, "rtx"),
		strings.Contains(lower, "h100"), strings.Contains(lower, "h200"),
		strings.Contains(lower, "a100"), strings.Contains(lower, "b200"),
		strings.Contains(lower, "l40"), strings.Contains(lower, "gb10"):
		return "cuda"
	case strings.Contains(lower, "amd"), strings.Contains(lower, "radeon"),
		strings.Contains(lower, "mi300"), strings.Contains(lower, "strix"),
		strings.Contains(lower, "instinct"):
		return "rocm"
	case strings.Contains(lower, "apple"), strings.Contains(lower, "m1"),
		strings.Contains(lower, "m2"), strings.Contains(lower, "m3"),
		strings.Contains(lower, "m4"):
		return "metal"
	}
	return ""
}

func deviceGPUStatus(state string) string {
	if strings.EqualFold(strings.TrimSpace(state), "online") {
		return "idle"
	}
	return "offline"
}

func workerGPUStatus(w byoWorker) string {
	if !strings.EqualFold(w.Status, "online") {
		return "offline"
	}
	if w.Busy {
		return "busy"
	}
	return "idle"
}

func cloudGPUStatus(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "running", "active", "online":
		return "idle"
	default:
		return "offline"
	}
}

var memGBParseRE = regexp.MustCompile(`(?i)^\s*([0-9]+(?:\.[0-9]+)?)\s*(tib|tb|gib|gb|g|mib|mb|m)?\s*$`)

func parseMemoryGB(raw string) int {
	m := memGBParseRE.FindStringSubmatch(raw)
	if m == nil {
		return 0
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil || v <= 0 {
		return 0
	}
	switch strings.ToLower(m[2]) {
	case "tib", "tb":
		return int(math.Round(v * 1024))
	case "gib", "gb", "g":
		return int(math.Round(v))
	case "mib", "mb", "m":
		return int(math.Round(v / 1024))
	default:
		if v >= 1024 {
			return int(math.Round(v / 1024))
		}
		return int(math.Round(v))
	}
}

func cloudPerCardMemoryGB(slug string, perNode int) int {
	if perNode <= 0 {
		return 0
	}
	_, totalGB := parseSizeSlug(slug)
	if totalGB <= 0 {
		return 0
	}
	return totalGB / perNode
}

func overlayQueueOnGPUs(gpus []GPU, jobs []gpuJob) {
	if len(gpus) == 0 || len(jobs) == 0 {
		return
	}
	for _, j := range jobs {
		switch j.Status {
		case "running":
			target := cmp.Or(j.Worker, j.GPU)
			if target == "" {
				continue
			}
			for i := range gpus {
				if gpuMatchesJob(gpus[i], target, j.GPUIndex) {
					if gpus[i].ActiveJobID == "" {
						gpus[i].ActiveJobID = j.ID
					}
					if gpus[i].Status != "offline" {
						gpus[i].Status = "busy"
					}
				}
			}
		case "queued":
			if j.GPU == "" {
				continue
			}
			for i := range gpus {
				if gpuMatchesJob(gpus[i], j.GPU, j.GPUIndex) {
					gpus[i].Queued++
				}
			}
		}
	}
}

func gpuMatchesJob(g GPU, target string, gpuIdx *int) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	if t == "" {
		return false
	}
	if strings.EqualFold(g.ID, t) {
		return true
	}
	sameDevice := strings.EqualFold(g.DeviceID, t) || (g.Hostname != "" && strings.EqualFold(g.Hostname, t))
	if !sameDevice {
		return false
	}
	if gpuIdx != nil {
		return g.Index == *gpuIdx
	}
	return g.Index == 0
}

func filterOrgGPUs(gpus []GPU, q *gpuQuery) []GPU {
	if q == nil {
		return gpus
	}
	devFilter := strings.ToLower(strings.TrimSpace(q.DeviceID))
	devFilter = strings.TrimPrefix(devFilter, gpuQueuePrefix)
	backendFilter := strings.ToLower(strings.TrimSpace(q.Backend))
	out := make([]GPU, 0, len(gpus))
	for _, g := range gpus {
		if devFilter != "" && !strings.EqualFold(g.DeviceID, devFilter) {
			continue
		}
		if backendFilter != "" && !strings.EqualFold(g.Backend, backendFilter) {
			continue
		}
		if q.Idle && g.Status != "idle" {
			continue
		}
		if q.MinMemoryGB > 0 && g.MemoryGB < q.MinMemoryGB {
			continue
		}
		out = append(out, g)
	}
	return out
}

func findOrgGPU(gpus []GPU, rawID string) (GPU, bool) {
	want := strings.ToLower(strings.TrimSpace(rawID))
	for _, g := range gpus {
		if strings.EqualFold(g.ID, want) {
			return g, true
		}
	}
	// Bare device_id without ":index" resolves to index 0 of that device.
	for _, g := range gpus {
		if strings.EqualFold(g.DeviceID, want) && g.Index == 0 {
			return g, true
		}
	}
	return GPU{}, false
}
