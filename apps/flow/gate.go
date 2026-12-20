package flow

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"hanzo.ai/cloud/client"
	autopeer "hanzo.ai/cloud/client/auto"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/mint"
	"hanzo.ai/cloud/sdk/once"
	"hanzo.ai/cloud/sdk/principal"
	"zap-proto.io/zip"
)

// defaultFlowApprovalAction is used when a workflow declares neither a workflow
// action nor a stage name.
const defaultFlowApprovalAction = "flow.run"

// stageTarget builds the canonical approval target string for a workflow stage
// and optional object binding.
func stageTarget(workflowID, stage string, obj *flowObject, opportunityID string) string {
	stage = strings.TrimSpace(stage)
	base := "flows/" + workflowID
	if stage != "" {
		base += "/stages/" + stage
	} else {
		base += "/run"
	}
	if obj != nil && strings.TrimSpace(obj.Type) != "" && strings.TrimSpace(obj.ID) != "" {
		return base + "/objects/" + strings.TrimSpace(obj.Type) + "/" + strings.TrimSpace(obj.ID)
	}
	if opp := strings.TrimSpace(opportunityID); opp != "" {
		return base + "/objects/opportunities/" + opp
	}
	return base
}

type workflowApprovalPolicy struct {
	requiresApproval bool
	gatedStages      []string
	action           string
	stageActions     map[string]string
	versionDigest    string
}

func (p workflowApprovalPolicy) hasProtectedExecution() bool {
	return p.requiresApproval || len(p.gatedStages) > 0
}

func (p workflowApprovalPolicy) stageIsGated(stage string) bool {
	stage = strings.TrimSpace(stage)
	if stage == "" {
		return false
	}
	for _, s := range p.gatedStages {
		if strings.TrimSpace(s) == stage {
			return true
		}
	}
	return false
}

// derivedAction returns the server-authoritative approval operation for this
// workflow execution plan. Callers cannot pick an arbitrary weaker operation.
func (p workflowApprovalPolicy) derivedAction(stage string) string {
	stage = strings.TrimSpace(stage)
	if stage != "" && p.stageActions != nil {
		if a := strings.TrimSpace(p.stageActions[stage]); a != "" {
			return a
		}
	}
	if a := strings.TrimSpace(p.action); a != "" {
		return a
	}
	if stage != "" {
		return "flow.stage." + stage
	}
	return defaultFlowApprovalAction
}

// canonicalJSONExact parses raw JSON preserving exact numeric tokens via
// json.Decoder.UseNumber (never converting numbers through float64) and emits
// deterministic key-sorted JSON. Empty input returns (nil, nil).
func canonicalJSONExact(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	// Refuse trailing garbage after the root JSON value.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON token")
	}
	var buf bytes.Buffer
	if err := writeCanonicalJSON(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonicalJSON(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		buf.WriteString(x.String())
	case string:
		b, err := json.Marshal(x)
		if err != nil {
			return err
		}
		buf.Write(b)
	case []any:
		buf.WriteByte('[')
		for i, elem := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalJSON(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, err := json.Marshal(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteByte(':')
			if err := writeCanonicalJSON(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return err
		}
		buf.Write(b)
	}
	return nil
}

func canonicalJSONBestEffort(raw json.RawMessage) json.RawMessage {
	norm, err := canonicalJSONExact(raw)
	if err != nil {
		return bytes.TrimSpace(raw)
	}
	return norm
}

// inspectWorkflowPolicy extracts the server-side approval policy, server-derived
// stage actions, and canonical version digest from the owned workflow record.
func inspectWorkflowPolicy(raw json.RawMessage) workflowApprovalPolicy {
	var pol workflowApprovalPolicy
	if len(bytes.TrimSpace(raw)) == 0 {
		return pol
	}
	var rec struct {
		Version   json.RawMessage `json:"version"`
		UpdatedAt json.RawMessage `json:"updated_at"`
		Data      json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &rec) != nil {
		return pol
	}
	dataBytes := bytes.TrimSpace(rec.Data)
	if len(dataBytes) > 0 && dataBytes[0] == '"' {
		var unquoted string
		if json.Unmarshal(dataBytes, &unquoted) == nil {
			dataBytes = bytes.TrimSpace([]byte(unquoted))
		}
	}
	if len(dataBytes) > 0 {
		var meta struct {
			RequiresApproval bool              `json:"requires_approval"`
			GatedStages      []string          `json:"gated_stages"`
			Action           string            `json:"action"`
			StageActions     map[string]string `json:"stage_actions"`
		}
		if json.Unmarshal(dataBytes, &meta) == nil {
			pol.requiresApproval = meta.RequiresApproval
			pol.action = strings.TrimSpace(meta.Action)
			if len(meta.StageActions) > 0 {
				pol.stageActions = make(map[string]string, len(meta.StageActions))
				for k, v := range meta.StageActions {
					if kt, vt := strings.TrimSpace(k), strings.TrimSpace(v); kt != "" && vt != "" {
						pol.stageActions[kt] = vt
					}
				}
			}
			for _, s := range meta.GatedStages {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					pol.gatedStages = append(pol.gatedStages, trimmed)
				}
			}
		}
	}
	vb, _ := json.Marshal(struct {
		Version   json.RawMessage `json:"version,omitempty"`
		UpdatedAt json.RawMessage `json:"updated_at,omitempty"`
		Data      json.RawMessage `json:"data,omitempty"`
	}{
		Version:   canonicalJSONBestEffort(rec.Version),
		UpdatedAt: canonicalJSONBestEffort(rec.UpdatedAt),
		Data:      canonicalJSONBestEffort(dataBytes),
	})
	sum := sha256.Sum256(vb)
	pol.versionDigest = hex.EncodeToString(sum[:])
	return pol
}

// stageRequiresApproval reports whether executing raw requires server-authoritative
// approval. Because both executors run the full workflow graph, any workflow
// declaring requires_approval OR any gated_stages requires approval on every run.
func stageRequiresApproval(raw json.RawMessage, _ string) bool {
	return inspectWorkflowPolicy(raw).hasProtectedExecution()
}

// ComputeExecutionDigest computes the authoritative server execution digest
// bound to workflow identity, workflow version/definition, exact canonical tweaks
// (preserving exact numeric tokens), input, normalized session, stage,
// server-derived operation, canonical target, and object binding.
func ComputeExecutionDigest(
	workflowID string,
	workflowRaw json.RawMessage,
	input, session string,
	tweaks json.RawMessage,
	stage, opportunityID, personID, action, objType, objID string,
) string {
	var obj *flowObject
	if strings.TrimSpace(objType) != "" || strings.TrimSpace(objID) != "" {
		obj = &flowObject{Type: strings.TrimSpace(objType), ID: strings.TrimSpace(objID)}
	}
	pol := inspectWorkflowPolicy(workflowRaw)
	derivedOp := pol.derivedAction(stage)
	if a := strings.TrimSpace(action); a != "" && derivedOp == "flow.stage."+strings.TrimSpace(stage) && pol.action == "" && pol.stageActions == nil {
		// Allow explicit action only when callers compute digest for ungated/custom ops;
		// gated runs enforce action == pol.derivedAction(stage) before reaching digest.
		derivedOp = a
	}
	normTweaks := canonicalJSONBestEffort(tweaks)
	return flowRunPayloadDigest(workflowID, pol, derivedOp, &flowRun{
		Input:         flowRunInputString(input),
		Session:       strings.TrimSpace(session),
		Tweaks:        normTweaks,
		Stage:         strings.TrimSpace(stage),
		OpportunityID: strings.TrimSpace(opportunityID),
		PersonID:      strings.TrimSpace(personID),
		Action:        derivedOp,
		Object:        obj,
	})
}

// flowRunPayloadDigest is the sha256 of the canonical JSON of the exact
// normalized execution parameters. Both hashing and dispatch use the exact
// same normalized session, canonical tweaks, workflow version, and operation.
func flowRunPayloadDigest(workflowID string, pol workflowApprovalPolicy, derivedOp string, in *flowRun) string {
	objType, objID := "", ""
	if in.Object != nil {
		objType = strings.TrimSpace(in.Object.Type)
		objID = strings.TrimSpace(in.Object.ID)
	}
	stage := strings.TrimSpace(in.Stage)
	oppID := strings.TrimSpace(in.OpportunityID)
	effAction := strings.TrimSpace(derivedOp)
	if effAction == "" {
		effAction = pol.derivedAction(stage)
	}
	b, _ := json.Marshal(struct {
		Workflow        string          `json:"workflow"`
		WorkflowVersion string          `json:"workflow_version,omitempty"`
		Input           string          `json:"input"`
		Session         string          `json:"session"`
		Tweaks          json.RawMessage `json:"tweaks,omitempty"`
		Stage           string          `json:"stage"`
		OpportunityID   string          `json:"opportunity_id"`
		PersonID        string          `json:"person_id"`
		Action          string          `json:"action"`
		Target          string          `json:"target"`
		ObjectType      string          `json:"object_type"`
		ObjectID        string          `json:"object_id"`
	}{
		Workflow:        workflowID,
		WorkflowVersion: pol.versionDigest,
		Input:           in.Input.String(),
		Session:         in.Session,
		Tweaks:          in.Tweaks,
		Stage:           stage,
		OpportunityID:   oppID,
		PersonID:        strings.TrimSpace(in.PersonID),
		Action:          effAction,
		Target:          stageTarget(workflowID, stage, in.Object, oppID),
		ObjectType:      objType,
		ObjectID:        objID,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// flowAuthenticatedSubject reads the verified caller subject from the request/IAM
// context (never from payload fields).
func flowAuthenticatedSubject(ctx context.Context) string {
	if sub, ok := principal.SubjectFrom(ctx); ok && strings.TrimSpace(sub) != "" {
		return strings.TrimSpace(sub)
	}
	if c, ok := cloud.Request(ctx); ok && strings.TrimSpace(c.User()) != "" {
		return strings.TrimSpace(c.User())
	}
	return ""
}

// consumeFlowApproval invokes apps/auto's atomic approval consumption over the
// peer plane, propagating the verified caller's org and subject.
var consumeFlowApproval = defaultConsumeFlowApproval

func defaultConsumeFlowApproval(ctx context.Context, org string, in *client.ApprovalConsumeIn) (*client.ApprovalConsumeOut, error) {
	subject := flowAuthenticatedSubject(ctx)
	return autopeer.AutoApprovalConsume(cloud.ForCaller(ctx, org, subject), in)
}

func enrichRunResponse(raw json.RawMessage, runID, org, workflowID string, in *flowRun, approvalReceiptID string) json.RawMessage {
	obj := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
			return raw
		}
	}
	if _, hasID := obj["id"]; !hasID {
		obj["id"] = runID
	}
	if _, hasRunID := obj["run_id"]; !hasRunID {
		obj["run_id"] = runID
	}
	obj["org_id"] = org
	if _, hasWF := obj["workflow"]; !hasWF {
		obj["workflow"] = workflowID
	}
	if _, hasWFID := obj["workflow_id"]; !hasWFID {
		obj["workflow_id"] = workflowID
	}
	if _, hasStatus := obj["status"]; !hasStatus {
		obj["status"] = runStatusSucceeded
	}
	if s := strings.TrimSpace(in.Stage); s != "" {
		obj["stage"] = s
	}
	if opp := strings.TrimSpace(in.OpportunityID); opp != "" {
		obj["opportunity_id"] = opp
	}
	if k := strings.TrimSpace(in.IdempotencyKey); k != "" {
		obj["idempotency_key"] = k
	}
	if fk := strings.TrimSpace(in.FlowIdempotencyKey); fk != "" {
		obj["flow_idempotency_key"] = fk
	}
	if approvalReceiptID != "" {
		obj["approval_receipt_id"] = approvalReceiptID
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return encoded
}

func (o ops) runGatedOrDurable(ctx context.Context, in *flowRun) (*flowResult, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	// Tenant comes strictly from the validated principal; a conflicting body org_id
	// is refused fail-closed with 403.
	if bodyOrg := strings.TrimSpace(in.OrgID); bodyOrg != "" && bodyOrg != org {
		return nil, zip.ErrForbidden("org mismatch: tenant comes strictly from authenticated principal")
	}

	callerUser := flowAuthenticatedSubject(ctx)

	// Normalize execution inputs ONCE before hashing AND dispatch so the
	// approved digest and dispatched execution bytes are strictly identical.
	normTweaks, terr := canonicalJSONExact(in.Tweaks)
	if terr != nil {
		return nil, zip.ErrBadRequest("invalid tweaks JSON: " + terr.Error())
	}
	execIn := *in
	execIn.Session = strings.TrimSpace(in.Session)
	execIn.Tweaks = normTweaks
	execIn.Stage = strings.TrimSpace(in.Stage)
	execIn.OpportunityID = strings.TrimSpace(in.OpportunityID)
	execIn.PersonID = strings.TrimSpace(in.PersonID)

	headerKey := flowIdempotencyHeader(ctx)
	idemKey, err := once.Clean("Idempotency-Key", headerKey)
	if err != nil {
		return nil, err
	}
	if idemKey == "" {
		idemKey, err = once.Clean("flow_idempotency_key", execIn.FlowIdempotencyKey)
		if err != nil {
			return nil, err
		}
	}
	if idemKey == "" {
		idemKey, err = once.Clean("idempotency_key", execIn.IdempotencyKey)
		if err != nil {
			return nil, err
		}
	}

	targetID := cmp.Or(strings.TrimSpace(execIn.Flow), strings.TrimSpace(execIn.Workflow))
	execIn.Flow = targetID
	execIn.Workflow = targetID

	id, raw, err := o.owned(ctx, targetID)
	if err != nil {
		return nil, err
	}

	stage := execIn.Stage
	approvalID := strings.TrimSpace(execIn.ApprovalID)
	if approvalID == "" {
		approvalID = strings.TrimSpace(execIn.Approval)
	}
	// A receipt exists only once apps/auto has consumed the approval below; the
	// request carries none.
	approvalReceiptID := ""
	policy := inspectWorkflowPolicy(raw)
	if stage == "" && len(policy.gatedStages) > 0 {
		return nil, zip.ErrForbidden("approval_stage_required: workflow declares gated stages; stage cannot be omitted")
	}
	// Whole-execution protection: the executor runs the entire workflow graph,
	// so ANY run of a workflow that declares requires_approval or any
	// gated_stages requires server-authoritative approval.
	requiresApproval := policy.hasProtectedExecution()
	derivedAction := policy.derivedAction(stage)
	if callerAction := strings.TrimSpace(execIn.Action); callerAction != "" && callerAction != derivedAction {
		if requiresApproval || approvalID != "" {
			return nil, zip.ErrForbidden("approval_action_mismatch: approval operation is derived from the workflow plan, not caller input")
		}
	}
	execIn.Action = derivedAction

	needsLedger := stage != "" || approvalID != "" || idemKey != "" || requiresApproval
	if needsLedger && callerUser == "" {
		return nil, principal.Unauthenticated()
	}

	var st *flowStore
	if o.s.State.stores != nil {
		var serr error
		st, serr = o.storeForOrg(org)
		if serr != nil && needsLedger {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "flow: durable ledger unavailable: %v", serr)
		}
	} else if needsLedger {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "flow: durable ledger unavailable")
	}

	// 1. Caller-bound idempotency claim BEFORE stage reservation or approval consumption.
	//    Replaying the same key + same caller + same payload returns the persisted response;
	//    a different caller fails 403; a different payload fails 409.
	runID := mint.ID("run")
	digest := flowRunPayloadDigest(id, policy, derivedAction, &execIn)
	if st != nil && idemKey != "" {
		claim, cerr := st.ClaimIdempotency(ctx, org, callerUser, idemKey, id, stage, digest, runID)
		if cerr != nil {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "flow: idempotency store unavailable: %v", cerr)
		}
		switch {
		case claim.conflictPrincipal:
			return nil, zip.ErrForbidden("idempotency_principal_mismatch: Idempotency-Key belongs to a different authenticated caller")
		case claim.conflictMismatch:
			return nil, zip.ErrConflict("idempotency_payload_mismatch: Idempotency-Key already used for a different flow run")
		case claim.replayed:
			return &flowResult{raw: json.RawMessage(claim.responseJSON)}, nil
		case claim.conflictInFlight:
			// Crash-recovery check: look up ONLY the exact claimed run bound to
			// (org, claimedRunID, callerUser, workflow, stage, digest) — never
			// caller-supplied body aliases.
			if recResp, ok, rerr := st.FindSettledRunByClaim(ctx, org, claim.claimedRunID, callerUser, id, stage, digest); rerr == nil && ok {
				_ = st.SettleIdempotency(ctx, org, idemKey, claim.claimedRunID, recResp)
				return &flowResult{raw: json.RawMessage(recResp)}, nil
			}
			return nil, zip.ErrConflict("run_in_progress: a flow run with this Idempotency-Key is already executing")
		}
	}

	settled := false
	approvalSpent := false
	releaseIdem := func() {
		if !settled && !approvalSpent && st != nil && idemKey != "" {
			st.ReleaseIdempotency(ctx, org, idemKey)
		}
	}
	defer releaseIdem()

	// 2. Reserve a durable flow_runs row for EVERY stage or protected execution
	//    (including stage-less requires_approval: true runs) BEFORE spending approval.
	runReserved := false
	objType, objID := "", ""
	if execIn.Object != nil {
		objType = strings.TrimSpace(execIn.Object.Type)
		objID = strings.TrimSpace(execIn.Object.ID)
	}
	if objType == "" && execIn.OpportunityID != "" {
		objType = "opportunities"
		objID = execIn.OpportunityID
	}
	stageKey := strings.TrimSpace(execIn.IdempotencyKey)
	flowKey := strings.TrimSpace(execIn.FlowIdempotencyKey)
	if flowKey == "" {
		flowKey = idemKey
	}
	if stageKey == "" {
		stageKey = idemKey
	}
	if st != nil && (stage != "" || requiresApproval || approvalID != "") {
		won, rerr := st.ReserveStageRun(ctx, durableFlowRun{
			ID:                 runID,
			Org:                org,
			PrincipalUser:      callerUser,
			WorkflowID:         id,
			Stage:              stage,
			OpportunityID:      execIn.OpportunityID,
			PersonID:           execIn.PersonID,
			Action:             derivedAction,
			ObjectType:         objType,
			ObjectID:           objID,
			ApprovalID:         approvalID,
			ApprovalReceiptID:  "",
			IdempotencyKey:     stageKey,
			FlowIdempotencyKey: flowKey,
			PayloadHash:        digest,
			Status:             runStatusRunning,
		})
		if rerr != nil {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "flow: stage ledger unavailable: %v", rerr)
		}
		if !won {
			return nil, zip.ErrConflict("stage_already_run: stage already active or completed for this workflow")
		}
		runReserved = true
	}
	releaseRun := func() {
		if runReserved && st != nil {
			st.ReleaseStageRun(ctx, org, runID)
			runReserved = false
		}
	}

	// 3. Protected execution enforcement: consume approval atomically via apps/auto
	//    with verified caller subject and server-derived operation + ExecutionDigest.
	if requiresApproval && approvalID == "" {
		releaseRun()
		return nil, zip.ErrForbidden("approval_unknown: protected workflow execution requires a server-authoritative approval")
	}
	if approvalID != "" {
		if stage == "" && !policy.requiresApproval {
			releaseRun()
			return nil, zip.ErrBadRequest("stage is required when consuming an approval on a flow run")
		}
		receipt, aerr := consumeFlowApproval(ctx, org, &client.ApprovalConsumeIn{
			Approval:       approvalID,
			Operation:      derivedAction,
			Target:         stageTarget(id, stage, execIn.Object, execIn.OpportunityID),
			Digest:         digest,
			WorkflowID:     id,
			OpportunityID:  execIn.OpportunityID,
			Stage:          stage,
			IdempotencyKey: idemKey,
			ConsumerKey:    stageKey,
		})
		if aerr != nil {
			releaseRun()
			return nil, aerr
		}
		if receipt == nil || strings.TrimSpace(receipt.ReceiptID) == "" || receipt.Status != "consumed" {
			releaseRun()
			return nil, zip.Errorf(http.StatusBadGateway, "approval_receipt_missing: approval consumer returned no valid consumed receipt")
		}
		approvalReceiptID = strings.TrimSpace(receipt.ReceiptID)
		approvalSpent = true
		// Durably record the consumed approval receipt on the reserved flow_runs
		// row BEFORE dispatching any effect (guaranteed for all protected runs).
		if st == nil || !runReserved {
			return nil, zip.Errorf(http.StatusInternalServerError, "flow: protected run missing durable reservation")
		}
		if perr := st.RecordApprovalConsumed(ctx, org, runID, approvalReceiptID); perr != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "flow: persist consumed approval receipt: %v", perr)
		}
	}

	// 4. Execute workflow using the exact normalized inputs and approved revision.
	res, runErr := o.executeOwned(ctx, org, id, raw, &execIn)
	if runErr != nil {
		if !approvalSpent {
			releaseRun()
		} else if runReserved && st != nil {
			_ = st.CompleteStageRun(ctx, org, runID, runStatusFailed, approvalReceiptID, "")
			runReserved = false
		}
		return nil, runErr
	}

	// 5. Persist completed run and settle idempotency durably BEFORE answering.
	finalRaw := res.raw
	if needsLedger || execIn.OpportunityID != "" {
		finalRaw = enrichRunResponse(res.raw, runID, org, id, &execIn, approvalReceiptID)
	}
	effectiveID := runID
	var probe struct {
		ID    string `json:"id"`
		RunID string `json:"run_id"`
	}
	if json.Unmarshal(finalRaw, &probe) == nil {
		if !runReserved {
			if probe.RunID != "" {
				effectiveID = probe.RunID
			} else if probe.ID != "" {
				effectiveID = probe.ID
			}
		}
	}

	if st != nil {
		if runReserved {
			if cerr := st.CompleteStageRun(ctx, org, runID, runStatusSucceeded, approvalReceiptID, string(finalRaw)); cerr != nil {
				return nil, zip.Errorf(http.StatusInternalServerError, "flow: persist stage run: %v", cerr)
			}
			runReserved = false
		} else {
			_ = st.RecordCompletedRun(ctx, durableFlowRun{
				ID:                 effectiveID,
				Org:                org,
				PrincipalUser:      callerUser,
				WorkflowID:         id,
				Stage:              stage,
				OpportunityID:      execIn.OpportunityID,
				PersonID:           execIn.PersonID,
				Action:             derivedAction,
				ObjectType:         objType,
				ObjectID:           objID,
				ApprovalID:         approvalID,
				ApprovalReceiptID:  approvalReceiptID,
				IdempotencyKey:     stageKey,
				FlowIdempotencyKey: flowKey,
				PayloadHash:        digest,
				Status:             runStatusCompleted,
				ResponseJSON:       string(finalRaw),
			})
		}
		if idemKey != "" {
			if serr := st.SettleIdempotency(ctx, org, idemKey, effectiveID, string(finalRaw)); serr != nil {
				return nil, zip.Errorf(http.StatusInternalServerError, "flow: persist idempotency: %v", serr)
			}
			settled = true
		}
	}
	return &flowResult{raw: finalRaw}, nil
}
