package governance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/principal"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

// service is the composition root for the governance surface.
type service struct {
	store *store
	log   luxlog.Logger
	now   func() int64
}

var (
	mountedMu sync.Mutex
	mounted   *service
)

// Use mounts the governance surface on app. It opens the org-scoped durable
// store under cloud.DataDir(); an empty data directory fails closed. The mount
// performs no background work and claims only /v1/governance.
func Use(app cloud.Router, _ cloud.Deps) error {
	if app == nil {
		return errors.New("governance: nil app")
	}
	dir := cloud.DataDir()
	if dir == "" {
		return fmt.Errorf("governance.Use: empty DataDir")
	}
	st, err := openGovernanceStore(dir)
	if err != nil {
		return fmt.Errorf("governance.Use: open store: %w", err)
	}
	s := &service{
		store: st,
		log:   luxlog.Default().New("subsystem", "governance"),
		now:   func() int64 { return time.Now().Unix() },
	}
	mountedMu.Lock()
	old := mounted
	mounted = s
	mountedMu.Unlock()
	if old != nil && old.store != nil && old.store != st {
		_ = old.store.Close()
	}
	routes(app, s)
	s.log.Info("governance surface mounted", "prefix", "/v1/governance", "brand", cloud.Brand())
	return nil
}

// Shutdown releases the governance store. Idempotent.
func Shutdown(_ context.Context) error {
	mountedMu.Lock()
	s := mounted
	mounted = nil
	mountedMu.Unlock()
	if s == nil || s.store == nil {
		return nil
	}
	return s.store.Close()
}

// routes is the single registration point for the surface, so tests exercise
// the same router the plugin serves.
func routes(app cloud.Router, s *service) {
	o := governanceOps{s: s}
	g := app.Group("/v1/governance")
	g.Post("/genesis", o.createGenesis, zip.WithStatus(http.StatusCreated))
	g.Get("/dao", o.getDAO)
	g.Get("/params", o.getParams)
	g.Post("/proposals", o.createProposal, zip.WithStatus(http.StatusCreated))
	g.Get("/proposals", o.listProposals)
	g.Get("/proposals/:id", o.getProposal)
	g.Post("/proposals/:id/votes", o.castVote, zip.WithStatus(http.StatusCreated))
	g.Post("/proposals/:id/queue", o.queueProposal)
	g.Post("/proposals/:id/execute", o.executeProposal)
	g.Post("/emergency", o.emergencyPause, zip.WithStatus(http.StatusCreated))
	g.Get("/records", o.getRecords)
}

// governanceOps is the receiver the typed operations hang off. Method values
// are what cmd/zipdoc lifts prose from, so operations are methods.
//
//go:generate go run zap-proto.io/zip/cmd/zipdoc
type governanceOps struct{ s *service }

func (s *service) tenant(ctx context.Context) (string, error) {
	org, ok := principal.OrgFrom(ctx)
	if !ok {
		return "", principal.RefusedFrom(ctx)
	}
	return org, nil
}

func (s *service) clockNow() (int64, error) {
	fn := s.now
	if fn == nil {
		fn = func() int64 { return time.Now().Unix() }
	}
	now := fn()
	if now < 0 {
		return 0, refuse(http.StatusServiceUnavailable, "governance clock returned a negative timestamp")
	}
	return now, nil
}

func (s *service) fail(err error) error {
	if err == nil {
		return nil
	}
	var de *domainError
	if errors.As(err, &de) {
		switch de.status {
		case http.StatusBadRequest:
			return zip.ErrBadRequest(de.msg)
		case http.StatusForbidden:
			return zip.ErrForbidden(de.msg)
		case http.StatusConflict:
			return zip.ErrConflict(de.msg)
		default:
			return zip.Errorf(de.status, "%s", de.msg)
		}
	}
	if errors.Is(err, errNoDAO) {
		return zip.Errorf(http.StatusNotFound, "governance: no DAO exists for this org")
	}
	if errors.Is(err, errAlreadyExists) {
		return zip.ErrConflict("governance: a DAO already exists for this org")
	}
	s.log.Error("governance: internal failure", "err", err)
	return zip.Errorf(http.StatusInternalServerError, "governance: internal error")
}

// createGenesis records the caller org's one-time DAO founding document. It
// requires valid Ed25519 signatures from every founding member over the
// canonical genesis digest binding org, rules, members, weights and initial
// parameters. Membership, weights and rules are immutable afterwards; an
// existing DAO can never be replaced, and org-admin flags grant no authority.
func (o governanceOps) createGenesis(ctx context.Context, in *GenesisIn) (*DAOView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	payload := genesisPayload{
		Body: genesisBody{
			Org:           org,
			Rules:         in.Rules,
			Members:       in.Members,
			InitialParams: in.InitialParams,
		},
		Signatures: in.Signatures,
	}
	st := &state{Org: org}
	if err := applyGenesis(st, now, payload); err != nil {
		return nil, o.s.fail(err)
	}
	if err := appendRecord(st, recordKindGenesis, now, payload); err != nil {
		return nil, o.s.fail(err)
	}
	if err := o.s.store.Create(ctx, org, st); err != nil {
		return nil, o.s.fail(err)
	}
	v := daoViewOf(st)
	return &v, nil
}

// getDAO returns the caller org's DAO rules, immutable member set, current
// parameters and record-chain head. The org is taken only from the validated
// principal, never from a request field.
func (o governanceOps) getDAO(ctx context.Context, _ *cloud.Unit) (*DAOView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	st, err := o.s.store.Get(ctx, org)
	if err != nil {
		return nil, o.s.fail(err)
	}
	v := daoViewOf(st)
	return &v, nil
}

// getParams returns the current allowlisted noncritical parameter values and
// the record-chain head for the caller org's DAO.
func (o governanceOps) getParams(ctx context.Context, _ *cloud.Unit) (*ParamsView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	st, err := o.s.store.Get(ctx, org)
	if err != nil {
		return nil, o.s.fail(err)
	}
	v := paramsViewOf(st)
	return &v, nil
}

// createProposal opens a proposal to change one allowlisted noncritical
// parameter. The proposer must be a genesis member and sign the canonical
// intent, including the observed PrevValue and a unique nonce. Unknown kinds,
// unlisted parameters, out-of-bounds values, stale prevValue, duplicate nonces
// and non-member signatures are rejected.
func (o governanceOps) createProposal(ctx context.Context, in *ProposalIn) (*ProposalView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	var result ProposalView
	err = o.s.store.Update(ctx, org, func(st *state) error {
		id := fmt.Sprintf("p-%d", len(st.Proposals)+1)
		intent := proposalIntent{
			Org:       org,
			DAO:       st.GenesisHash,
			Kind:      in.Kind,
			Param:     in.Param,
			PrevValue: in.PrevValue,
			NewValue:  in.NewValue,
			Proposer:  in.Proposer,
			Nonce:     in.Nonce,
		}
		digest, derr := proposalDigest(id, intent)
		if derr != nil {
			return derr
		}
		payload := proposalPayload{
			ProposalID: id,
			Intent:     intent,
			Digest:     digest,
			Signature:  in.Signature,
		}
		pr, aerr := applyProposal(st, now, payload)
		if aerr != nil {
			return aerr
		}
		if rerr := appendRecord(st, recordKindProposal, now, payload); rerr != nil {
			return rerr
		}
		result = proposalViewAt(st, pr, now)
		return nil
	})
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &result, nil
}

// getProposal returns one proposal with its live tally and lifecycle state.
// The proposal id comes from the path and is always resolved inside the caller
// org's own DAO.
func (o governanceOps) getProposal(ctx context.Context, in *ProposalIDIn) (*ProposalView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	st, err := o.s.store.Get(ctx, org)
	if err != nil {
		return nil, o.s.fail(err)
	}
	pr, ok := findProposal(st, in.ID)
	if !ok {
		return nil, o.s.fail(missing("proposal %q not found", in.ID))
	}
	v := proposalViewAt(st, pr, now)
	return &v, nil
}

// listProposals returns every proposal in the caller org's DAO in id order,
// each with its live tally and lifecycle state.
func (o governanceOps) listProposals(ctx context.Context, _ *cloud.Unit) (*ProposalListView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	st, err := o.s.store.Get(ctx, org)
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &ProposalListView{Proposals: proposalViewsAt(st, now)}, nil
}

// castVote records one immutable signed vote from a DAO member on an open
// proposal. Votes are accepted only in [createdAt, votingEndsAt); each member
// may vote once; the signature binds org, DAO, proposal id, proposal digest,
// voter and choice, so votes cannot be replayed across proposals or DAOs.
func (o governanceOps) castVote(ctx context.Context, in *VoteIn) (*ProposalView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	var result ProposalView
	err = o.s.store.Update(ctx, org, func(st *state) error {
		pr, ok := findProposal(st, in.ID)
		if !ok {
			if st.GenesisHash == "" {
				return conflict("no DAO exists for this org; genesis is required")
			}
			return missing("proposal %q not found", in.ID)
		}
		intent := voteIntent{
			Org:            org,
			DAO:            st.GenesisHash,
			ProposalID:     pr.ID,
			ProposalDigest: pr.Digest,
			Voter:          in.Voter,
			Choice:         in.Choice,
		}
		payload := votePayload{Intent: intent, Signature: in.Signature}
		if err := applyVote(st, now, payload); err != nil {
			return err
		}
		if err := appendRecord(st, recordKindVote, now, payload); err != nil {
			return err
		}
		result = proposalViewAt(st, pr, now)
		return nil
	})
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &result, nil
}

// queueProposal starts the mandatory timelock for a proposal whose voting
// window has ended and whose recorded votes pass quorum and threshold. It is a
// permissionless keeper call for a validated org principal: it cannot change
// votes, rules or the outcome, and rejects early, defeated or stale proposals.
func (o governanceOps) queueProposal(ctx context.Context, in *ProposalIDIn) (*ProposalView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	var result ProposalView
	err = o.s.store.Update(ctx, org, func(st *state) error {
		payload := queuePayload{Org: org, DAO: st.GenesisHash, ProposalID: in.ID}
		if err := applyQueue(st, now, payload); err != nil {
			return err
		}
		if err := appendRecord(st, recordKindQueue, now, payload); err != nil {
			return err
		}
		pr, _ := findProposal(st, in.ID)
		result = proposalViewAt(st, pr, now)
		return nil
	})
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &result, nil
}

// executeProposal applies a queued proposal's parameter change after its
// timelock has elapsed, rechecking outcome, bounds, staleness and any active
// emergency pause. It is a permissionless keeper call for a validated org
// principal and rejects double execution. It never touches treasury custody.
func (o governanceOps) executeProposal(ctx context.Context, in *ProposalIDIn) (*ProposalView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	var result ProposalView
	err = o.s.store.Update(ctx, org, func(st *state) error {
		payload := executePayload{Org: org, DAO: st.GenesisHash, ProposalID: in.ID}
		if err := applyExecute(st, now, payload); err != nil {
			return err
		}
		if err := appendRecord(st, recordKindExecute, now, payload); err != nil {
			return err
		}
		pr, _ := findProposal(st, in.ID)
		result = proposalViewAt(st, pr, now)
		return nil
	})
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &result, nil
}

// emergencyPause records a bounded pause of execution for one non-executed
// proposal, signed by at least EmergencyThreshold distinct DAO members over
// the canonical emergency intent. The expiry must be in the future and within
// EmergencyMaxSecs; overlapping active pauses are rejected. A pause never
// changes rules, membership or parameters, never extends the timelock and
// expires automatically, after which a fresh certificate is required.
func (o governanceOps) emergencyPause(ctx context.Context, in *EmergencyIn) (*EmergencyView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return nil, zip.ErrBadRequest("request body is required")
	}
	now, err := o.s.clockNow()
	if err != nil {
		return nil, o.s.fail(err)
	}
	var result EmergencyView
	err = o.s.store.Update(ctx, org, func(st *state) error {
		payload := emergencyPayload{
			Intent: emergencyIntent{
				Org:        org,
				DAO:        st.GenesisHash,
				ProposalID: in.ProposalID,
				Scope:      scopePauseExecution,
				ExpiresAt:  in.ExpiresAt,
			},
			Signatures: in.Signatures,
		}
		if err := applyEmergency(st, now, payload); err != nil {
			return err
		}
		if err := appendRecord(st, recordKindEmergency, now, payload); err != nil {
			return err
		}
		result = emergencyViewOf(st.Pauses[len(st.Pauses)-1])
		return nil
	})
	if err != nil {
		return nil, o.s.fail(err)
	}
	return &result, nil
}

// getRecords returns the caller org's append-only hash-chained records from
// genesis to head. Every record carries the signed evidence needed by Replay;
// the chain contains no other org's data.
func (o governanceOps) getRecords(ctx context.Context, _ *cloud.Unit) (*RecordsView, error) {
	org, err := o.s.tenant(ctx)
	if err != nil {
		return nil, err
	}
	st, err := o.s.store.Get(ctx, org)
	if err != nil {
		return nil, o.s.fail(err)
	}
	v := recordViewsOf(st)
	return &v, nil
}
