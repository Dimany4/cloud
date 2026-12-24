package governance

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strings"
)

// Domain separation strings. Every signature and record hash commits to its
// purpose and protocol version, so a signature made for one action can never
// verify as another and a record from one namespace can never be replayed into
// another.
const (
	domainGenesis          = "hanzo.cloud/governance/v1/genesis"
	domainProposal         = "hanzo.cloud/governance/v1/proposal"
	domainProposalBinding  = "hanzo.cloud/governance/v1/proposal-binding"
	domainVote             = "hanzo.cloud/governance/v1/vote"
	domainEmergency        = "hanzo.cloud/governance/v1/emergency"
	domainRecord           = "hanzo.cloud/governance/v1/record"
	kindParam              = "param"
	scopePauseExecution    = "pause_execution"
	recordKindGenesis      = "genesis"
	recordKindProposal     = "proposal"
	recordKindVote         = "vote"
	recordKindQueue        = "queue"
	recordKindExecute      = "execute"
	recordKindEmergency    = "emergency"
	proposalStatusOpen     = "open"
	proposalStatusQueued   = "queued"
	proposalStatusExecuted = "executed"
)

// Allowlisted noncritical parameter names. Nothing else can be proposed or
// written by this package.
const (
	ParamFeeBps            = "feeBps"
	ParamRoutingWindowSecs = "routingWindowSecs"
	ParamVerifierMinScore  = "verifierMinScoreBps"
)

// Fixed bounds and invariants of the v1 governance profile.
const (
	minMembers       = 3
	maxMembers       = 64
	minWeight        = 1
	maxWeight        = 1_000_000
	maxPeriodSecs    = 30 * 24 * 60 * 60
	maxEmergencySecs = 7 * 24 * 60 * 60
	maxProposals     = 1024
	maxRecords       = 65536
	maxOrgLen        = 128
	minFeeBps        = 0
	maxFeeBps        = 10_000
	minRoutingWindow = 1
	maxRoutingWindow = 86_400
	minVerifierScore = 0
	maxVerifierScore = 10_000
)

var (
	memberIDRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	nonceRE      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{7,63}$`)
	proposalIDRE = regexp.MustCompile(`^p-[1-9][0-9]{0,9}$`)
	zeroHash     = strings.Repeat("0", 64)
)

// domainError is a fail-closed refusal with the HTTP status the surface should
// answer. Internal store failures never use it and never leak their text.
type domainError struct {
	status int
	msg    string
}

func (e *domainError) Error() string { return e.msg }

func refuse(status int, format string, args ...any) error {
	return &domainError{status: status, msg: fmt.Sprintf(format, args...)}
}

func badRequest(format string, args ...any) error {
	return refuse(http.StatusBadRequest, format, args...)
}

func forbid(format string, args ...any) error {
	return refuse(http.StatusForbidden, format, args...)
}

func missing(format string, args ...any) error {
	return refuse(http.StatusNotFound, format, args...)
}

func conflict(format string, args ...any) error {
	return refuse(http.StatusConflict, format, args...)
}

var (
	errNoDAO         = errors.New("governance: no DAO for org")
	errAlreadyExists = errors.New("governance: DAO already exists for org")
	errOptimistic    = errors.New("governance: optimistic version conflict")
)

// digestOf hashes a domain separator, a newline, and the deterministic JSON of
// payload. All payload types are structs with fixed field order and no maps,
// so identical values always produce identical bytes.
func digestOf(domain string, payload any) ([32]byte, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return [32]byte{}, fmt.Errorf("governance: encode %s payload: %w", domain, err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write([]byte("\n"))
	_, _ = h.Write(b)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

func hexOf(d [32]byte) string { return hex.EncodeToString(d[:]) }

func decodeCanonicalBase64(text string, n int) ([]byte, error) {
	if len(text) != base64.StdEncoding.EncodedLen(n) {
		return nil, fmt.Errorf("expected %d base64 characters", base64.StdEncoding.EncodedLen(n))
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, fmt.Errorf("invalid base64")
	}
	if len(raw) != n {
		return nil, fmt.Errorf("decoded length %d, want %d", len(raw), n)
	}
	if base64.StdEncoding.EncodeToString(raw) != text {
		return nil, fmt.Errorf("non-canonical base64")
	}
	return raw, nil
}

func decodePublicKey(text string) (ed25519.PublicKey, error) {
	raw, err := decodeCanonicalBase64(text, ed25519.PublicKeySize)
	if err != nil {
		return nil, err
	}
	return ed25519.PublicKey(raw), nil
}

func verifyDigest(pub ed25519.PublicKey, digest [32]byte, sigText string) error {
	sig, err := decodeCanonicalBase64(sigText, ed25519.SignatureSize)
	if err != nil {
		return fmt.Errorf("invalid signature encoding: %w", err)
	}
	if !ed25519.Verify(pub, digest[:], sig) {
		return fmt.Errorf("signature does not verify")
	}
	return nil
}

func findMember(members []Member, id string) (Member, bool) {
	for _, m := range members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}

func validateMembers(members []Member) error {
	if len(members) < minMembers {
		return badRequest("genesis requires at least %d members", minMembers)
	}
	if len(members) > maxMembers {
		return badRequest("genesis allows at most %d members", maxMembers)
	}
	ids := make(map[string]bool, len(members))
	keys := make(map[string]bool, len(members))
	for _, m := range members {
		if !memberIDRE.MatchString(m.ID) {
			return badRequest("member id %q must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$", m.ID)
		}
		if ids[m.ID] {
			return badRequest("duplicate member id %q", m.ID)
		}
		ids[m.ID] = true
		pub, err := decodePublicKey(m.PublicKey)
		if err != nil {
			return badRequest("member %q public key: %v", m.ID, err)
		}
		key := string(pub)
		if keys[key] {
			return badRequest("duplicate member public key for %q", m.ID)
		}
		keys[key] = true
		if m.Weight < minWeight || m.Weight > maxWeight {
			return badRequest("member %q weight must be in [%d,%d]", m.ID, minWeight, maxWeight)
		}
	}
	return nil
}

func validateRules(r Rules, memberCount int) error {
	if r.QuorumBps < 1 || r.QuorumBps > 10_000 {
		return badRequest("quorumBps must be in [1,10000]")
	}
	if r.ThresholdBps < 1 || r.ThresholdBps > 10_000 {
		return badRequest("thresholdBps must be in [1,10000]")
	}
	if r.VotingPeriodSecs < 1 || r.VotingPeriodSecs > maxPeriodSecs {
		return badRequest("votingPeriodSecs must be in [1,%d]", maxPeriodSecs)
	}
	if r.TimelockSecs < 1 || r.TimelockSecs > maxPeriodSecs {
		return badRequest("timelockSecs must be in [1,%d]", maxPeriodSecs)
	}
	if r.EmergencyThreshold < 2 {
		return badRequest("emergencyThreshold must be at least 2")
	}
	if r.EmergencyThreshold > memberCount {
		return badRequest("emergencyThreshold must not exceed the member count")
	}
	if r.EmergencyMaxSecs < 1 || r.EmergencyMaxSecs > maxEmergencySecs {
		return badRequest("emergencyMaxSecs must be in [1,%d]", maxEmergencySecs)
	}
	return nil
}

func validateParamValue(param string, value int64) error {
	switch param {
	case ParamFeeBps:
		if value < minFeeBps || value > maxFeeBps {
			return badRequest("feeBps must be in [%d,%d]", minFeeBps, maxFeeBps)
		}
	case ParamRoutingWindowSecs:
		if value < minRoutingWindow || value > maxRoutingWindow {
			return badRequest("routingWindowSecs must be in [%d,%d]", minRoutingWindow, maxRoutingWindow)
		}
	case ParamVerifierMinScore:
		if value < minVerifierScore || value > maxVerifierScore {
			return badRequest("verifierMinScoreBps must be in [%d,%d]", minVerifierScore, maxVerifierScore)
		}
	default:
		return badRequest("parameter %q is not in the noncritical allowlist", param)
	}
	return nil
}

func validateParams(p Params) error {
	if err := validateParamValue(ParamFeeBps, p.FeeBps); err != nil {
		return err
	}
	if err := validateParamValue(ParamRoutingWindowSecs, p.RoutingWindowSecs); err != nil {
		return err
	}
	return validateParamValue(ParamVerifierMinScore, p.VerifierMinScoreBps)
}

func paramValue(p Params, param string) (int64, bool) {
	switch param {
	case ParamFeeBps:
		return p.FeeBps, true
	case ParamRoutingWindowSecs:
		return p.RoutingWindowSecs, true
	case ParamVerifierMinScore:
		return p.VerifierMinScoreBps, true
	default:
		return 0, false
	}
}

func setParam(p *Params, param string, value int64) bool {
	switch param {
	case ParamFeeBps:
		p.FeeBps = value
	case ParamRoutingWindowSecs:
		p.RoutingWindowSecs = value
	case ParamVerifierMinScore:
		p.VerifierMinScoreBps = value
	default:
		return false
	}
	return true
}

func totalWeight(members []Member) int64 {
	var total int64
	for _, m := range members {
		total += m.Weight
	}
	return total
}

func addSeconds(base, secs int64) (int64, error) {
	if secs <= 0 {
		return 0, fmt.Errorf("non-positive duration")
	}
	if base < 0 {
		return 0, fmt.Errorf("negative base time")
	}
	if base > math.MaxInt64-secs {
		return 0, fmt.Errorf("timestamp overflow")
	}
	return base + secs, nil
}

// verifyMemberSignature checks one member signature against a canonical digest.
func verifyMemberSignature(members []Member, signer string, digest [32]byte, signature string) error {
	m, ok := findMember(members, signer)
	if !ok {
		return forbid("signer %q is not a DAO member", signer)
	}
	pub, err := decodePublicKey(m.PublicKey)
	if err != nil {
		return forbid("member %q has an invalid public key", signer)
	}
	if err := verifyDigest(pub, digest, signature); err != nil {
		return forbid("signature from member %q is invalid", signer)
	}
	return nil
}

// verifyAllSignatures requires exactly one valid signature from every member.
func verifyAllSignatures(members []Member, digest [32]byte, sigs []Signature) error {
	if len(sigs) != len(members) {
		return forbid("genesis requires exactly one signature from every member")
	}
	seen := make(map[string]bool, len(sigs))
	for _, s := range sigs {
		if seen[s.Signer] {
			return forbid("duplicate genesis signature from %q", s.Signer)
		}
		seen[s.Signer] = true
		if err := verifyMemberSignature(members, s.Signer, digest, s.Value); err != nil {
			return err
		}
	}
	for _, m := range members {
		if !seen[m.ID] {
			return forbid("missing genesis signature from %q", m.ID)
		}
	}
	return nil
}

// verifyThresholdSignatures requires at least need distinct valid member
// signatures, with no unknown, duplicate or malformed entry anywhere in sigs.
func verifyThresholdSignatures(members []Member, digest [32]byte, sigs []Signature, need int) ([]string, error) {
	if need < 1 {
		return nil, forbid("invalid signature threshold")
	}
	if len(sigs) < need {
		return nil, forbid("at least %d distinct member signatures are required", need)
	}
	if len(sigs) > len(members) {
		return nil, forbid("too many signatures for the member set")
	}
	seen := make(map[string]bool, len(sigs))
	signers := make([]string, 0, len(sigs))
	for _, s := range sigs {
		if seen[s.Signer] {
			return nil, forbid("duplicate signature from %q", s.Signer)
		}
		seen[s.Signer] = true
		if err := verifyMemberSignature(members, s.Signer, digest, s.Value); err != nil {
			return nil, err
		}
		signers = append(signers, s.Signer)
	}
	return signers, nil
}
