package governance

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

type recordEnvelope struct {
	Seq      int64           `json:"seq"`
	Kind     string          `json:"kind"`
	At       int64           `json:"at"`
	PrevHash string          `json:"prevHash"`
	Payload  json.RawMessage `json:"payload"`
}

// ReplayResult is the reconstructed state after Replay verifies every record.
type ReplayResult struct {
	// Valid is true when the chain and every event validated.
	Valid bool `json:"valid"`
	// Org is the org bound by the genesis record.
	Org string `json:"org"`
	// GenesisHash is the founding digest reconstructed from the genesis record.
	GenesisHash string `json:"genesisHash"`
	// HeadHash is the hash of the final record in the verified chain.
	HeadHash string `json:"headHash"`
	// Records is the number of verified records.
	Records int `json:"records"`
	// Params are the allowlisted parameters after replaying all records.
	Params Params `json:"params"`
	// Proposals are the reconstructed proposal views.
	Proposals []ProposalView `json:"proposals"`
}

func recordHash(env recordEnvelope) (string, error) {
	d, err := digestOf(domainRecord, env)
	if err != nil {
		return "", err
	}
	return hexOf(d), nil
}

// appendRecord appends one canonical hash-chained record to st. It refuses a
// non-monotonic timestamp or a record chain beyond the bounded size.
func appendRecord(st *state, kind string, at int64, payload any) error {
	if err := validTime(at); err != nil {
		return err
	}
	if len(st.Records) >= maxRecords {
		return conflict("governance record limit (%d) reached", maxRecords)
	}
	if at < st.UpdatedAt {
		return conflict("record time moved backwards")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("governance: encode %s record: %w", kind, err)
	}
	prev := zeroHash
	seq := int64(1)
	if n := len(st.Records); n > 0 {
		last := st.Records[n-1]
		prev = last.Hash
		seq = last.Seq + 1
	}
	env := recordEnvelope{Seq: seq, Kind: kind, At: at, PrevHash: prev, Payload: raw}
	hash, err := recordHash(env)
	if err != nil {
		return err
	}
	st.Records = append(st.Records, record{
		Seq:      seq,
		Kind:     kind,
		At:       at,
		PrevHash: prev,
		Hash:     hash,
		Payload:  string(raw),
	})
	st.UpdatedAt = at
	return nil
}

// decodeTyped decodes one payload value strictly: unknown fields and trailing
// data reject, null rejects, and the raw bytes must be the exact canonical JSON
// of the decoded value, so two byte strings never name the same record.
func decodeTyped[T any](raw json.RawMessage) (*T, []byte, error) {
	if len(raw) == 0 {
		return nil, nil, fmt.Errorf("empty payload")
	}
	var p *T
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, nil, fmt.Errorf("trailing data after payload")
		}
		return nil, nil, err
	}
	if p == nil {
		return nil, nil, fmt.Errorf("null payload")
	}
	canonical, err := json.Marshal(p)
	if err != nil {
		return nil, nil, err
	}
	if !bytes.Equal(raw, canonical) {
		return nil, nil, fmt.Errorf("payload is not canonical JSON")
	}
	return p, canonical, nil
}

// decodePayload strictly decodes a record payload for kind and returns both
// the typed value and its canonical JSON bytes.
func decodePayload(kind string, raw json.RawMessage) (any, []byte, error) {
	switch kind {
	case recordKindGenesis:
		p, c, err := decodeTyped[genesisPayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	case recordKindProposal:
		p, c, err := decodeTyped[proposalPayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	case recordKindVote:
		p, c, err := decodeTyped[votePayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	case recordKindQueue:
		p, c, err := decodeTyped[queuePayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	case recordKindExecute:
		p, c, err := decodeTyped[executePayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	case recordKindEmergency:
		p, c, err := decodeTyped[emergencyPayload](raw)
		if err != nil {
			return nil, nil, err
		}
		return p, c, nil
	default:
		return nil, nil, fmt.Errorf("unknown record kind %q", kind)
	}
}

// Replay verifies an exported governance record chain from genesis to head.
//
// It checks: contiguous sequence numbers; non-decreasing timestamps; the hash
// chain; canonical payload decoding; every member signature and domain
// separation; complete genesis signatures; vote windows, membership, unique
// votes and quorum; queue and execution outcome, staleness and timelock rules;
// and emergency thresholds, lifetime bounds and overlap rules. It returns an
// error on the first violation.
//
// Replay's trust boundary is the record chain itself. Member-authorized actions
// are non-forgeable without member keys, but the service operator still chooses
// timestamps and availability: an operator can censor calls or, by rewriting
// the whole unsigned envelope chain and backdating timestamps, produce a
// different internally consistent history. External anchoring or independent
// audit is required before this can carry real funds or production authority.
func Replay(records []RecordView) (ReplayResult, error) {
	if len(records) == 0 {
		return ReplayResult{}, fmt.Errorf("governance replay: no records")
	}
	st := &state{}
	prevHash := zeroHash
	prevAt := int64(0)
	hasPrev := false
	for i, rec := range records {
		wantSeq := int64(i + 1)
		if rec.Seq != wantSeq {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d has seq %d, want %d", i+1, rec.Seq, wantSeq)
		}
		if rec.At < 0 {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d has negative time", rec.Seq)
		}
		if hasPrev && rec.At < prevAt {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d moves time backwards (%d < %d)", rec.Seq, rec.At, prevAt)
		}
		if rec.PrevHash != prevHash {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d prevHash mismatch", rec.Seq)
		}
		if i == 0 && rec.Kind != recordKindGenesis {
			return ReplayResult{}, fmt.Errorf("governance replay: record 1 must be genesis")
		}
		payload, canonical, err := decodePayload(rec.Kind, rec.Payload)
		if err != nil {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d (%s) payload: %w", rec.Seq, rec.Kind, err)
		}
		env := recordEnvelope{
			Seq:      rec.Seq,
			Kind:     rec.Kind,
			At:       rec.At,
			PrevHash: rec.PrevHash,
			Payload:  json.RawMessage(canonical),
		}
		hash, err := recordHash(env)
		if err != nil {
			return ReplayResult{}, err
		}
		if rec.Hash != hash {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d hash mismatch", rec.Seq)
		}
		switch rec.Kind {
		case recordKindGenesis:
			p, ok := payload.(*genesisPayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d genesis payload type", rec.Seq)
			}
			err = applyGenesis(st, rec.At, *p)
		case recordKindProposal:
			p, ok := payload.(*proposalPayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d proposal payload type", rec.Seq)
			}
			_, err = applyProposal(st, rec.At, *p)
		case recordKindVote:
			p, ok := payload.(*votePayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d vote payload type", rec.Seq)
			}
			err = applyVote(st, rec.At, *p)
		case recordKindQueue:
			p, ok := payload.(*queuePayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d queue payload type", rec.Seq)
			}
			err = applyQueue(st, rec.At, *p)
		case recordKindExecute:
			p, ok := payload.(*executePayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d execute payload type", rec.Seq)
			}
			err = applyExecute(st, rec.At, *p)
		case recordKindEmergency:
			p, ok := payload.(*emergencyPayload)
			if !ok {
				return ReplayResult{}, fmt.Errorf("governance replay: record %d emergency payload type", rec.Seq)
			}
			err = applyEmergency(st, rec.At, *p)
		default:
			return ReplayResult{}, fmt.Errorf("governance replay: record %d has unknown kind %q", rec.Seq, rec.Kind)
		}
		if err != nil {
			return ReplayResult{}, fmt.Errorf("governance replay: record %d (%s): %w", rec.Seq, rec.Kind, err)
		}
		st.UpdatedAt = rec.At
		prevHash = hash
		prevAt = rec.At
		hasPrev = true
	}
	if st.GenesisHash == "" {
		return ReplayResult{}, errors.New("governance replay: no genesis record")
	}
	return ReplayResult{
		Valid:       true,
		Org:         st.Org,
		GenesisHash: st.GenesisHash,
		HeadHash:    prevHash,
		Records:     len(records),
		Params:      st.Params,
		Proposals:   proposalViewsAt(st, prevAt),
	}, nil
}
