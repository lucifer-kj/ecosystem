package ecosystemv1

import (
	"fmt"
	"math"
)

// AuthScope mirrors ecosystem.v1.AuthScope in envelope.proto.
type AuthScope int32

const (
	AuthScopeUnspecified AuthScope = 0
	AuthScopeReadOnly    AuthScope = 1
	AuthScopeStandard    AuthScope = 2
	AuthScopeElevated    AuthScope = 3
)

func ParseAuthScope(s string) AuthScope {
	switch s {
	case "read_only":
		return AuthScopeReadOnly
	case "standard":
		return AuthScopeStandard
	case "elevated":
		return AuthScopeElevated
	default:
		return AuthScopeUnspecified
	}
}

func (a AuthScope) String() string {
	switch a {
	case AuthScopeReadOnly:
		return "read_only"
	case AuthScopeStandard:
		return "standard"
	case AuthScopeElevated:
		return "elevated"
	default:
		return "unspecified"
	}
}

type ContextEnvelope struct {
	TraceId        string
	WorkspaceId    string
	AuthScope      AuthScope
	IdempotencyKey string
	Timestamp      string
	Channel        string
	SenderId       string
	ChatId         string
	Text           string
	Tier           string
	ApprovalToken  string
}

type AgentReplyEvent struct {
	Envelope  *ContextEnvelope
	Status    string
	VaultHits int32
	Provider  string
	Model     string
	Reply     string
}

type WorkerJobRequest struct {
	Envelope    *ContextEnvelope
	Worker      string
	PayloadJson []byte
}

type WorkerJobResult struct {
	Envelope   *ContextEnvelope
	Worker     string
	Status     string
	OutputJson []byte
	Error      string
}

type SentinelAlertEvent struct {
	Envelope   *ContextEnvelope
	Service    string
	Target     string
	Url        string
	StatusCode int32
	Error      string
	Summary    string
}

type DailyBriefEvent struct {
	Envelope        *ContextEnvelope
	Service         string
	Bullets         []string
	ScopeCreepFlags []string
}

type QueryJobRequest struct {
	Envelope *ContextEnvelope
	Query    string
}

func (m *QueryJobRequest) Marshal() ([]byte, error) {
	var b []byte
	if m.Envelope != nil {
		eb, err := m.Envelope.Marshal()
		if err != nil {
			return nil, err
		}
		b = appendBytes(b, 1, eb)
	}
	b = appendString(b, 2, m.Query)
	return b, nil
}

// --- Minimal Protobuf v3 wire-format helpers (zero external deps) ---

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendTag(b []byte, field uint32, wireType uint8) []byte {
	return appendVarint(b, uint64(field<<3|uint32(wireType)))
}

func appendString(b []byte, field uint32, s string) []byte {
	if s == "" {
		return b
	}
	b = appendTag(b, field, 2)
	b = appendVarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendBytes(b []byte, field uint32, data []byte) []byte {
	if len(data) == 0 {
		return b
	}
	b = appendTag(b, field, 2)
	b = appendVarint(b, uint64(len(data)))
	return append(b, data...)
}

func consumeVarint(b []byte) (uint64, int, error) {
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << (7 * i)
		if c < 0x80 {
			return v, i + 1, nil
		}
	}
	return 0, 0, fmt.Errorf("invalid varint")
}

func consumeBytes(b []byte) ([]byte, int, error) {
	n, k, err := consumeVarint(b)
	if err != nil {
		return nil, 0, err
	}
	if n > math.MaxInt || uint64(len(b)-k) < n {
		return nil, 0, fmt.Errorf("truncated length-delimited field")
	}
	end := k + int(n)
	return b[k:end], end, nil
}

func skipField(b []byte, wireType uint8) (int, error) {
	switch wireType {
	case 0:
		_, n, err := consumeVarint(b)
		return n, err
	case 1:
		if len(b) < 8 {
			return 0, fmt.Errorf("truncated fixed64")
		}
		return 8, nil
	case 2:
		_, n, err := consumeBytes(b)
		return n, err
	case 5:
		if len(b) < 4 {
			return 0, fmt.Errorf("truncated fixed32")
		}
		return 4, nil
	default:
		return 0, fmt.Errorf("unsupported wire type %d", wireType)
	}
}

func (m *ContextEnvelope) Marshal() ([]byte, error) {
	var b []byte
	b = appendString(b, 1, m.TraceId)
	b = appendString(b, 2, m.WorkspaceId)
	if m.AuthScope != 0 {
		b = appendTag(b, 3, 0)
		b = appendVarint(b, uint64(m.AuthScope))
	}
	b = appendString(b, 4, m.IdempotencyKey)
	b = appendString(b, 5, m.Timestamp)
	b = appendString(b, 6, m.Channel)
	b = appendString(b, 7, m.SenderId)
	b = appendString(b, 8, m.ChatId)
	b = appendString(b, 9, m.Text)
	b = appendString(b, 10, m.Tier)
	b = appendString(b, 11, m.ApprovalToken)
	return b, nil
}

func (m *ContextEnvelope) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.TraceId = string(v)
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.WorkspaceId = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeVarint(b)
			if err != nil {
				return err
			}
			m.AuthScope = AuthScope(v)
			b = b[k:]
		case 4:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.IdempotencyKey = string(v)
			b = b[k:]
		case 5:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Timestamp = string(v)
			b = b[k:]
		case 6:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Channel = string(v)
			b = b[k:]
		case 7:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.SenderId = string(v)
			b = b[k:]
		case 8:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.ChatId = string(v)
			b = b[k:]
		case 9:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Text = string(v)
			b = b[k:]
		case 10:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Tier = string(v)
			b = b[k:]
		case 11:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.ApprovalToken = string(v)
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}

func (m *AgentReplyEvent) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Envelope = &ContextEnvelope{}
			if err := m.Envelope.Unmarshal(v); err != nil {
				return err
			}
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Status = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeVarint(b)
			if err != nil {
				return err
			}
			m.VaultHits = int32(v)
			b = b[k:]
		case 4:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Provider = string(v)
			b = b[k:]
		case 5:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Model = string(v)
			b = b[k:]
		case 6:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Reply = string(v)
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}

func (m *WorkerJobRequest) Marshal() ([]byte, error) {
	var b []byte
	if m.Envelope != nil {
		eb, err := m.Envelope.Marshal()
		if err != nil {
			return nil, err
		}
		b = appendBytes(b, 1, eb)
	}
	b = appendString(b, 2, m.Worker)
	b = appendBytes(b, 3, m.PayloadJson)
	return b, nil
}

func (m *WorkerJobRequest) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Envelope = &ContextEnvelope{}
			if err := m.Envelope.Unmarshal(v); err != nil {
				return err
			}
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Worker = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.PayloadJson = append([]byte(nil), v...)
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}

func (m *WorkerJobResult) Marshal() ([]byte, error) {
	var b []byte
	if m.Envelope != nil {
		eb, err := m.Envelope.Marshal()
		if err != nil {
			return nil, err
		}
		b = appendBytes(b, 1, eb)
	}
	b = appendString(b, 2, m.Worker)
	b = appendString(b, 3, m.Status)
	b = appendBytes(b, 4, m.OutputJson)
	b = appendString(b, 5, m.Error)
	return b, nil
}

func (m *WorkerJobResult) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Envelope = &ContextEnvelope{}
			if err := m.Envelope.Unmarshal(v); err != nil {
				return err
			}
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Worker = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Status = string(v)
			b = b[k:]
		case 4:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.OutputJson = append([]byte(nil), v...)
			b = b[k:]
		case 5:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Error = string(v)
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}

func (m *SentinelAlertEvent) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Envelope = &ContextEnvelope{}
			if err := m.Envelope.Unmarshal(v); err != nil {
				return err
			}
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Service = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Target = string(v)
			b = b[k:]
		case 4:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Url = string(v)
			b = b[k:]
		case 5:
			v, k, err := consumeVarint(b)
			if err != nil {
				return err
			}
			m.StatusCode = int32(v)
			b = b[k:]
		case 6:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Error = string(v)
			b = b[k:]
		case 8:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Summary = string(v)
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}

func (m *DailyBriefEvent) Unmarshal(b []byte) error {
	for len(b) > 0 {
		tag, n, err := consumeVarint(b)
		if err != nil {
			return err
		}
		b = b[n:]
		field := uint32(tag >> 3)
		wt := uint8(tag & 0x7)
		switch field {
		case 1:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Envelope = &ContextEnvelope{}
			if err := m.Envelope.Unmarshal(v); err != nil {
				return err
			}
			b = b[k:]
		case 2:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Service = string(v)
			b = b[k:]
		case 3:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.Bullets = append(m.Bullets, string(v))
			b = b[k:]
		case 4:
			v, k, err := consumeBytes(b)
			if err != nil {
				return err
			}
			m.ScopeCreepFlags = append(m.ScopeCreepFlags, string(v))
			b = b[k:]
		default:
			k, err := skipField(b, wt)
			if err != nil {
				return err
			}
			b = b[k:]
		}
	}
	return nil
}
