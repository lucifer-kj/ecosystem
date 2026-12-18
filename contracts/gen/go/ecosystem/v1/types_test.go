package ecosystemv1

import (
	"bytes"
	"testing"
)

func TestContextEnvelopeAndWorkerJobRoundTrip(t *testing.T) {
	req := &WorkerJobRequest{
		Envelope: &ContextEnvelope{
			TraceId:        "trace-123",
			WorkspaceId:    "client_a",
			AuthScope:      AuthScopeStandard,
			IdempotencyKey: "idem-1",
			Timestamp:      "2026-12-08T09:00:00Z",
			Channel:        "telegram",
			ChatId:         "999",
		},
		Worker:      "worker-sandbox",
		PayloadJson: []byte(`{"language":"bash","script":"echo hi"}`),
	}
	raw, err := req.Marshal()
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	var decoded WorkerJobRequest
	if err := decoded.Unmarshal(raw); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if decoded.Worker != "worker-sandbox" || decoded.Envelope.TraceId != "trace-123" || decoded.Envelope.AuthScope != AuthScopeStandard {
		t.Fatalf("unexpected decoded request: %+v", decoded)
	}
	if !bytes.Equal(decoded.PayloadJson, req.PayloadJson) {
		t.Fatalf("payload mismatch: %s vs %s", decoded.PayloadJson, req.PayloadJson)
	}
}
