package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

// sender is the HTTP side of the load generator, kept small so outcome
// classification can be tested without sockets.
type sender interface {
	post(ctx context.Context, payloads [][]byte, batch bool) postResult
	close()
}

type postResult struct {
	status  int
	body    []byte
	err     error
	wrote   bool
	startAt time.Time
	ackAt   time.Time
}

type httpSender struct {
	url     string
	client  *http.Client
	timeout time.Duration
}

func newHTTPSender(baseURL string, workers int, timeout time.Duration) *httpSender {
	tr := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   timeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        workers * 2,
		MaxIdleConnsPerHost: workers,
		MaxConnsPerHost:     workers,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
		WriteBufferSize:     64 * 1024,
		ReadBufferSize:      64 * 1024,
	}
	return &httpSender{
		url: baseURL + "/events",
		client: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		timeout: timeout,
	}
}

func (h *httpSender) close() {
	h.client.CloseIdleConnections()
}

func (h *httpSender) post(parent context.Context, payloads [][]byte, batch bool) postResult {
	body := encodeRequest(payloads, batch)
	ctx, cancel := context.WithTimeout(parent, h.timeout)
	defer cancel()

	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteHeaders: func() { wrote.Store(true) },
	}
	start := time.Now()
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, h.url, bytes.NewReader(body))
	if err != nil {
		return postResult{err: err, startAt: start, ackAt: time.Now()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return postResult{err: err, wrote: wrote.Load(), startAt: start, ackAt: time.Now()}
	}
	// Read the body before closing so the connection can be reused.
	read, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	_ = resp.Body.Close()
	return postResult{status: resp.StatusCode, body: read, err: readErr, wrote: true, startAt: start, ackAt: time.Now()}
}

func encodeRequest(payloads [][]byte, batch bool) []byte {
	if len(payloads) == 1 && !batch {
		return payloads[0]
	}
	n := 2 + len(payloads) - 1
	for _, p := range payloads {
		n += len(p)
	}
	buf := make([]byte, 0, n)
	buf = append(buf, '[')
	for i, p := range payloads {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, p...)
	}
	buf = append(buf, ']')
	return buf
}

type acceptedResponse struct {
	Offset int64 `json:"offset"`
}

type batchResponse struct {
	Accepted int             `json:"accepted"`
	Offsets  []int64         `json:"offsets"`
	Rejected []rejectedEntry `json:"rejected"`
}

type rejectedEntry struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

type eventResult struct {
	outcome truth.Outcome
	offset  *int64
	status  int
	err     string
}

// classify turns one HTTP exchange into a per-event outcome. A response status
// is authoritative for acceptance. A transport error is only a definite
// failure when no request headers were written; after that the event may have
// reached the log even though the client saw no acknowledgement.
func classify(res postResult, count int, batch bool) []eventResult {
	out := make([]eventResult, count)
	if res.status == 0 {
		outcome := truth.Ambiguous
		if !res.wrote {
			outcome = truth.Failed
		}
		for i := range out {
			out[i] = eventResult{outcome: outcome, err: res.err.Error()}
		}
		return out
	}

	switch {
	case res.status >= 200 && res.status < 300:
		if batch {
			var br batchResponse
			decodeErr := ""
			if err := json.Unmarshal(res.body, &br); err != nil {
				decodeErr = "response: " + err.Error()
			}
			rejected := make(map[int]string, len(br.Rejected))
			for _, r := range br.Rejected {
				rejected[r.Index] = r.Reason
			}
			offsetAt := 0
			for i := range out {
				if reason, bad := rejected[i]; bad {
					out[i] = eventResult{outcome: truth.Rejected, status: res.status, err: reason}
					continue
				}
				r := eventResult{outcome: truth.Accepted, status: res.status}
				if offsetAt < len(br.Offsets) {
					v := br.Offsets[offsetAt]
					r.offset = &v
					offsetAt++
				}
				if decodeErr != "" {
					r.err = decodeErr
				}
				out[i] = r
			}
			return out
		}
		var ar acceptedResponse
		r := eventResult{outcome: truth.Accepted, status: res.status}
		if err := json.Unmarshal(res.body, &ar); err != nil {
			r.err = "response: " + err.Error()
		} else {
			v := ar.Offset
			r.offset = &v
		}
		if count > 0 {
			out[0] = r
		}
		for i := 1; i < count; i++ {
			out[i] = r
		}
		return out

	case res.status == http.StatusServiceUnavailable:
		// The service answers 503 only when the log refused the write and
		// guarantees that no event in the request became visible.
		for i := range out {
			out[i] = eventResult{outcome: truth.Rejected, status: res.status, err: reasonFrom(res.body, "log_unavailable")}
		}
		return out
	case res.status >= 400 && res.status < 500:
		reason := reasonFrom(res.body, strconv.Itoa(res.status))
		for i := range out {
			out[i] = eventResult{outcome: truth.Rejected, status: res.status, err: reason}
		}
		return out
	default:
		for i := range out {
			out[i] = eventResult{outcome: truth.Ambiguous, status: res.status, err: fmt.Sprintf("unexpected status %d", res.status)}
		}
		return out
	}
}

func reasonFrom(body []byte, fallback string) string {
	var r struct {
		Reason string `json:"reason"`
	}
	if json.Unmarshal(body, &r) == nil && r.Reason != "" {
		return r.Reason
	}
	return fallback
}
