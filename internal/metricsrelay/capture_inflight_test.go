package metricsrelay

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Tests for the in-flight capture overlay (D4): while a keyed, inspected
// forward streams, /capture and /capture/latest serve the call's live
// assistantText extraction off the still-growing response tee — the
// decode-stream face the -cot views poll mid-call. An extraction still
// empty answers nothing — the entry is invisible and the stored record the
// call has not overwritten shows instead — and the overlay ends with the
// forward, error exits included.

// holdOpenUpstream records every request and streams an SSE body in two
// movements: pre is written and flushed at once, post only after release
// fires (or the request's context dies, or the stall clock runs out). The
// forward stays mid-stream while the test polls the capture endpoints —
// exactly the shape the overlay exists for.
func holdOpenUpstream(rec *recorder, pre, post []byte, release chan struct{}) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		w.Write(pre)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		case <-time.After(10 * time.Second):
			return
		}
		w.Write(post)
	}))
}

// openDelta is one openai SSE delta carrying text — the assistant
// material assistantText extracts.
func openDelta(text string) string {
	return "data: " + `{"choices":[{"delta":{"content":"` + text + `"}}]}` + "\n\n"
}

// openThinkDelta is one openai SSE delta carrying reasoning text — the
// other assistant kind assistantText extracts (a kind switch between the
// two keeps each delta its own block, joined by a blank line).
func openThinkDelta(text string) string {
	return "data: " + `{"choices":[{"delta":{"reasoning_content":"` + text + `"}}]}` + "\n\n"
}

// toolCallDelta is one openai SSE tool-call delta — a stream carrying no
// assistant text, the pure tool-call turn whose extraction is empty.
func toolCallDelta() string {
	return "data: " + `{"choices":[{"delta":{"tool_calls":[{"id":"call_1","type":"function","function":{"name":"shell","arguments":"ls"}}]}}]}` + "\n\n"
}

// forwardInBackground POSTs body to rawURL under header from a goroutine —
// the caller holds the forward mid-stream while polling the capture
// endpoints — and reports the response status on the returned channel (-1
// for a transport error).
func forwardInBackground(rawURL string, header http.Header, body []byte) <-chan int {
	done := make(chan int, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, rawURL, bytes.NewReader(body))
		if err != nil {
			done <- -1
			return
		}
		req.Header = header
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- -1
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	return done
}

// awaitUpstreamRequest blocks until the upstream stub has seen n requests,
// failing the test at the deadline — the sync point that guarantees the
// forward is mid-flight before the capture polls start.
func awaitUpstreamRequest(t *testing.T, rec *recorder, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(rec.all()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("the upstream never saw %d requests in time", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitForCapture GETs url until it answers 200 with a record whose response
// equals want, failing the test at the deadline — the poll loop the
// mid-call and just-landed faces both ride, tolerant of the store filing
// a hair after the client's stream ends.
func waitForCapture(t *testing.T, url, want string) CapturedRound {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			var cr CapturedRound
			err = json.NewDecoder(resp.Body).Decode(&cr)
			code := resp.StatusCode
			resp.Body.Close()
			if err == nil && code == http.StatusOK && cr.Response == want {
				return cr
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("GET %s never served the record %q in time", url, want)
	return CapturedRound{}
}

// TestProxyInflightCaptureOverlay pins the overlay on the legacy relay
// path: a streaming keyed call serves its live extraction mid-call, the
// prefill window before any assistant delta falls through to the stored
// record, the latest face keeps the run scope and the newest start among
// concurrent calls, and a call with no material yet and no stored record
// answers capture-absent.
func TestProxyInflightCaptureOverlay(t *testing.T) {
	stagedKey := func(task, role, round, run string) http.Header {
		h := http.Header{}
		h.Set("Authorization", "Bearer task-"+task+"-role-"+role+"-round-"+round+"-run-"+run+"-rk-"+testToken)
		return h
	}

	t.Run("a streaming call serves its live extraction mid-call", func(t *testing.T) {
		rec := &recorder{}
		release := make(chan struct{})
		up := holdOpenUpstream(rec, []byte(openThinkDelta("partial thoughts")), []byte(openDelta("tail text")+"data: [DONE]\n\n"), release)
		defer up.Close()

		_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
		registerRelay(t, root, "w", map[string]string{"openai": up.URL + "/v1"}, nil, nil)
		stagedURL := staged(root, "w", WireOpenAI, up.URL+"/v1") + "/chat/completions"
		prompt := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)

		done := forwardInBackground(stagedURL, stagedKey("if1", "dev", "1", "cafe1"), prompt)
		awaitUpstreamRequest(t, rec, 1)

		// The call is in flight: once the first delta reached the relay's
		// tee, /capture serves the live extraction off the growing buffer —
		// prompt side included — before the call has landed.
		live := waitForCapture(t, root+"/capture?task=if1&role=dev&round=1&run=cafe1", "partial thoughts")
		if live.Prompt != string(prompt) {
			t.Errorf("live prompt = %q, want the request body the tee caught", live.Prompt)
		}

		close(release)
		if code := <-done; code != http.StatusOK {
			t.Fatalf("the held-open forward = %d, want the stream through", code)
		}
		// The overlay ended with the call: the stored record — the whole
		// stream's extraction — is the face now.
		cr := waitForCapture(t, root+"/capture?task=if1&role=dev&round=1&run=cafe1", "partial thoughts\n\ntail text")
		if cr.Prompt != string(prompt) {
			t.Errorf("stored prompt = %q, want the same request side the live face carried", cr.Prompt)
		}
	})

	t.Run("the prefill window falls through to the stored record", func(t *testing.T) {
		rec := &recorder{}
		// The previous call's prose stands stored; the round's next call is
		// a pure tool-call turn whose stream extracts to nothing.
		doneUp := stubUpstream(rec, http.StatusOK, []byte(openDelta("the stored answer")))
		_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
		registerRelay(t, root, "w", map[string]string{"openai": doneUp.URL + "/v1"}, nil, nil)
		h := stagedKey("if2", "dev", "1", "cafe2")
		if status, _ := postRelay(t, staged(root, "w", WireOpenAI, doneUp.URL+"/v1")+"/chat/completions", h, []byte(`{"model":"m","messages":[{"role":"user","content":"fix the bug"}]}`)); status != http.StatusOK {
			t.Fatalf("the storing call = %d, want the forward through", status)
		}
		doneUp.Close()

		release := make(chan struct{})
		up := holdOpenUpstream(rec, []byte(toolCallDelta()), []byte("data: [DONE]\n\n"), release)
		defer up.Close()
		registerRelay(t, root, "w", map[string]string{"openai": up.URL + "/v1"}, nil, nil)
		done := forwardInBackground(staged(root, "w", WireOpenAI, up.URL+"/v1")+"/chat/completions", h, []byte(`{"model":"m","messages":[{"role":"user","content":"run the tests"}]}`))
		awaitUpstreamRequest(t, rec, 2)

		// Mid-call, before any assistant delta: the empty extraction serves
		// nothing and the stored record the call has not overwritten shows.
		waitForCapture(t, root+"/capture?task=if2&role=dev&round=1&run=cafe2", "the stored answer")
		waitForCapture(t, root+"/capture/latest?task=if2", "the stored answer")

		close(release)
		if code := <-done; code != http.StatusOK {
			t.Fatalf("the held-open forward = %d, want the stream through", code)
		}
		// The empty turn filed nothing over the prose (the store's own
		// guard); the prose is still the face.
		waitForCapture(t, root+"/capture?task=if2&role=dev&round=1&run=cafe2", "the stored answer")
	})

	t.Run("the latest face keeps the run scope and the newest start mid-call", func(t *testing.T) {
		rec := &recorder{}
		release1 := make(chan struct{})
		release2 := make(chan struct{})
		up1 := holdOpenUpstream(rec, []byte(openDelta("first run's words")), []byte(openThinkDelta("done")+"data: [DONE]\n\n"), release1)
		defer up1.Close()
		up2 := holdOpenUpstream(rec, []byte(openDelta("second run's words")), []byte(openThinkDelta("done")+"data: [DONE]\n\n"), release2)
		defer up2.Close()

		_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
		registerRelay(t, root, "w", map[string]string{"openai": up1.URL + "/v1"}, nil, nil)
		body := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		done1 := forwardInBackground(staged(root, "w", WireOpenAI, up1.URL+"/v1")+"/chat/completions", stagedKey("if3", "dev", "1", "aaaa1"), body)
		awaitUpstreamRequest(t, rec, 1)

		// The second call starts while the first is mid-flight: its start
		// stamp is the newer one.
		registerRelay(t, root, "w", map[string]string{"openai": up2.URL + "/v1"}, nil, nil)
		done2 := forwardInBackground(staged(root, "w", WireOpenAI, up2.URL+"/v1")+"/chat/completions", stagedKey("if3", "dev", "1", "aaaa2"), body)
		awaitUpstreamRequest(t, rec, 2)

		// The task-wide latest face is the newest-starting live call.
		waitForCapture(t, root+"/capture/latest?task=if3", "second run's words")
		// The run param narrows mid-call exactly as it does at rest: each
		// execution's own live call, and a prefix no live call carries
		// answers nothing.
		waitForCapture(t, root+"/capture/latest?task=if3&run=aaaa1", "first run's words")
		waitForCapture(t, root+"/capture/latest?task=if3&run=aaaa2", "second run's words")
		resp, err := http.Get(root + "/capture/latest?task=if3&run=bbbb9")
		if err != nil {
			t.Fatalf("GET /capture/latest with an unknown run: %v", err)
		}
		code := resp.StatusCode
		resp.Body.Close()
		if code != http.StatusNotFound {
			t.Errorf("GET an unknown run mid-call = %d, want 404", code)
		}

		close(release1)
		close(release2)
		if c := <-done1; c != http.StatusOK {
			t.Fatalf("the first forward = %d, want the stream through", c)
		}
		if c := <-done2; c != http.StatusOK {
			t.Fatalf("the second forward = %d, want the stream through", c)
		}
		// Landed, the two records file under their own runs.
		waitForCapture(t, root+"/capture?task=if3&role=dev&round=1&run=aaaa1", "first run's words\n\ndone")
		waitForCapture(t, root+"/capture?task=if3&role=dev&round=1&run=aaaa2", "second run's words\n\ndone")
	})

	t.Run("a call with no material yet and no stored record answers capture-absent", func(t *testing.T) {
		rec := &recorder{}
		release := make(chan struct{})
		// The upstream accepts the call and holds before writing anything:
		// the pure prefill window with nothing stored under the key.
		up := holdOpenUpstream(rec, nil, []byte(openDelta("late words")+"data: [DONE]\n\n"), release)
		defer up.Close()

		_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
		registerRelay(t, root, "w", map[string]string{"openai": up.URL + "/v1"}, nil, nil)
		done := forwardInBackground(staged(root, "w", WireOpenAI, up.URL+"/v1")+"/chat/completions", stagedKey("if4", "dev", "1", "cafe4"), []byte(`{"model":"m"}`))
		awaitUpstreamRequest(t, rec, 1)

		for _, url := range []string{
			root + "/capture?task=if4&role=dev&round=1&run=cafe4",
			root + "/capture/latest?task=if4",
		} {
			resp, err := http.Get(url)
			if err != nil {
				t.Fatalf("GET %s: %v", url, err)
			}
			code := resp.StatusCode
			resp.Body.Close()
			if code != http.StatusNotFound {
				t.Errorf("GET %s mid-prefill = %d, want 404 — an empty extraction is invisible", url, code)
			}
		}

		close(release)
		if code := <-done; code != http.StatusOK {
			t.Fatalf("the held-open forward = %d, want the stream through", code)
		}
		// Landed, the call's own record files and serves.
		waitForCapture(t, root+"/capture?task=if4&role=dev&round=1&run=cafe4", "late words")
	})
}

// TestManagedProxyInflightCaptureOverlay pins the overlay on the managed
// pool path: a pooled worker's streaming keyed call serves its live
// extraction off the entry-substituted forward's tee, and the overlay ends
// with the forward — the stored record is the face once it lands.
func TestManagedProxyInflightCaptureOverlay(t *testing.T) {
	rec := &recorder{}
	release := make(chan struct{})
	up := holdOpenUpstream(rec, []byte(openThinkDelta("live managed thoughts")), []byte(openDelta("landing words")+"data: [DONE]\n\n"), release)
	defer up.Close()

	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
	_, p, _, ledger, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)

	done := forwardInBackground(staged(root, "w-pool", WireOpenAI, up.URL+"/v1")+"/chat/completions", keyedHeader(WireOpenAI),
		[]byte(`{"model":"glm-managed","messages":[{"role":"user","content":"hi"}]}`))
	awaitUpstreamRequest(t, rec, 1)

	// Mid-call, the keyed key's face is the live extraction.
	waitForCapture(t, root+"/capture?task=w1&role=dev&round=1", "live managed thoughts")
	waitForCapture(t, root+"/capture/latest?task=w1", "live managed thoughts")

	close(release)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("the managed forward = %d, want the stream through", code)
	}
	// Landed: the stored record serves and the ledger row filed.
	waitForCapture(t, root+"/capture?task=w1&role=dev&round=1", "live managed thoughts\n\nlanding words")
	if entries, total, _ := ledger.Query("", 1, 10); total != 1 || len(entries) != 1 {
		t.Errorf("ledger = %d entries, want the one managed provider call", total)
	}
	if p.Snapshot() == nil {
		t.Error("the pooled relay lost its pool face")
	}
}

// TestCappedBufferSnapshot pins the snapshot face the overlay reads: the
// raw captured prefix with no truncation marker (String carries the
// marker), a copy detached from the buffer — the buffer can keep growing
// under a concurrent tee without moving the returned slice — and an empty
// buffer snapshots empty.
func TestCappedBufferSnapshot(t *testing.T) {
	c := newCappedBuffer(8)
	c2 := newCappedBuffer(8)
	c2.Write([]byte("short"))
	if got := c.snapshot(); len(got) != 0 {
		t.Errorf("an empty buffer snapshotted %q, want empty", got)
	}

	c.Write([]byte("short"))
	if got := string(c.snapshot()); got != "short" {
		t.Errorf("snapshot = %q, want the captured bytes", got)
	}
	if got := c.String(); got != "short" {
		t.Errorf("String = %q, want the same bytes unmarked under the cap", got)
	}

	c.Write([]byte(" and overflow past the cap"))
	if got := string(c.snapshot()); got != "short an" {
		t.Errorf("snapshot = %q, want the 8-byte prefix", got)
	}
	if got := c.String(); got == "short an" || len(got) <= 8 {
		t.Errorf("String = %q, want the truncation marker past the cap", got)
	}

	// The snapshot is a copy: scribbling on it leaves the buffer alone.
	snap := c.snapshot()
	for i := range snap {
		snap[i] = 'x'
	}
	if got := string(c.snapshot()); got != "short an" {
		t.Errorf("snapshot after scribbling = %q, want the buffer's own bytes unchanged", got)
	}

	// The buffer can keep growing under the tee's feet — reallocating its
	// backing array — without moving an earlier snapshot's bytes.
	earlier := c2.snapshot()
	c2.Write([]byte(" an"))
	if got := string(earlier); got != "short" {
		t.Errorf("the earlier snapshot moved under later writes: %q, want %q", got, "short")
	}
	if got := string(c2.snapshot()); got != "short an" {
		t.Errorf("snapshot after growth = %q, want the grown prefix", got)
	}
}
