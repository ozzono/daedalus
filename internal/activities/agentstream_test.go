package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// piToolExecLine renders one pi tool_execution_start stream line: the
// generated call id, the tool name, and the raw args object — the shape
// piToolExecEvent parses (pi.dev/docs/latest/json).
func piToolExecLine(id, tool, args string) string {
	return fmt.Sprintf(`{"type":"tool_execution_start","id":%q,"toolName":%q,"args":%s}`, id, tool, args)
}

// TestCanonicalJSONIdentity pins the loop identity's normalization: two
// emissions of the same call encode equal canonical strings regardless of
// key order or spacing, any value or type difference stays distinct —
// number literals verbatim, so adjacent integers above float64's precision
// never alias onto one identity — and bytes that do not re-encode fall
// through raw so byte-identical repeats still compare equal.
func TestCanonicalJSONIdentity(t *testing.T) {
	cases := []struct {
		name      string
		a, b      string
		wantEqual bool
	}{
		{"key order does not matter", `{"command":"ls","path":"."}`, `{"path":".","command":"ls"}`, true},
		{"spacing does not matter", `{ "command" : "ls" }`, `{"command":"ls"}`, true},
		{"nested keys sort too", `{"o":{"x":1,"y":2}}`, `{"o":{"y":2,"x":1}}`, true},
		{"a value difference stays distinct", `{"command":"ls"}`, `{"command":"ls -la"}`, false},
		{"a type difference stays distinct", `{"n":"1"}`, `{"n":1}`, false},
		{"adjacent big integers stay distinct", `{"n":1234567890123456789}`, `{"n":1234567890123456788}`, false},
		{"trailing data falls through raw", `{"a":1} junk`, `{"a":1} junk`, true},
		{"non-json bytes fall through raw", `not json`, `not json`, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			gotEqual := canonicalJSON(json.RawMessage(c.a)) == canonicalJSON(json.RawMessage(c.b))
			if gotEqual != c.wantEqual {
				t.Errorf("canonicalJSON(%s) == canonicalJSON(%s) = %v, want %v", c.a, c.b, gotEqual, c.wantEqual)
			}
		})
	}
}

// TestGenerationArtifactReason pins the artifact-family match: the
// underscore token and its spaced prose decide, case-insensitively, and
// free text around them never does — a near-miss stem, reordered prose, or
// an unrelated reason stays out of the family and its round rides the
// exhaustion face (the bounded mis-bucket the match accepts, never silent
// wrong work).
func TestGenerationArtifactReason(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   bool
	}{
		{"the underscore token", "incomplete_tool_call: the tool call arrived truncated", true},
		{"the spaced prose", "the serving wire refused the incomplete tool call mid-stream", true},
		{"case-insensitive underscore", "Incomplete_Tool_Call while streaming the turn", true},
		{"case-insensitive prose", "an incomplete tool call was refused by the wire", true},
		{"embedded in a longer reason", "provider said: incomplete_tool_call (turn 3)", true},
		{"near-miss stem stays out", "incomplete_tool: the turn arrived truncated", false},
		{"reordered prose stays out", "tool call incomplete: retry the turn", false},
		{"a status code is not an artifact", "429 rate limited", false},
		{"the empty reason", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := generationArtifactReason(c.reason); got != c.want {
				t.Errorf("generationArtifactReason(%q) = %v, want %v", c.reason, got, c.want)
			}
		})
	}
}

// writeStream feeds one completed line per write, asserting the writer
// contract each time: the tee is transparent — full length accepted, no
// error — whatever the bytes carry.
func writeStream(t *testing.T, w *piToolLoopWatcher, lines ...string) {
	t.Helper()
	for _, line := range lines {
		p := []byte(line + "\n")
		n, err := w.Write(p)
		if err != nil || n != len(p) {
			t.Fatalf("Write(%q) = (%d, %v), want (%d, nil)", line, n, err, len(p))
		}
	}
}

// TestPiToolLoopWatcher pins the kill decision on the parsed stream:
// toolLoopThreshold consecutive identical tool calls — identity = tool
// name plus canonicalized arguments, the generated call id excluded (every
// line below carries a fresh id) — fire the kill exactly once, while two
// identical calls, a distinct call between repeats, a differing argument,
// and interleaved non-tool or malformed lines never do. The interleaved
// case is the real-stream shape: pi folds message events between tool
// calls, so a streak broken by them would never fire at all.
func TestPiToolLoopWatcher(t *testing.T) {
	identical := func(n int) []string {
		lines := make([]string, n)
		for i := range lines {
			lines[i] = piToolExecLine(fmt.Sprintf("call-%d", i), "bash", `{"command":"ls"}`)
		}
		return lines
	}
	noise := []string{
		`{"type":"message_update","message":{"role":"assistant"}}`,
		`this line is not json at all`,
	}
	cases := []struct {
		name      string
		lines     []string
		wantFired bool
	}{
		{"third identical call fires", identical(toolLoopThreshold), true},
		{"two identical calls stay under the threshold", identical(toolLoopThreshold - 1), false},
		{"five identical calls still kill exactly once", identical(5), true},
		{"a distinct tool resets the streak", append(append(identical(2),
			piToolExecLine("call-x", "edit", `{"path":"a.go"}`)), identical(2)...), false},
		{"a differing argument stays distinct", []string{
			piToolExecLine("c1", "bash", `{"command":"ls"}`),
			piToolExecLine("c2", "bash", `{"command":"ls"}`),
			piToolExecLine("c3", "bash", `{"command":"ls -la"}`),
		}, false},
		{"key order and spacing do not change the identity", []string{
			piToolExecLine("c1", "bash", `{"command":"ls","path":"."}`),
			piToolExecLine("c2", "bash", `{ "path": ".", "command": "ls" }`),
			piToolExecLine("c3", "bash", `{"path":".","command":"ls"}`),
		}, true},
		{"non-tool and malformed lines never reset the streak",
			append(append(append(append(append(append([]string{},
				noise...), identical(1)...), noise...), identical(1)...), noise...), identical(1)...), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			kills := 0
			w := &piToolLoopWatcher{kill: func() { kills++ }}
			writeStream(t, w, c.lines...)
			if w.fired != c.wantFired {
				t.Errorf("fired = %v, want %v", w.fired, c.wantFired)
			}
			wantKills := 0
			if c.wantFired {
				wantKills = 1
			}
			if kills != wantKills {
				t.Errorf("kill called %d times, want %d", kills, wantKills)
			}
		})
	}
}

// TestPiToolLoopWatcherPartialLines pins the carry between writes: an
// event split across writes counts once, when its line completes — a
// partial write is never a call, and a dropped remainder never loses one.
func TestPiToolLoopWatcherPartialLines(t *testing.T) {
	kills := 0
	w := &piToolLoopWatcher{kill: func() { kills++ }}
	// The first call arrives split across two writes; the second rides the
	// write that completes the first. A phantom count from the partial
	// would reach the threshold on the second real call.
	parts := []string{
		`{"type":"tool_exec`,
		`ution_start","id":"c1","toolName":"bash","args":{"command":"ls"}}` + "\n" +
			piToolExecLine("c2", "bash", `{"command":"ls"}`) + "\n",
	}
	for _, p := range parts {
		if n, err := w.Write([]byte(p)); err != nil || n != len(p) {
			t.Fatalf("Write(%q) = (%d, %v), want (%d, nil)", p, n, err, len(p))
		}
	}
	if w.fired {
		t.Fatal("two real identical calls fired the kill: a partial write was counted as a call")
	}
	writeStream(t, w, piToolExecLine("c3", "bash", `{"command":"ls"}`))
	if !w.fired || kills != 1 {
		t.Errorf("after the third identical call: fired = %v, kills = %d, want the kill fired once", w.fired, kills)
	}
}

// TestHandsCotWatcherMirrorsAndClaims pins the mirror the freshness faces
// serve hands from: the started event names the conversation — correlated
// into the round's ownership claim through the jailed wiring's
// recordClaimSession, the mid-flight attribution the leg exists for — and
// prose-bearing events overwrite <HandsSessionsDir>/<session>.txt
// last-wins, while blank prose and prose-less kinds (usage) write nothing,
// prose before a started event has nowhere to land, and a line split
// across writes folds once its line completes. The one session file is
// the dir's only content.
func TestHandsCotWatcherMirrorsAndClaims(t *testing.T) {
	fakeHome(t) // the claim record hangs off the home
	wt := t.TempDir()

	inActivityEnv(t, func(ctx context.Context) error {
		// The jailed wiring: the round claims before spawn, the watcher
		// correlates the started event's session into that claim.
		claimRound(ctx, wt, "hands", RoleDev, "")
		w := &handsCotWatcher{
			worktree: wt,
			claim:    func(id string) { recordClaimSession(ctx, wt, id) },
		}
		write := func(p string) error {
			n, err := w.Write([]byte(p))
			if err != nil || n != len(p) {
				return fmt.Errorf("Write(%q) = (%d, %v), want (%d, nil)", p, n, err, len(p))
			}
			return nil
		}
		// Prose with no session yet, then the started line arriving split
		// across writes; a prose-less usage event and a blank text event
		// ride between the prose turns.
		if err := write(`{"kind":"text","payload":{"text":"premature"}}` + "\n"); err != nil {
			return err
		}
		if err := write(`{"round_id":"r-1","seq":0,"kind":"started","pay`); err != nil {
			return err
		}
		if err := write(`load":{"session":"sess-watch"}}` + "\n" +
			`{"kind":"usage","payload":{"input_tokens":10}}` + "\n" +
			`{"kind":"text","payload":{"text":"  "}}` + "\n" +
			`{"kind":"text","payload":{"text":"first words"}}` + "\n"); err != nil {
			return err
		}
		if err := write(`{"kind":"delivered","payload":{"payload":{"summary":"final words","files_changed":["a.go"]}}}` + "\n"); err != nil {
			return err
		}

		// The literal layout, not a helper: the mirror must land in the
		// scratch store's sessions dir — the dir the staged config's git
		// exclusion covers and a wiped worktree takes with it. A mirror
		// written anywhere else strands the faces' hands leg.
		want := filepath.Join(wt, handsScratchDir, "sessions", "sess-watch.txt")
		data, err := os.ReadFile(want)
		if err != nil {
			return fmt.Errorf("read the mirror %s: %v", want, err)
		}
		if got := string(data); got != "final words" {
			return fmt.Errorf("mirror = %q, want the last prose last-wins", got)
		}
		entries, err := os.ReadDir(HandsSessionsDir(wt))
		if err != nil {
			return fmt.Errorf("list the mirror dir: %v", err)
		}
		if len(entries) != 1 {
			return fmt.Errorf("mirror dir holds %d files, want the one session's alone (prose before a session, blank prose, and usage wrote nothing)", len(entries))
		}

		claim, ok := RoundAttributionFor(wt, "", "hands", "")
		if !ok || claim.SessionID != "sess-watch" {
			return fmt.Errorf("claim = %+v (ok %v), want the hands claim correlated to sess-watch", claim, ok)
		}
		return nil
	})
}

// TestHandsStuckClassify pins handsStuck's classification table: only the
// failed event's class field decides — "stuck" lands with its reason in the
// composite, which is never empty on a match (a missing reason must not
// launder the class back into the generic failure path), every other class
// stays untracked (retriable belongs to agentAPIError, the rest to the
// generic path), and last-wins is total past any later event, mirroring
// agentAPIError's stream-terminal semantics.
func TestHandsStuckClassify(t *testing.T) {
	cases := []struct {
		name   string
		stdout string
		want   string
	}{
		{"stuck kill with reason", `{"kind":"failed","payload":{"class":"stuck","reason":"no wire events for 14m0s"}}`,
			"class stuck: no wire events for 14m0s"},
		{"stuck without a reason is never empty", `{"kind":"failed","payload":{"class":"stuck"}}`,
			"class stuck: "},
		{"last stuck wins", `{"kind":"failed","payload":{"class":"stuck","reason":"first"}}` + "\n" +
			`{"kind":"failed","payload":{"class":"stuck","reason":"second"}}`,
			"class stuck: second"},
		{"last-wins is total past any later event", `{"kind":"failed","payload":{"class":"stuck","reason":"first"}}` + "\n" +
			`{"kind":"started","payload":{"session":"s-9"}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`,
			"class stuck: first"},
		{"retriable belongs to the api-error face", `{"kind":"failed","payload":{"class":"retriable","reason":"connection refused"}}`, ""},
		{"other classes stay generic", `{"kind":"failed","payload":{"class":"no-delivery","reason":"loop guard"}}` + "\n" +
			`{"kind":"failed","payload":{"class":"terminal","reason":"unusable response"}}`, ""},
		{"clean stream", `{"kind":"started","payload":{"session":"s"}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`, ""},
		{"non-json lines ignored", "not json", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := handsStuck(c.stdout); got != c.want {
				t.Errorf("handsStuck(%q) = %q, want %q", c.stdout, got, c.want)
			}
		})
	}
}

// TestHandsNoDeliveryClassify pins handsNoDelivery's classification table:
// only the failed event's class field decides — both faces of the deliver
// contract's watchdog family, "no-delivery" (every turn completed but none
// ended in the forced delivery tool call) and "delivery-invalid" (the
// delivery came but violated the deliver contract's schema), land with
// their reasons in the composite, which names the matched class verbatim
// and is never empty on a match; every other class stays untracked (stuck
// belongs to handsStuck, retriable to agentAPIError, the rest to the
// generic path), and last-wins is total past any later event and across
// the family's faces. The faces are mutually exclusive in a real stream
// (one terminal failed event, one class per event), so the sibling parsers
// must stay deaf to each other's class — pinned from both directions on
// the same streams.
func TestHandsNoDeliveryClassify(t *testing.T) {
	stuckStream := `{"kind":"failed","payload":{"class":"stuck","reason":"no wire events for 14m0s"}}`
	noDeliveryStream := `{"kind":"failed","payload":{"class":"no-delivery","reason":"2 strikes with no delivery tool call"}}`
	deliveryInvalidStream := `{"kind":"failed","payload":{"class":"delivery-invalid","reason":"the delivery violates the schema again: payload.files_changed is not a array"}}`
	cases := []struct {
		name   string
		stdout string
		want   string
	}{
		{"no-delivery kill with reason", noDeliveryStream,
			"class no-delivery: 2 strikes with no delivery tool call"},
		{"no-delivery without a reason is never empty", `{"kind":"failed","payload":{"class":"no-delivery"}}`,
			"class no-delivery: "},
		{"last no-delivery wins", `{"kind":"failed","payload":{"class":"no-delivery","reason":"first"}}` + "\n" +
			`{"kind":"failed","payload":{"class":"no-delivery","reason":"second"}}`,
			"class no-delivery: second"},
		{"last-wins is total past any later event", `{"kind":"failed","payload":{"class":"no-delivery","reason":"first"}}` + "\n" +
			`{"kind":"started","payload":{"session":"s-9"}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`,
			"class no-delivery: first"},
		{"delivery-invalid kill with reason", deliveryInvalidStream,
			"class delivery-invalid: the delivery violates the schema again: payload.files_changed is not a array"},
		{"delivery-invalid without a reason is never empty", `{"kind":"failed","payload":{"class":"delivery-invalid"}}`,
			"class delivery-invalid: "},
		{"last family win spans both faces", `{"kind":"failed","payload":{"class":"no-delivery","reason":"first"}}` + "\n" +
			`{"kind":"failed","payload":{"class":"delivery-invalid","reason":"second"}}`,
			"class delivery-invalid: second"},
		{"stuck belongs to the stuck face", stuckStream, ""},
		{"retriable belongs to the api-error face", `{"kind":"failed","payload":{"class":"retriable","reason":"connection refused"}}`, ""},
		{"other classes stay generic", `{"kind":"failed","payload":{"class":"terminal","reason":"unusable response"}}`, ""},
		{"clean stream", `{"kind":"started","payload":{"session":"s"}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`, ""},
		{"non-json lines ignored", "not json", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := handsNoDelivery(c.stdout); got != c.want {
				t.Errorf("handsNoDelivery(%q) = %q, want %q", c.stdout, got, c.want)
			}
		})
	}
	// Mutual exclusivity, both directions: a stuck class never mints the
	// no-delivery face, and neither family class — no-delivery or
	// delivery-invalid — ever mints the stuck face.
	if got := handsStuck(noDeliveryStream); got != "" {
		t.Errorf("handsStuck(no-delivery stream) = %q, want empty", got)
	}
	if got := handsNoDelivery(stuckStream); got != "" {
		t.Errorf("handsNoDelivery(stuck stream) = %q, want empty", got)
	}
	if got := handsStuck(deliveryInvalidStream); got != "" {
		t.Errorf("handsStuck(delivery-invalid stream) = %q, want empty", got)
	}
}

// TestHandsTextEvents pins the salvage capture: the text of a hands
// round's last substantive output — the prose a deliver-contract kill
// strands in the stream. The candidates are the text events' prose (the
// probe-settled live shape, the prose flat on the payload) and the refused
// deliver tool calls' passthrough content (payload.call.args.content — a
// delivery-invalid kill's authoritative deliverable rides the delivery the
// contract rejected, decoded content-only past schema-invalid siblings),
// and the last candidate non-blank after trimming wins, never a
// concatenation — the watchdog strikes regenerate byte-identical prose, so
// joining them would hand the consumer a duplicated plan, and blank-only
// events never win. The deeper text drift fallbacks (the body under a
// nested payload key, then a bare JSON string) stay pinned; a total shape
// drift degrades to "" rather than a wrong plan, non-candidate events and
// malformed lines are ignored.
func TestHandsTextEvents(t *testing.T) {
	cases := []struct {
		name   string
		stdout string
		want   string
	}{
		{"live shape: prose flat on the payload", `{"kind":"text","payload":{"text":"the plan"}}`, "the plan"},
		{"live shape last-wins across identical strikes", `{"kind":"text","payload":{"text":"first strike"}}` + "\n" +
			`{"kind":"text","payload":{"text":"first strike"}}`,
			"first strike"},
		{"live shape last non-empty wins over an earlier one", `{"kind":"text","payload":{"text":"old"}}` + "\n" +
			`{"kind":"text","payload":{"text":"new"}}`,
			"new"},
		{"live shape empty text skipped, earlier non-empty wins", `{"kind":"text","payload":{"text":"the plan"}}` + "\n" +
			`{"kind":"text","payload":{"text":""}}`,
			"the plan"},
		{"shapes mixed, last non-empty wins", `{"kind":"text","payload":{"payload":{"text":"old"}}}` + "\n" +
			`{"kind":"text","payload":{"text":"new"}}`,
			"new"},
		{"nested object payload shape", `{"kind":"text","payload":{"payload":{"text":"the plan"}}}`, "the plan"},
		{"bare string payload shape", `{"kind":"text","payload":{"payload":"the plan"}}`, "the plan"},
		// The delivery-invalid kill's capture: the refused deliver tool
		// call's args.content — the live 2026-11-30 shape, whose args
		// carry the schema-invalid sibling (files_changed a string where
		// the contract wants an array — the field that triggered the
		// class) the content-only decode must survive.
		{"live delivery-invalid kill: refused deliver content wins over a blank text event",
			`{"kind":"tool_call","payload":{"call":{"id":"call_04012700","name":"deliver","args":{"summary":"Plan review complete","files_changed":"","content":"# Plan Review\n\nthe adder overflows on large inputs\n\nCHANGES_REQUESTED"}}}}` + "\n" +
				`{"kind":"text","payload":{"text":"\n\n"}}`,
			"# Plan Review\n\nthe adder overflows on large inputs\n\nCHANGES_REQUESTED"},
		{"deliver content is the last word over an earlier text event",
			`{"kind":"text","payload":{"text":"narration"}}` + "\n" +
				`{"kind":"tool_call","payload":{"call":{"name":"deliver","args":{"content":"the refused review"}}}}`,
			"the refused review"},
		{"a substantive text event after the deliver call wins over it",
			`{"kind":"tool_call","payload":{"call":{"name":"deliver","args":{"content":"the refused review"}}}}` + "\n" +
				`{"kind":"text","payload":{"text":"the real last word"}}`,
			"the real last word"},
		{"non-deliver tool calls ignored",
			`{"kind":"tool_call","payload":{"call":{"name":"bash","args":{"command":"echo","content":"forge"}}}}` + "\n" +
				`{"kind":"text","payload":{"text":"the plan"}}`,
			"the plan"},
		{"a deliver call without content never wins",
			`{"kind":"text","payload":{"text":"the plan"}}` + "\n" +
				`{"kind":"tool_call","payload":{"call":{"name":"deliver","args":{"summary":"s"}}}}`,
			"the plan"},
		{"malformed tool_call payload ignored",
			`{"kind":"tool_call","payload":{"result":"ok"}}` + "\n" +
				`{"kind":"text","payload":{"text":"the plan"}}`,
			"the plan"},
		{"last text wins, never concatenated", `{"kind":"text","payload":{"payload":{"text":"first strike"}}}` + "\n" +
			`{"kind":"text","payload":{"payload":{"text":"first strike"}}}`,
			"first strike"},
		{"empty text events skipped, earlier non-empty wins", `{"kind":"text","payload":{"payload":{"text":"the plan"}}}` + "\n" +
			`{"kind":"text","payload":{"payload":{"text":""}}}`,
			"the plan"},
		{"last non-empty wins over an earlier one", `{"kind":"text","payload":{"payload":{"text":"old"}}}` + "\n" +
			`{"kind":"text","payload":{"payload":{"text":"new"}}}`,
			"new"},
		{"non-text kinds ignored", `{"kind":"started","payload":{"session":"s"}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}` + "\n" +
			`{"kind":"text","payload":{"text":"the plan"}}`,
			"the plan"},
		{"failed events ignored", `{"kind":"failed","payload":{"class":"no-delivery","reason":"killed"}}` + "\n" +
			`{"kind":"text","payload":{"text":"the plan"}}`,
			"the plan"},
		{"malformed lines ignored", "not json" + "\n" +
			`{"kind":"text","payload":{"text":"the plan"}}`,
			"the plan"},
		{"payload shape drift degrades to empty", `{"kind":"text","payload":{"payload":{"nope":1}}}`, ""},
		{"no text events at all", `{"kind":"started","payload":{"session":"s"}}`, ""},
		{"plain text lines ignored", "hands said something", ""},
		{"empty stream", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := handsTextEvents(c.stdout); got != c.want {
				t.Errorf("handsTextEvents(%q) = %q, want %q", c.stdout, got, c.want)
			}
		})
	}
}

// TestGenerationArtifactReason pins the artifact-family match: the
// underscore token and its spaced prose decide, case-insensitively, and
// free text around them never does — a near-miss stem, reordered prose, or
// an unrelated reason stays out of the family and its round rides the
// exhaustion face (the bounded mis-bucket the match accepts, never silent
// wrong work).
func TestGenerationArtifactReason(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   bool
	}{
		{"the underscore token", "incomplete_tool_call: the tool call arrived truncated", true},
		{"the spaced prose", "the serving wire refused the incomplete tool call mid-stream", true},
		{"case-insensitive underscore", "Incomplete_Tool_Call while streaming the turn", true},
		{"case-insensitive prose", "an incomplete tool call was refused by the wire", true},
		{"embedded in a longer reason", "provider said: incomplete_tool_call (turn 3)", true},
		{"near-miss stem stays out", "incomplete_tool: the turn arrived truncated", false},
		{"reordered prose stays out", "tool call incomplete: retry the turn", false},
		{"a status code is not an artifact", "429 rate limited", false},
		{"the empty reason", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := generationArtifactReason(c.reason); got != c.want {
				t.Errorf("generationArtifactReason(%q) = %v, want %v", c.reason, got, c.want)
			}
		})
	}
}
