package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ozzono/daedalus/internal/config"
)

// SlimParseSalvageInput carries the complete transcription prompt —
// template.SlimParse over the captured stranded prose, built workflow-side:
// the workflow owns the payload contract and validates the reply with its
// own parse machinery, so this activity is the dial alone. Timeout is the
// parsed seat's call budget (config slim.parse_salvage_timeout, resolved
// onto the workflow input at start like the round timeouts): it is both
// this HTTP request's deadline and the scheduling activity's
// StartToCloseTimeout, so the outer window is the configured budget rather
// than a truncation of it. Zero — a pre-field replay — takes
// config.DefaultSlimParseSalvageTimeout.
type SlimParseSalvageInput struct {
	Prompt  string
	Timeout time.Duration
}

// SlimParseSalvageOutput is the parsing seat's reply. OK reports that the
// seat answered with non-empty text; Text is that raw reply, unvalidated —
// the workflow's parse machinery decides whether it is a usable subtask
// queue.
type SlimParseSalvageOutput struct {
	OK   bool
	Text string
}

// salvageBudget resolves the salvage call's budget: the configured value,
// or the default when the input predates it (zero). An explicit unlimited
// config resolves to the UnlimitedTimeout sentinel, which a context
// deadline tolerates as the effectively-never bound it is.
func salvageBudget(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return config.DefaultSlimParseSalvageTimeout
	}
	return timeout
}

// SlimParseSalvageActivity dials the slim parse seat — the parser model
// (slim.parser.model, exported as DAEDALUS_SLIM_PARSER_MODEL) at the
// parser endpoint (slim.parser.url, exported as DAEDALUS_SLIM_PARSER_URL,
// falling back to the provider's serving url OPENAI_API_BASE /
// OPENAI_BASE_URL) with the parser key (slim.parser.key, exported as
// DAEDALUS_SLIM_PARSER_KEY, falling back to OPENAI_API_KEY) — with one
// non-streaming chat completion and returns its reply. The layer is
// fail-open by contract: an unconfigured seat, an unreachable endpoint, a
// non-200, a decode failure, or an empty answer all return OK=false with a
// nil error, so the caller parks exactly as the unarmed path would have —
// the parse AI may only recover a doomed round, never wedge the run — and
// the workflow's single-attempt retry policy plus this shape keep the call
// at exactly one per run (the verdict-repair layer's posture).
func SlimParseSalvageActivity(ctx context.Context, in SlimParseSalvageInput) (SlimParseSalvageOutput, error) {
	model := os.Getenv(config.SlimParserModelEnv)
	base := os.Getenv(config.SlimParserURLEnv)
	if base == "" {
		base = os.Getenv("OPENAI_API_BASE")
		if base == "" {
			base = os.Getenv("OPENAI_BASE_URL")
		}
	}
	key := os.Getenv(config.SlimParserKeyEnv)
	if key == "" {
		key = os.Getenv("OPENAI_API_KEY")
	}
	if in.Prompt == "" || model == "" || base == "" {
		return SlimParseSalvageOutput{}, nil
	}
	body := map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "user", "content": in.Prompt},
		},
		"stream": false,
	}
	// The salvage face honors the same wire thinking knob as the dev face:
	// an explicit openai.disable_thinking reaches this worker env as
	// OpenAIThinkingEnv="off" (exported only when set), and without it a
	// thinking-by-default parser burns its transcription on reasoning with
	// no config lever. Absent, the body stays byte-identical to the
	// unarmed shape — the backend's own thinking default stands, the same
	// don't-send semantics the jailed-round stagings use.
	if os.Getenv(config.OpenAIThinkingEnv) == "off" {
		body["chat_template_kwargs"] = map[string]any{"enable_thinking": false}
	}
	reqBody, err := json.Marshal(body)
	if err != nil { // unreachable: map of marshalable values
		return SlimParseSalvageOutput{}, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, salvageBudget(in.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost,
		strings.TrimSuffix(base, "/")+"/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		return SlimParseSalvageOutput{}, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		activityLogger(ctx).Warn("Slim parse salvage: parsing-AI call failed", "Error", err)
		return SlimParseSalvageOutput{}, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		activityLogger(ctx).Warn("Slim parse salvage: parsing-AI endpoint answered non-200", "Status", resp.StatusCode)
		return SlimParseSalvageOutput{}, nil
	}
	var completion struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&completion); err != nil {
		activityLogger(ctx).Warn("Slim parse salvage: parsing-AI reply is not a chat completion", "Error", err)
		return SlimParseSalvageOutput{}, nil
	}
	if len(completion.Choices) == 0 || completion.Choices[0].Message.Content == "" {
		activityLogger(ctx).Warn("Slim parse salvage: parsing-AI reply carried no content")
		return SlimParseSalvageOutput{}, nil
	}
	return SlimParseSalvageOutput{OK: true, Text: completion.Choices[0].Message.Content}, nil
}
