---
name: jailed-go-standalone-removal
description: Removed --standalone flag from opencode run commands; incompatible with OpenCode 1.19.5
metadata:
  type: project
---

Why: The --standalone flag is not supported in OpenCode 1.19.5 (verified on the worker host) and would cause the process to exit before agent work begins (ai-jail 2.2.1 issue 137: "Starting background server..." hang).

How to apply: The flag was removed from jailedAgentCLI() in internal/activities/jailed.go:71 and from all 8 test expectations across 5 test files. The test suite passes green.