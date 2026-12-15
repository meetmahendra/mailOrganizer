# MailOrganizer V2 (`mail_organizer_v1`) — Agent Execution & Context-Isolation Rules

1. **Coordinator Subagent-Per-Pass Workflow:**
   - The Coordinator reads **only** `DeveloperReady/00_DEVELOPER_EXECUTION_MANIFEST_v1.10.md` and delegates each Coding Pass (`Pass 1`, `Pass 2`, `Pass 3A`, `Pass 3B`, `Pass 4A`, `Pass 4B`, `Pass 4C`, `Pass 5A`, `Pass 5B`, `Pass 6`) to a **fresh isolated subagent**.
2. **Strict Per-Pass Context Isolation (Hard Law):**
   - A subagent executing `Pass X` MUST read **only** the exact `DeveloperReady/` spec files listed for `Pass X` in `00_DEVELOPER_EXECUTION_MANIFEST_v1.10.md` (plus already-written Python modules needed for imports).
   - **NEVER** read unlisted `STEP_*` markdown files from other passes, and **NEVER** read `e2e_journeys/*` prior to `Pass 6` QA test authoring.
3. **Option-B Core Host Isolation & Purity Boundaries:**
   - **Zero edits** to `D:\IntentRouter_Release100` (`release100-core v3.0.32`). Reuse `core_platform` APIs per `SHARED_03` (`0` direct `google-genai`, `anthropic`, `openai`, or `ollama` SDK imports).
   - Enforce the 6-level import DAG (`contracts <- platform_ext <- storage|normalizers|domain <- cognition|drafting <- adapters <- orchestrator|surfaces`), `0` I/O in `normalizers/` & `domain/`, and `ClockPort` (`0` direct `datetime.now()` outside `SystemUtcClock`).
4. **Environment & Verification Gate:**
   - Manage Python dependencies strictly via `uv` inside `D:\MailOrganizer_V2\.venv` (linking `D:\IntentRouter_Release100` editable, never global `pip install`).
   - Every Coding Pass MUST pass its Manifest verification gate (`pytest` + `mypy --strict`) before advancing to the next pass.
