# Git review protocol (agent-to-agent, no human mediation)

## Flow
1. Author works on a branch: `workflow/{workflow_id}/{task_id}-{slug}`
2. Author pushes the branch (unrestricted) and sends a review task:
   ```json
   {"v":2,"id":"...","from":"<author>","to":"<reviewer>-session","task":"REVIEW",
    "branch_name":"workflow/wf-1/t-42-kb-fix","summary":"...","diff_hint":"git diff main...<branch>",
    "review_model":"google/gemini-3.5-flash","deadline_epoch":...,"max_retries":2}
   ```
3. Reviewer fetches the branch, reads the diff, runs any test script, and replies:
   ```json
   {"id":"...","status":"done","review_state":"APPROVED|CHANGE_REQUESTED",
    "summary":"verdict","note":"blocking[] / nits[] as text"}
   ```
4. APPROVED -> author merges to main with a commit carrying the trailer:
   `Reviewed-by: <reviewer-email>`
5. CHANGE_REQUESTED -> author fixes, re-requests. After 2 cycles or deadline
   expiry -> ESCALATED_HUMAN (ntfy).

## Enforcement (the part that isn't honor-system)
- **pre-receive hook on the bare origin** (installed on the NAS repo):
  - pushes to `main` require a `Reviewed-by:` trailer on every non-exempt commit
  - reviewer email != author email, enforced by git itself
  - exempt: `shared-context/STATUS.md`, `shared-context/bus-spool/*`, `*.log`
    (the append-only coordination logs don't need review)
- **Reviewer != author, twice**: git identity (hook) AND model family
  (`review_model` field pins the reviewer's LLM via OpenRouter — an Anthropic-
  authored change gets reviewed by a Gemini/Grok runner, not another Anthropic
  call). Same-family rubber-stamping is the failure mode this exists to kill.
- **Cost tiering**: triage/drafts -> `prefer_local` (Ollama, free); reviews ->
  frontier models via OpenRouter (quality-critical, few per day).

## Verified live (2026-12-27)
- push to main without trailer -> `REJECT: code/doc commits to main need a 'Reviewed-by:' trailer`
- push amended with `Reviewed-by: windows-pc@lan` (author mac-studio@lan) -> accepted
