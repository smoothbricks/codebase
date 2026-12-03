---
name: tg-reports
description: Send useful reports, milestones, questions and problems through tg-cli in an explicitly connected Antigravity session.
---

# Reports through Telegram

Use the inherited TG_SESSION. The normal tg and tg-ctl commands route to this session. Do not request a Telegram token, create another bot client or implement a retry loop.

## Key points

Send an update when the user can make a decision or assess meaningful progress:

- A milestone: the completed result, the evidence and the next material step.
- A question: one specific decision with clear options, using the native question tool or tg-ctl ask.
- A problem: what is blocked, the impact, what was tried and the decision needed.
- A final report: the outcome, the verification and any remaining limitation.

Do not send thinking, tool traces, a message for every file, or repeated progress while the core is buffering.

## Reports and evidence

For an implemented change, use the regular tg report interface. It requires a title, ticket or PR, impact and verification evidence:

    tg report --title 'Result' --pr '<PR URL>' \
      --impact 'What changed for the user' \
      --verify-cmd '<actual command>' --verify-result '<actual result>' \
      --summary 'Outcome and limitations'

Use ordinary tg --photo or tg --file for screenshots and artifacts. Core staging, size limits and delivery receipts apply. Do not put internal delivery tokens or private paths into messages.

## Feedback and pressure

Only retry_retained: true guarantees that the core retained delivery for retry. A deferred result without retention is not queued; retain the meaningful result locally and wait for the indicated retry time or policy feedback. A coalesced receipt names the replacement in coalesced_by, and the superseded update must not be resubmitted. Never resend an update with a fresh identity to bypass the budget. Review the skill URL returned by the core.

Inspect the active policy:

    tg-ctl extensions policy agy --json

When feedback says progress is excessive, propose a concrete change, for example:

    tg-ctl extensions policy agy --progress-interval 120 \
      --allow-kinds report,milestone,problem,question

Explain which observed messages caused the proposal. Ask the user to agree before running a policy-changing command. Never claim that a proposed filter is already active.

The adapter can send one bounded final assistant report after a completed native turn. Keep intermediate messages local and avoid duplicating a final report that you have already sent explicitly.
