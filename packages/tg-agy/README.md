# @smoothbricks/tg-agy

Connect an explicitly owned Antigravity ACP session to Telegram through the **tg-cli core**. The adapter supplies Agy discovery, native questions and policy feedback. tg-cli owns credentials, consent, routing, message admission, buffering, retries, media and Telegram buttons.

## Quickstart

This package is an unreleased preview until a native release or a built package archive is linked by its release notes. Do not install an unrelated package with the same name. A source checkout alone is not an installable artifact.

Once you have the released package or verified archive:

1. Install it with your normal global Node package manager. Node 22 or newer is required.
2. Install and authenticate the official Antigravity CLI. Make sure both agy and tg-ctl are available in the same environment.
3. Run:

    tg-agy doctor
    tg-agy install
    tg-agy run --connect --cwd /absolute/path/to/project

The install command registers a static provider descriptor in tg-cli and installs the bundled native Agy plugin. It does not ask for a Telegram token. The run command creates a **new** ACP conversation; --connect is your explicit instruction to grant connection through the core's consent command.

Send the initial task in Telegram, or use:

    tg-agy run --connect --cwd /absolute/path/to/project \
      --prompt 'Review the current change and report the result'

Keep the process running. Ctrl-C stops that owned session. It does not stop other Agy processes.

Without --connect, tg-agy prints the core connection command and offers the owned session for connection from Telegram. A normal new agy conversation also sees the installed plugin and offers to start a Telegram-controlled session.

The native SessionStart and PreInvocation hooks publish a read-only observation of that conversation and its working directory to tg-cli. Telegram discovery and tg-ctl status show the recently seen Agy conversation with the exact command to start a **new owned session**. They do not claim that the existing terminal conversation is connected or writable. The observation expires after five minutes without another invocation; it records recent activity, not operating-system process liveness. Refreshing it does not send repeated offers. Neither side starts a process or grants connection automatically.

## What reaches Telegram

The agent uses regular tg commands with an inherited TG_SESSION for deliberate reports, milestones, problems, questions and artifacts. The bundled tg-reports skill explains the required report evidence and how to handle pressure feedback.

The adapter can submit one bounded final assistant message at a completed turn. It never forwards thinking, tool traces, every chunk, usage updates or intermediate plans. To use only explicit reports:

    tg-agy run --connect --no-final-report

A truncated final message is not silently presented as a complete result. Use an explicit report and attach the full artifact through ordinary tg --file when needed.

A completed native prompt and its Telegram delivery are separate outcomes. The adapter prints the final report's retained, refused, superseded or uncertain receipt with the reporting skill link. A report submission error does not rerun the native prompt or change its completed outcome. Each intent includes the owning session and generation; repeating the same task in another session cannot reuse an old delivery receipt.

Use the receipt to determine who owns the next attempt. Only retry_retained: true guarantees that the core retained delivery for retry. A deferred result without retention is a refusal for now, not a queued message. A coalesced receipt names its replacement in coalesced_by; do not resend the superseded update. Never use a fresh message ID to bypass the budget. Inspect the core policy with:

    tg-agy policy

A proposed policy change remains a proposal. After agreeing it with the user, use the core's CLI, for example:

    tg-ctl extensions policy agy --progress-interval 120 \
      --allow-kinds report,milestone,problem,question

## Questions, forms and permission requests

Native ACP permission requests become core-owned Telegram questions with the original permission choices. Agy retains its own permission policy; the adapter does not enable blanket permission bypasses.

ACP form-mode elicitation maps to one durable core form. The core owns field navigation, choice buttons, multi-select toggles, draft values, review, Submit, Decline and Cancel. The adapter validates the final values against the native ACP schema before returning them to Agy.

Supported fields are strings, numbers, integers, booleans, enums and multi-select enums. Forms are bounded to 32 fields and 64 choices per field. Text values are bounded to 4096 characters. Regex constraints use RE2; unsupported regex features are refused. Nested and unknown field types and URL elicitation are not advertised as supported.

### Submitted is distinct from consumed

Writing a native ACP response proves submission, not that the agent consumed it. A tool timeout can race a late response. The core therefore records submitted and uncertain states durably and stops automatic replay. The adapter never claims that a generic end_turn or arbitrary session update is a native answer acknowledgement.

The actual answer flow still proceeds: values are returned once to the waiting native request. This release does not claim a universal native consumption acknowledgement for ACP v1. Unconfirmed outcomes remain visible as uncertain. Reconnect creates a new generation and never replays an old answer into another conversation.

Cancel targets the exact active question or turn. It becomes confirmed only when that same native prompt returns a cancelled outcome.

A native question waits only for a delivered card or a queued/deferred card whose receipt explicitly retains retry. Refusal, an unretained deferral or an uncertain open result cancels the native question and requests retirement of that exact core session/request. A failed retirement remains visibly unconfirmed; it does not imply that an ambiguous Telegram send was undone.

## Feedback reaches the active agent

Policy feedback is stored in a bounded private native-context mailbox for this process generation. The installed PreInvocation hook injects the recommendation as system context on the next native model invocation; it does not create a new user prompt or start another model run. A matching PostInvocation hook records that the same native invocation completed.

The hook checks the exact generation, Telegram session and native conversation. It injects a recommendation once, preserves the observed counts and skill link, and instructs the agent to propose changes for the user's agreement. No policy is changed automatically.

If Agy changes its hook or conversation-identity contract, feedback remains pending instead of being reported as consumed. tg-cli's delivery limits continue to protect Telegram independently.

## Installation and troubleshooting

- **Unsupported tg-cli:** tg-agy doctor requires tg-extension/v1, including reports, questions, prompts, cancellation, feedback, answer receipts and native presence. Update to the tg-cli release containing that protocol; the adapter does not install a legacy transport shim.
- **No authentication:** authenticate in the normal official Agy environment before starting an owned ACP session. The adapter never reads or copies authentication tokens.
- **No offer in a normal Agy conversation:** run tg-agy install, start a new conversation, and inspect Agy's native /hooks command. SessionStart runs once for a new conversation; PreInvocation refreshes its observation. An idle conversation disappears from recent discovery after five minutes until its next invocation.
- **Different executable paths:** pass --agy /absolute/path/to/agy and --tg-ctl /absolute/path/to/tg-ctl to install or run.
- **Provider unavailable after an upgrade:** reinstall the static descriptor with tg-agy install so the core can verify the new executable.
- **Queued messages:** use the existing core receipts and policy feedback. Do not add another sender or retry loop.
- **Uncertain answer:** verify what the native agent actually did. Do not resend a permission choice automatically.
- **Existing TUI history:** continue locally, or start a new owned ACP conversation. Attaching a second writer is intentionally unsupported.

## Architecture and development

The source of truth for tg-extension/v1 is the tg-cli JSON schema. This package pins its exact bytes and SHA in schemas/. scripts/sync-protocol.mjs derives all transport types and the runtime schema; generated source is a build output. Protocol changes must first land in the core owner.

The package has no Telegram client, Bot API token, delivery outbox, chat renderer or retry policy. Native ACP framing and method schemas come from @agentclientprotocol/sdk. Product decisions have owner tests; one wiring suite covers the public bridge and ACP lifecycle.

Build, test, land and publish through the repository's normal Cowshed/Nx/release workflow. Native land and release gates remain required. The architecture specification is [specs/tg-agy/01_architecture.md](../../specs/tg-agy/01_architecture.md).

## Attribution

The separation into an external Antigravity provider follows the ACP integration direction explored by Danny in [tg-cli PR #989](https://git.hyperide.ai/ultrabricks/tg-cli/pulls/989). Telegram transport and delivery policy remain in the tg-cli core.
