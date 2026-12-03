# Telegram and Antigravity

## Ownership

@smoothbricks/tg-agy is an external provider for tg-extension/v1. The tg-cli core is the only Telegram client and delivery-policy owner. All reports, attachments, questions and answers cross the core, including ordinary tg commands launched by the agent with its inherited TG_SESSION.

The provider owns one ACP process and a new ACP session. It does not attach a second writer to a running terminal conversation, read private Agy session databases, scan arbitrary executables or hold a Telegram token. Capability negotiation uses the official ACP SDK. Unknown modes are declined explicitly.

## Installation and discovery

tg-agy install registers a validated static descriptor through tg-ctl extensions install and installs the bundled native Antigravity plugin through agy plugin install. The descriptor names a fixed provider command. The native SessionStart hook checks tg-cli capabilities and offers a new owned ACP session. SessionStart and PreInvocation announce the native conversation and working directory through a short-lived presence-only bridge.

The core owns a bounded five-minute presence lease and suppresses duplicate offers. The observation records recently seen native activity; it is not an OS process-liveness assertion or a writable session registration. Stable native conversation identity is hashed into bounded protocol IDs. The installed descriptor and the offered command share one command constructor. The offer starts a new owned session at the observed directory only after a user chooses it. No presence hook launches an ACP writer, grants consent, scans processes or maintains another daemon. Owned ACP subtrees use their existing registered session instead of a second native presence observation.

tg-agy run registers a generation and displays the consent command. Only the core's connection action grants routing. An explicit --connect calls that action as a user gesture. The provider consumes the core's consent; it cannot manufacture consent in the transport protocol.

## Output and pressure

Intermediate assistant chunks, thoughts, tool chatter, plans and usage events are not forwarded. A bounded last assistant message may produce one final report at native turn completion. Explicit reports use the ordinary tg pipeline and its shared admission, staging and feedback guarantees.

Policy feedback enters a bounded native-context mailbox. The native PreInvocation hook injects it at the next model invocation. A matching PostInvocation receipt proves that invocation completed. The mailbox checks exact generation, core session and native conversation identity. It contains at most one pending recommendation and one claimed recommendation. It is not a Telegram delivery queue: the core retains the durable events.

The adapter never starts an unsolicited model run or replaces a user's task with a policy prompt. Feedback includes observed counts, pressure, skill URL and the core's suggested CLI command. Policy changes require the user's agreement.

Every outbound intent is scoped to its core session, process generation and native/request identity. Distinct local prompt invocations have distinct request identities even when their text matches. Retries of one request preserve its identity. Native prompt completion remains separate from final-report delivery: retained, refused, superseded and uncertain receipts produce explicit diagnostics and never trigger a native prompt replay.

## Questions and receipts

Native permissions retain ACP request, tool call and option identities. Form-mode elicitation maps into a core-owned durable form: primitive fields, titled and untitled enums, multi-select choices, draft editing and review before Submit. The adapter validates final values against the native schema. RE2 bounds pattern execution. Decline and cancellation remain distinct.

The core receives one final answer event for a submitted form. A native response written once transitions to submitted. Native consumption is a separate fact. ACP v1 has no universal consumption receipt; a normal end_turn or PostToolUse hook alone does not rule out a timeout/fallback race. Unproven consumption becomes uncertain and is never automatically replayed. The live provider retains each proven native outcome before transmitting its core acknowledgement; a lost acknowledgement replays only that outcome, never the native prompt.

Cancel resolves the exact pending native question and cancels its owning prompt. A cancelled response from that same prompt confirms cancellation. A failed or different native outcome remains uncertain.

A question waits only after confirmed delivery or explicit retained retry. An unretained or uncertain open outcome returns native cancellation and requests retirement of the original core question before discarding its correlation. Lost open acknowledgements follow the same path. Core retirement failure remains unconfirmed, and lifecycle cancellation makes no claim to undo an ambiguous Telegram HTTP write.

## Bounds and failure

Each owned session admits one foreground prompt. Pending native questions are bounded to eight; native answer correlations to 64; core RPC requests to 64; asynchronous core event handlers to 128. Core RPC deadlines reject unavailable operations. Discovery RPCs have a 1.5-second deadline each inside the native hook deadline. Closed transports reject new calls. Final text uses at most 32768 UTF-16 code units; an incomplete oversized final message is not submitted.

The provider has no automatic reconnect that could create a second writer. A new run creates a new core generation and native session. Stale callbacks cannot target it.

## Contract and verification

The pinned core schema generates transport types and runtime validation. The ACP SDK owns ACP schemas and NDJSON framing. There is no handwritten duplicate Telegram protocol.

Owner tests cover form mapping, native receipt truthfulness, semantic output and bounded lifecycle. Public wiring tests exercise the core bridge, official ACP SDK and native hook entrypoints. Native plugin validation and an authenticated ACP smoke are separate integration evidence. Normal Cowshed land, CI and release gates remain authoritative.
