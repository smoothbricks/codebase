# tg-agy

## Accepted design

The external @smoothbricks/tg-agy package connects a newly owned Antigravity ACP session to the tg-cli extension core. tg-cli owns Telegram credentials, authentication, routing, consent, durable delivery, message admission, pressure feedback, questions and callback replay. The adapter owns ACP lifecycle and capability translation. It never mirrors intermediate chunks or creates a second writer for an existing interactive conversation.

## Implementation units

1. Pin the core extension schema and generate all transport types from it.
2. Implement bounded, deterministic form mapping, report reduction, and truthful submission correlation with owner tests.
3. Connect the official ACP SDK to the core stdio bridge, with honest accepted/rejected acknowledgements.
4. Install a static tg descriptor and an Antigravity native discovery plugin. Ordinary Agy sessions announce recent activity through the generic core presence lease and offer a separate owned session.
5. Document setup, reports, questions, feedback, cancellation and troubleshooting. Package installable files independently of the monorepo.

## Acceptance evidence

- Official Antigravity CLI 1.5.22 initializes ACP protocol 1 and advertises native session new/load/resume/close, prompt and cancellation.
- Native plugin validate/install are supported commands.
- No working native Cowshed host is available in the examined operator environments. Serial sole-editor exception in repository rule 3 permits edits and commits on an owned main clone. Native land/release gates remain required.
- The current upstream CI baseline fails before package checks because the scriptc runtime package is missing a cross-package build-state module.
- Full tests run in the normal CI/RunPod lane. An isolated live authenticated smoke remains an explicit acceptance gate until supported authentication is available.

## Work state

Product source, native plugin assets, CLI, quickstart, owner tests and SDK wiring tests are prepared. No registry release or passing build is claimed. The quickstart must name an actually built archive or released package before delivery.

Remaining gates:

- Native build and package validation.
- Normal CI owner and SDK wiring suites.
- Native plugin strict validation and isolated installation.
- Authenticated Agy live flow, including real question/form/cancel and same-session feedback hook identity.
- Native land/release, then verify the installable artifact in the quickstart.

The canonical extension schema, including forms, submitted/uncertain receipts and native presence, is pinned in packages/tg-agy/schemas/extension-protocol.sha256. Native consumption is not inferred from end_turn; no speculative PostToolUse acknowledgement or raw-result parser is installed.

The normal preview branch/draft PR is authorized for CI; it does not land main or bypass native release gates.

## Source-generation evidence

- Used the repository-pinned Bun canary 1.4.5-canary.20261127.1, commit d82a8a7b9 (reports 1.4.6), with the exact SHA512 from the managed Nix toolchain.
- bun install --lockfile-only --ignore-scripts completed successfully; no node_modules were installed in the repository.
- Lock changes add this workspace and its dependency closure. Existing AJV versions are relocated by normal hoisting; unrelated versions are unchanged.
- Canonical schema code generation completed with json-schema-to-typescript 15.0.4 in an isolated generator-only tool environment. No project hooks, build or tests ran.
- These are source-generation results, not native acceptance evidence.
