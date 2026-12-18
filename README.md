# opencode2dsh delegate no-conclusion fix

Focused fix for `@opencode2dsh/dsh-plugin`: a delegated turn that produced only reasoning and no final answer or host-tool call used to stop silently or surface the reasoning as if it were the answer.

## Behavior
- reasoning-only turn -> same-session nudge (up to 2) -> final answer or host tool call
- still no conclusion -> DelegateError code `no_conclusion`
- stream finish reports error/NO_CONCLUSION instead of a fake stop

## Contents
- `lib/index.js` - fixed build
- `contract.test.mjs`, `regression.test.mjs` - regression tests
- `opencode2dsh-reasoning-fix.patch` - patch against the previous baseline

## Verify
```
node contract.test.mjs
node regression.test.mjs
```
Expected: isolated host-mediated tool contract: PASS / conclusion nudging: PASS / reasoning fallback + marker + no-conclusion regression: PASS
## Install before running tests
```
npm install
```
The tests import the bundled plugin lib, which depends on packages such as `undici` declared in `package.json`.
