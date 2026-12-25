# 0005. Guard determinism with async context, not with a sandbox

## Problem

`Date.now()`, `Math.random()` or `setTimeout()` in workflow code give different results on replay. The mistake is easy to make and hard
to find later, so the SDK should catch it early.

## Options

1. **Run workflow code in a sandbox** (`node:vm` with a bundler). The strongest isolation. It needs a build step for user code,
   source map handling, and care for objects that cross the boundary.
2. **Wrap the global functions** and let them check, through `AsyncLocalStorage`, whether they were called from workflow code. No build
   step, and activities in the same process are not affected.
3. **Lint rule only.** Free at runtime, but blind to libraries.

## Decision

Option 2. The wrapped functions throw an error that names the replacement, for example `ctx.now()`. The error also marks the workflow
task as failed, so a `catch` in user code cannot turn a programming mistake into a compensation.

Guarded: `Date.now()`, `new Date()` without arguments, `Date()`, `Math.random()`, `setTimeout`, `setInterval`, `setImmediate`,
`performance.now()`, `crypto.randomUUID()`, `crypto.getRandomValues()` and `fetch`.

A second net catches the rest: if workflow code waits for a promise that Estafet does not control, the workflow task fails with an
explanation instead of hanging.

## Consequences

- Users write normal TypeScript and need no bundler.
- The protection has holes, and the SDK documentation lists them: a library that saved a reference to `Date.now` before the SDK was
  loaded, `node:fs` and other I/O modules, `process.env`, and variables shared between runs in the same module.
- Replay is the final check. Code that takes a different path is caught when its decisions do not match the history.
