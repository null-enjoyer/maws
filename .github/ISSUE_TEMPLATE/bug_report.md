---
name: Bug report
about: Report a defect in maws
title: "[bug] "
labels: bug
assignees: ""
---

## Summary

A clear, one-sentence description of the bug.

## Affected runtime

<!-- Tick all that apply -->
- [ ] Blocking `Conn` (upgrader / server-side)
- [ ] epoll `Engine` (Linux event-loop)
- [ ] Client `Dialer`
- [ ] `compat` shim (gorilla, coder, or gws drop-in)

## Reproduction steps

```
# Minimal reproduction - the fewer lines the better.
```

1.
2.
3.

## Expected behaviour

What should happen.

## Actual behaviour

What actually happens (error message, panic trace, wrong frame, etc.).

## Environment

| Field | Value |
|---|---|
| Go version (`go version`) | |
| `GOOS` | |
| `GOARCH` | |
| maws version / commit | |
| OS / kernel | |

## Additional context

Anything else - Autobahn case number, packet capture, benchmark profile, etc.
