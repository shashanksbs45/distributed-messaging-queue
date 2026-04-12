---
name: Update documentation on major milestones
description: User expects requirement.md, architecture.md, and CLAUDE.md to be kept in sync whenever a major milestone is completed
type: feedback
---

Update `requirement.md`, `architecture.md`, and `claude/CLAUDE.md` whenever a major milestone is completed (e.g. a full epic shipped, a new service goes live, a design decision changes).

**Why:** Documentation should reflect the current state of the system, not just the initial design. Stale docs cause confusion in future sessions.

**How to apply:** At the end of any session where a significant piece of the system is built or changed — a new service is wired up, a replication model is implemented, the Helm chart is fleshed out — proactively update the relevant sections of the docs without being asked:
- `CHANGELOG.md` — move the task from "Upcoming" to "[Unreleased] → Added", add a one-sentence description and date, note any non-obvious design decision
- `requirement.md` — mark the task complete
- `architecture.md` — reflect any structural changes
- `claude/CLAUDE.md` — update project status if the overall milestone changed