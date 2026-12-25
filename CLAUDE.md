# CLAUDE.md

@AGENTS.md

## Claude Code session notes
- Slash commands live in `.claude/commands/gflow/` (`/gflow:<name>`, invocable via `Skill` as `gflow:<name>`). `skills/<name>/SKILL.md` are plain Markdown bodies — read directly, never `Skill(skill="<name>")`.
- Worktrees: branch from `plus/main` (`git switch -c <type>/<name> plus/main`). On Windows, locked `.venv` on worktree removal can be cleaned via `git worktree prune` + manual delete.
- MCP GitHub PR `body` MUST be a plain JSON string — never shell heredoc `$(cat <<'EOF' ... EOF)` (it is not evaluated and appears literally in PR descriptions).
- Do not auto-load `docs/INDEX.md` (~98 KB); grep or read on demand.
