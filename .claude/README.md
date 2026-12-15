# Setting up Claude Code with fdb-record-layer

## Project setup

Follow the [Building the Record Layer guide](../docs/sphinx/source/Building.md) to get started. In particular, make sure that `JAVA_HOME` is set in the non-interactive startup file of your shell, since
Claude Code runs Gradle from a non-interactive shell. You can verify that the setup is correct by running:

```
claude
Run `./gradlew :fdb-relational-core:compileJava` and show me the output.
```

Some tests require a running FoundationDB cluster. See [Running the tests](../docs/sphinx/source/Building.md#running-the-tests) for how to install and configure one.

## Tooling overview

The `.claude/` directory contains Claude Code-specific enhancements on top of `AGENTS.md`:

- `skills/` — Reusable skills invocable via `/skill-name`
- `commands/` — Session-level commands (e.g., `/refine` for session retrospectives)

Other AI tools (Copilot, Gemini) use `AGENTS.md` at the repo root as their context file.

## Example prompts

### Review my branch
```
Code review the PR on the current branch
```

### Write a yaml test for a new SQL feature
```
Write a yaml test for the new feature in yaml-tests/src/test/resources/my-feature-tests.yamsql
```

### Explain why a query plan looks wrong
```
/relational-query-processor
Explain why this query is doing a full table scan: SELECT * FROM t WHERE id = 1
```

### Run tests for a specific class
```
/test-runner
Run the tests for EmbeddedRelationalStatement
```

### Resume work after a session break
```
/context-resumption
```

### Split a change into a stack of PRs
```
/stacked-prs
Split the changes on this branch into a stack of PRs
```

### Session retrospective (capture learnings, improve tooling)
```
/refine
```
