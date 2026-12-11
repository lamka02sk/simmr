# Recorded Claude Code sessions

Each `.jsonl` file is one `claude -p` process with stream-json on stdin and stdout. Most
were recorded on Claude Code 2.1.345 and `usage_get_usage_full_shape.jsonl` on 2.1.340;
files named `*.v2.1.337.jsonl` and `*.v2.1.339.jsonl` on those versions. Each session
reports its version in `claude_code_version`. One JSON object per line:

- `{"t_ms", "dir": "meta", "event": "spawn", "argv", "cwd"}`, and `meta` lines for
  `close_stdin`, `signal`, `exit` (with `code`; a negative code is the signal that
  killed the process) and `observation` (notes from the recording, not protocol).
- `{"t_ms", "dir": "send", "line", "after", "delivered"}`: a line written to stdin.
  `after` is what the recorder waited for before writing it; `timing_dependent: true`
  marks writes whose effect depends on when they landed; `delivered: false` marks writes
  that failed because the process was gone; `raw` replaces `line` for a line that is not
  JSON.
- `{"t_ms", "dir": "recv", "line"}`: a line read from stdout.
- `{"t_ms", "dir": "stderr", "text"}`: a line read from stderr.

The `t_ms` times are real and only roughly reproducible: tests check order and content, never
timing, and never the position of a `timing_dependent` write.

The recordings were scrubbed before they were committed: home paths, the login and the
host name were replaced; account values, e-mail addresses, the plan name, overage and
extra-usage settings and personal usage numbers became placeholders; capture times became
one fixed time; every UUID, API message, request and tool id and process id was mapped to
a stable placeholder; and streamed chunks were joined before replacing so that a value
split across two chunks was caught too. `tests/fixture_privacy.rs` checks
the result on every test run.

`tests/golden/` holds, for each recording, the normalised events the stream parser must
produce; `tests/golden/no_golden.json` lists the recordings without one and why.
