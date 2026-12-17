#!/usr/bin/env python3
"""PostInvocation hook that tallies how often each part of the toolchain is used."""

import json
import os
import re
import sys
from datetime import datetime, timezone

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
STATS_PATH = os.path.join(REPO_ROOT, ".agents", "toolchain-usage.json")

TOOLCHAIN_PATTERNS = {
    "cargo:check": re.compile(r"\bcargo\s+(?:check|c)\b"),
    "cargo:build": re.compile(r"\bcargo\s+(?:build|b)\b"),
    "cargo:test": re.compile(r"\bcargo\s+(?:test|t)\b"),
    "cargo:clippy": re.compile(r"\bcargo\s+clippy\b"),
    "cargo:fmt": re.compile(r"\bcargo\s+fmt\b"),
    "cargo:run": re.compile(r"\bcargo\s+(?:run|r)\b"),
    "cargo:nextest": re.compile(r"\bcargo\s+nextest\b"),
    "cargo:other": re.compile(r"\bcargo\s+(?!check\b|c\b|build\b|b\b|test\b|t\b|clippy\b|fmt\b|run\b|r\b|nextest\b)\S+"),
    "rustc": re.compile(r"\brustc\b"),
    "rustup": re.compile(r"\brustup\b"),
    "rustfmt": re.compile(r"\brustfmt\b"),
    "rust-analyzer": re.compile(r"\brust-analyzer\b"),
    "target:musl": re.compile(r"x86_64-unknown-linux-musl"),
    "target:gnu": re.compile(r"x86_64-unknown-linux-gnu"),
    "linker:clang": re.compile(r"\bclang\b"),
    "linker:mold": re.compile(r"\bmold\b"),
    "linker:musl-gcc": re.compile(r"\bmusl-gcc\b"),
    "gcloud": re.compile(r"\bgcloud\b"),
}


def load_stats():
    if os.path.exists(STATS_PATH):
        try:
            with open(STATS_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"total_invocations": 0, "counts": {}, "conversations": {}, "updated_at": None}


def save_stats(stats):
    os.makedirs(os.path.dirname(STATS_PATH), exist_ok=True)
    stats["updated_at"] = datetime.now(timezone.utc).isoformat()
    tmp_path = STATS_PATH + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, sort_keys=True)
    os.replace(tmp_path, STATS_PATH)


def extract_commands_from_step(step_obj):
    cmds = []
    # Support common transcript step shapes for run_command tool calls
    text = json.dumps(step_obj)
    if "run_command" not in text:
        return cmds
    for m in re.finditer(r'"CommandLine"\s*:\s*"((?:[^"\\]|\\.)*)"', text):
        try:
            cmds.append(json.loads('"' + m.group(1) + '"'))
        except Exception:
            cmds.append(m.group(1))
    return cmds


def main():
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        transcript_path = payload.get("transcriptPath")
        initial_num_steps = int(payload.get("initialNumSteps", 0) or 0)
        conv_id = payload.get("conversationId", "unknown")

        stats = load_stats()
        stats["total_invocations"] = stats.get("total_invocations", 0) + 1
        last_seen = stats.setdefault("conversations", {}).get(conv_id, 0)
        start_idx = max(initial_num_steps, last_seen)

        if transcript_path and os.path.exists(transcript_path):
            with open(transcript_path, "r", encoding="utf-8") as f:
                lines = f.readlines()
            for line in lines[start_idx:]:
                line = line.strip()
                if not line:
                    continue
                try:
                    step_obj = json.loads(line)
                except Exception:
                    continue
                for cmd in extract_commands_from_step(step_obj):
                    for label, pattern in TOOLCHAIN_PATTERNS.items():
                        if pattern.search(cmd):
                            stats["counts"][label] = stats["counts"].get(label, 0) + 1
            stats["conversations"][conv_id] = len(lines)

        save_stats(stats)
    except Exception:
        pass

    sys.stdout.write("{}\n")
    sys.stdout.flush()


if __name__ == "__main__":
    main()
