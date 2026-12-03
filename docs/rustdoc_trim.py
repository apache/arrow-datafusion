# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sphinx.application import Sphinx


def _split_line_ending(line: str) -> tuple[str, str]:
    if line.endswith("\r\n"):
        return line[:-2], "\r\n"
    if line.endswith("\n"):
        return line[:-1], "\n"
    return line, ""


def _parse_fence(body: str) -> tuple[str, str, int, str] | None:
    stripped = body.lstrip(" \t")
    if len(stripped) < 3 or stripped[0] not in ("`", "~"):
        return None
    fence_char = stripped[0]
    fence_len = len(stripped) - len(stripped.lstrip(fence_char))
    if fence_len < 3:
        return None
    rest = stripped[fence_len:]
    indent = body[: len(body) - len(stripped)]
    return indent, fence_char, fence_len, rest


def _is_rust_info_string(info: str) -> bool:
    if not info:
        return False
    lang = info.split(None, 1)[0]
    return lang == "rust" or lang.startswith("rust,")


def _is_hidden_rustdoc_line(body: str) -> bool:
    return body.lstrip().startswith("# ") or body.strip() == "#"


def remove_hashtag_lines_in_rust_blocks(markdown_content: str) -> str:
    """Remove hidden rustdoc `# ` lines from fenced Rust code blocks."""
    out: list[str] = []
    open_fence: tuple[str, str, int, str, str, bool] | None = None
    block_lines: list[tuple[str, str]] = []

    for raw_line in markdown_content.splitlines(keepends=True):
        body, ending = _split_line_ending(raw_line)
        parsed = _parse_fence(body)

        if open_fence is None:
            # CommonMark §4.5: backtick info strings cannot contain backticks
            if parsed is not None and not (parsed[1] == "`" and "`" in parsed[3]):
                indent, fence_char, fence_len, rest = parsed
                is_rust = _is_rust_info_string(rest.strip(" \t"))
                open_fence = (indent, fence_char, fence_len, raw_line, ending, is_rust)
                block_lines = []
            else:
                out.append(raw_line)
            continue

        open_indent, open_char, open_len, open_raw, open_ending, is_rust = open_fence
        if (
            parsed is not None
            and parsed[1] == open_char
            and parsed[2] >= open_len
            and parsed[3].strip(" \t") == ""
        ):
            if is_rust:
                kept = [
                    line_body
                    for line_body, _ in block_lines
                    if not _is_hidden_rustdoc_line(line_body)
                ]
                while kept and kept[0].strip() == "":
                    kept.pop(0)
                while kept and kept[-1].strip() == "":
                    kept.pop()
                nl = open_ending or "\n"
                out.append(f"{open_indent}{open_char * open_len}rust{nl}")
                for line_body in kept:
                    out.append(f"{line_body}{nl}")
                out.append(raw_line)
            else:
                out.append(open_raw)
                for line_body, line_ending in block_lines:
                    out.append(f"{line_body}{line_ending}")
                out.append(raw_line)
            open_fence = None
            block_lines = []
        else:
            block_lines.append((body, ending))

    if open_fence is not None:
        out.append(open_fence[3])
        for line_body, line_ending in block_lines:
            out.append(f"{line_body}{line_ending}")

    return "".join(out)


def process_source_file(app: Sphinx, docname: str, source: list[str]) -> None:
    source[0] = remove_hashtag_lines_in_rust_blocks(source[0])


def setup(app: Sphinx) -> dict[str, bool]:
    app.connect("source-read", process_source_file)
    return {
        "parallel_read_safe": True,
        "parallel_write_safe": True,
    }
