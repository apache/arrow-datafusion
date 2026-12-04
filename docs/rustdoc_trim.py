# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

from __future__ import annotations

from typing import TYPE_CHECKING

from docutils import nodes

if TYPE_CHECKING:
    from sphinx.application import Sphinx


def _is_rust_language(language: str) -> bool:
    return language == "rust" or language.startswith("rust,")


def trim_rustdoc_code(code: str) -> str:
    """Strip hidden `#` lines and unescape `##` lines following rustdoc rules."""
    kept: list[str] = []
    for line in code.split("\n"):
        stripped = line.lstrip(" \t")
        if stripped == "#" or stripped.startswith("# "):
            continue
        if stripped.startswith("##"):
            indent_len = len(line) - len(stripped)
            kept.append(f"{line[:indent_len]}{stripped[1:]}")
        else:
            kept.append(line)

    start = 0
    while start < len(kept) and not kept[start].strip():
        start += 1
    end = len(kept)
    while end > start and not kept[end - 1].strip():
        end -= 1
    return "\n".join(kept[start:end])


def process_doctree(app: Sphinx, doctree: nodes.document) -> None:
    for node in doctree.findall(nodes.literal_block):
        if _is_rust_language(node.get("language", "")):
            trimmed = trim_rustdoc_code(node.astext())
            node["language"] = "rust"
            # Sphinx skips Pygments highlighting when rawsource != astext().
            node.rawsource = trimmed
            node[:] = [nodes.Text(trimmed)]


def setup(app: Sphinx) -> dict[str, bool]:
    app.connect("doctree-read", process_doctree)
    return {
        "parallel_read_safe": True,
        "parallel_write_safe": True,
    }
