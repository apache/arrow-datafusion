# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

import html as html_lib
import re
import tempfile
import unittest
from pathlib import Path

from docutils import nodes
from rustdoc_trim import process_doctree, trim_rustdoc_code
from sphinx.cmd.build import build_main

DOCS_DIR = Path(__file__).resolve().parent


class RustdocTrimTest(unittest.TestCase):
    def test_strips_hidden_lines_and_unescapes_double_hashes(self):
        src = (
            "# use std::sync::Arc;\n"
            "#\n"
            "\n"
            "#[derive(Debug)]\n"
            "## shown_comment\n"
            "    ## indented_escaped\n"
            "##\n"
            "    # let hidden = 1;\n"
            "let visible = 2;\n"
            "\n"
        )
        expected = (
            "#[derive(Debug)]\n"
            "# shown_comment\n"
            "    # indented_escaped\n"
            "#\n"
            "let visible = 2;"
        )
        self.assertEqual(trim_rustdoc_code(src), expected)

    def test_preserves_leading_indentation_on_first_kept_line(self):
        src = "# fn wrapper() {\n    let indented = 42;\n# }\n"
        self.assertEqual(trim_rustdoc_code(src), "    let indented = 42;")

    def test_process_doctree_normalizes_rust_blocks_and_skips_other_languages(self):
        doc = nodes.document("", nodes.Element())
        rust_ignore = nodes.literal_block(
            "# hidden\nlet x = 1;\n",
            "# hidden\nlet x = 1;\n",
            language="rust,ignore",
        )
        rustfmt = nodes.literal_block(
            "# keep\nmax_width = 100\n",
            "# keep\nmax_width = 100\n",
            language="rustfmt",
        )
        doc += rust_ignore
        doc += rustfmt

        process_doctree(None, doc)

        self.assertEqual(rust_ignore["language"], "rust")
        self.assertEqual(rust_ignore.astext(), "let x = 1;")
        self.assertEqual(rust_ignore.rawsource, "let x = 1;")
        self.assertEqual(rustfmt["language"], "rustfmt")
        self.assertEqual(rustfmt.astext(), "# keep\nmax_width = 100\n")

    def test_sphinx_myst_end_to_end_fences_and_directives(self):
        with tempfile.TemporaryDirectory() as tmp:
            src_dir = Path(tmp) / "source"
            out_dir = Path(tmp) / "build"
            src_dir.mkdir()
            (src_dir / "conf.py").write_text(
                f"import sys\nsys.path.insert(0, {str(DOCS_DIR)!r})\n"
                "extensions = ['myst_parser', 'rustdoc_trim']\n",
                encoding="utf-8",
            )
            (src_dir / "index.md").write_text(
                "# Test\n\n"
                "````rust\n"
                "/// ```\n"
                "# let hidden_after_inner_fence = 1;\n"
                "/// let value = 42;\n"
                "/// ```\n"
                "````\n\n"
                "````{note}\n"
                "```rust,no_run\n"
                "# use std::sync::Arc;\n"
                "let in_note = 1;\n"
                "```\n"
                "````\n\n"
                "````markdown\n"
                "```rust\n"
                "# keep_inside_markdown_example\n"
                "```\n"
                "````\n\n"
                "```rust\n"
                "# hidden_in_unclosed_eof_fence\n"
                "let unclosed = 3;\n",
                encoding="utf-8",
            )
            rc = build_main(["-W", "-q", "-b", "html", str(src_dir), str(out_dir)])
            self.assertEqual(rc, 0)
            raw_html = (out_dir / "index.html").read_text(encoding="utf-8")
            plain = html_lib.unescape(re.sub(r"<[^>]+>", "", raw_html))
            self.assertIn("highlight-rust", raw_html)
            self.assertIn("/// ```\n/// let value = 42;\n/// ```", plain)
            self.assertNotIn("hidden_after_inner_fence", plain)
            self.assertNotIn("use std::sync::Arc", plain)
            self.assertIn("let in_note = 1;", plain)
            self.assertIn("```rust\n# keep_inside_markdown_example\n```", plain)
            self.assertNotIn("hidden_in_unclosed_eof_fence", plain)
            self.assertIn("let unclosed = 3;", plain)


if __name__ == "__main__":
    unittest.main()
