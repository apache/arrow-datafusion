# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

import time
import unittest

from rustdoc_trim import remove_hashtag_lines_in_rust_blocks


class RustdocTrimTest(unittest.TestCase):
    def test_strips_hidden_lines_and_normalizes_rust_attributes(self):
        for header in ("```rust", "```rust,ignore", "```rust,no_run"):
            src = (
                f"{header}\n"
                "# use std::sync::Arc;\n"
                "#\n"
                "#[derive(Debug)]\n"
                "struct Foo;\n"
                "    # let hidden = 1;\n"
                "let visible = 2;\n"
                "```\n"
            )
            expected = "```rust\n#[derive(Debug)]\nstruct Foo;\nlet visible = 2;\n```\n"
            self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), expected)

    def test_preserves_leading_indentation_on_first_kept_line(self):
        src = "```rust\n# fn wrapper() {\n    let indented = 42;\n# }\n```\n"
        expected = "```rust\n    let indented = 42;\n```\n"
        self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), expected)

    def test_four_backtick_rust_fence_does_not_close_on_inner_three_backticks(self):
        # Regression test for docs/source/contributor-guide/testing_infrastructure.md
        src = (
            "````rust\n"
            "/// ```\n"
            "/// # use std::sync::Arc;\n"
            "/// let value = Arc::new(42);\n"
            "/// ```\n"
            "````\n"
        )
        self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), src)

    def test_outer_markdown_fence_leaves_nested_rust_example_untouched(self):
        src = "````markdown\n```rust\n# use std::sync::Arc;\nlet x = 1;\n```\n````\n"
        self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), src)

    def test_leaves_non_rust_prefix_languages_and_inline_fences_untouched(self):
        src = (
            "Use ```rust in prose without closing.\n\n"
            "```rustfmt\n"
            "# keep comment\n"
            "max_width = 100\n"
            "```\n"
        )
        self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), src)

    def test_backticks_inside_rust_code_do_not_close_block_early(self):
        src = '```rust\n# let hidden = true;\nlet fence = "```";\n```\n'
        expected = '```rust\nlet fence = "```";\n```\n'
        self.assertEqual(remove_hashtag_lines_in_rust_blocks(src), expected)

    def test_unclosed_fence_is_preserved_in_linear_time(self):
        src = "```rust" + (" " * 50_000) + "\n" + ("# hidden\nlet x = 1;\n" * 5_000)
        start = time.perf_counter()
        result = remove_hashtag_lines_in_rust_blocks(src)
        elapsed_ms = (time.perf_counter() - start) * 1000
        self.assertEqual(result, src)
        self.assertLess(elapsed_ms, 200.0)


if __name__ == "__main__":
    unittest.main()
