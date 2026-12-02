# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

# Configuration file for the Sphinx documentation builder.
#
# This file only contains a selection of the most common options. For a full
# list see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

# -- Path setup --------------------------------------------------------------

# If extensions (or modules to document with autodoc) are in another directory,
# add these directories to sys.path here. If the directory is relative to the
# documentation root, use os.path.abspath to make it absolute, like shown here.
import os
import sys

# To pickup rustdoc_trim.py
sys.path.insert(0, os.path.abspath(".."))

# -- Project information -----------------------------------------------------

project = "Apache DataFusion"
copyright = "2019-2025, Apache Software Foundation"
author = "Apache Software Foundation"
version = release = "main"


# -- General configuration ---------------------------------------------------

# Add any Sphinx extension module names here, as strings. They can be
# extensions coming with Sphinx (named 'sphinx.ext.*') or your custom
# ones.
extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.doctest",
    "sphinx.ext.ifconfig",
    "sphinx.ext.mathjax",
    "sphinx.ext.viewcode",
    "sphinx.ext.napoleon",
    "myst_parser",
    "sphinx_reredirects",
    "rustdoc_trim",
    "sphinx_sitemap",
]

source_suffix = {
    ".rst": "restructuredtext",
    ".md": "markdown",
}

# Add any paths that contain templates here, relative to this directory.
templates_path = ["_templates"]

# List of patterns, relative to source directory, that match files and
# directories to ignore when looking for source files.
# This pattern also affects html_static_path and html_extra_path.
exclude_patterns = []

# Show members for classes in .. autosummary
autodoc_default_options = {
    "members": None,
    "undoc-members": None,
    "show-inheritance": None,
    "inherited-members": None,
}

autosummary_generate = True

# -- Options for HTML output -------------------------------------------------

# The theme to use for HTML and HTML Help pages.  See the documentation for
# a list of builtin themes.
#
html_theme = "pydata_sphinx_theme"

html_theme_options = {
     "logo": {
        "image_light": "_static/images/original.svg",
        "image_dark": "_static/images/original_dark.svg",
    },
    "use_edit_page_button": True,
    "navbar_center": [],
    "navbar_end": ["version-switcher", "theme-switcher"],
    # Release docs are published separately; the manifest may not be live yet.
    "check_switcher": False,
    "switcher": {
        "json_url": "/_static/versions.json",
        "version_match": version,
    },
}

html_context = {
    "github_user": "apache",
    "github_repo": "arrow-datafusion",
    "github_version": "main",
    "doc_path": "docs/source",
}

# Add any paths that contain custom static files (such as style sheets) here,
# relative to this directory. They are copied after the builtin static files,
# so a file named "default.css" will overwrite the builtin "default.css".
html_static_path = ["_static"]

# Copy agent-facing files (llms.txt) verbatim to the site root so they
# resolve at the conventional URL `https://datafusion.apache.org/llms.txt`.
html_extra_path = ["llms.txt", "robots.txt"]

# Base URL of the published site. Required by sphinx-sitemap to build
# absolute <loc> entries in the generated sitemap.xml.
html_baseurl = "https://datafusion.apache.org/"

# The site is published as a single flat, single-language tree (see
# .github/workflows/docs.yaml, which rsyncs docs/build/html/ straight to the
# site root) — there is no /en/ or version path segment. Override
# sphinx-sitemap's default "{lang}{version}{link}" scheme, which assumes a
# Read the Docs-style multi-language/multi-version layout, so <loc> entries
# match the real URLs instead of a nonexistent /en/... prefix.
sitemap_url_scheme = "{link}"

html_logo = "_static/images/2x_bgwhite_original.png"

html_css_files = ["theme_overrides.css"]

html_sidebars = {
    "**": ["docs-sidebar.html"],
}

html_favicon = '_static/favicon.svg'

# tell myst_parser to auto-generate anchor links for headers h1, h2, h3
myst_heading_anchors = 3

# enable nice rendering of checkboxes for the task lists
myst_enable_extensions = ["colon_fence", "deflist", "tasklist"]

# Some code blocks (sql) are not being highlighted correctly, due to the
# presence of some special characters like: 🚀, å, {,... But this isn’t a major
# issue for our documentation. So, suppress these warnings to keep our build
# log cleaner.
suppress_warnings = ["misc.highlighting_failure"]

redirects = {
    "library-user-guide/adding-udfs": "functions/index.html",
    "user-guide/runtime_configs": "configs.html",
    "library-user-guide/upgrading": "/library-user-guide/upgrading/index.html",
    "library-user-guide/upgrading/57.0.0": "index.html",
    # Upgrade guides for past releases are in the versioned documentation
    # Keep old permalinks still working
    "library-user-guide/upgrading/56.0.0": "https://datafusion.apache.org/versions/56.0.0/library-user-guide/upgrading/56.0.0.html",
    "library-user-guide/upgrading/55.0.0": "https://datafusion.apache.org/versions/55.2.0/library-user-guide/upgrading/55.0.0.html",
    "library-user-guide/upgrading/54.0.0": "https://datafusion.apache.org/versions/54.1.0/library-user-guide/upgrading/54.0.0.html",
    "library-user-guide/upgrading/53.0.0": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/53.0.0.html",
    "library-user-guide/upgrading/52.0.0": "https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#datafusion-52-0-0",
    "library-user-guide/upgrading/51.0.0": "https://datafusion.apache.org/versions/51.0.0/library-user-guide/upgrading.html#datafusion-51-0-0",
    "library-user-guide/upgrading/50.0.0": "https://datafusion.apache.org/versions/50.0.0/library-user-guide/upgrading.html#datafusion-50-0-0",
    "library-user-guide/upgrading/49.0.0": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/49.0.0.html",
    "library-user-guide/upgrading/48.0.1": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.1.html",
    "library-user-guide/upgrading/48.0.0": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.0.html",
    "library-user-guide/upgrading/47.0.0": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/47.0.0.html",
    "library-user-guide/upgrading/46.0.0": "https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/46.0.0.html",
}
