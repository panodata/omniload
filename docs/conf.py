# Configuration file for the Sphinx documentation builder.
#
# For the full list of built-in configuration values, see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

import sys
from pathlib import Path

# Redirects for moved pages. The mapping lives in its own module to keep this
# configuration file focused.
sys.path.insert(0, str(Path(__file__).parent))
from redirects import redirects as redirects  # noqa: E402

# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

project = "omniload"
copyright = "2024-2026, The omniload developers"  # noqa: A001
author = "The omniload developers"

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "myst_parser",
    "sphinx_copybutton",
    "sphinx_design",
    "sphinx_llm.txt",
    "sphinx_reredirects",
    "sphinx_sitemap",
    "sphinx.ext.intersphinx",
    "sphinx.ext.todo",
    "sphinx.ext.ifconfig",
    "sphinxcontrib.mermaid",
    "sphinxext.opengraph",
]

templates_path = ["_templates"]
exclude_patterns = ["_build", "_vale", "Thumbs.db", ".DS_Store"]
suppress_warnings = [
    "myst.header",
]

# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

# Where the documentation is published to. Needed for sphinx-sitemap.
html_baseurl = "https://omniload.readthedocs.io/"

# The theme to use for HTML and HTML Help pages.  See the documentation for
# a list of builtin themes.
#
html_theme = "furo"

# Theme options are theme-specific and customize the look and feel of a theme
# further.  For a list of options available for each theme, see the
# documentation.

html_title = "omniload"

html_theme_options = {
    "sidebar_hide_name": False,
    "light_logo": "brand/omniload-mark.svg",
    "dark_logo": "brand/omniload-mark-dark.svg",
    "source_repository": "https://github.com/panodata/omniload/",
    "source_branch": "main",
    "source_directory": "docs/",
    # "Spectrum on Slate": ink-blue surfaces, violet primary, and warm accents
    # drawn from the connector mark. See Furo's colour variables at
    # https://github.com/pradyunsg/furo/blob/main/src/furo/assets/styles/variables/_colors.scss
    "light_css_variables": {
        "color-brand-primary": "#6D28D9",
        "color-brand-content": "#5B21B6",
        "color-brand-visited": "#9D174D",
        "color-foreground-primary": "#0B1220",
        "color-foreground-secondary": "#475569",
        "color-foreground-muted": "#64748B",
        "color-foreground-border": "#94A3B8",
        "color-background-primary": "#FFFFFF",
        "color-background-secondary": "#F8FAFC",
        "color-background-hover": "#EEF2FF",
        "color-background-hover--transparent": "#EEF2FF00",
        "color-background-border": "#E2E8F0",
        "color-background-item": "#CBD5E1",
        "color-announcement-background": "#0B1220EE",
        "color-announcement-text": "#F8FAFC",
        "color-api-background": "transparent",
        "color-api-background-hover": "#EEF2FF",
        "color-api-overall": "#64748B",
        "color-api-name": "#5B21B6",
        "color-api-pre-name": "#6D28D9",
        "color-api-paren": "#64748B",
        "color-api-keyword": "#0B1220",
        "color-highlight-on-target": "#FEF3C7",
        "color-inline-code-background": "#F0F0F0",
        "color-highlighted-background": "#DDD6FE",
        "color-highlighted-text": "#2E1065",
        "color-guilabel-background": "#EDE9FE80",
        "color-guilabel-border": "#C4B5FD80",
        "color-guilabel-text": "#2E1065",
        "color-admonition-background": "transparent",
        "color-sidebar-background": "#F8FAFC",
        "color-sidebar-background-border": "#E2E8F0",
        "color-sidebar-brand-text": "#0B1220",
        "color-sidebar-caption-text": "#64748B",
        "color-sidebar-link-text": "#475569",
        "color-sidebar-link-text--top-level": "#5B21B6",
        "color-sidebar-item-background": "#F8FAFC",
        "color-sidebar-item-background--current": "#EDE9FE",
        "color-sidebar-search-text": "#0B1220",
        "color-sidebar-search-background": "#FFFFFF",
        "color-sidebar-search-background--focus": "#FFFFFF",
        "color-sidebar-search-border": "#CBD5E1",
        "color-sidebar-search-icon": "#64748B",
        "color-toc-background": "#FFFFFF",
        "color-toc-title-text": "#64748B",
        "color-toc-item-text": "#475569",
        "color-toc-item-text--hover": "#0B1220",
        "color-toc-item-text--active": "#6D28D9",
        "color-content-foreground": "#0B1220",
        "color-header-background": "#FFFFFF",
        "color-header-border": "#E2E8F0",
        "color-header-text": "#0B1220",
        "color-table-header-background": "#F1F5F9",
        "color-table-border": "#E2E8F0",
        "color-card-border": "#E2E8F0",
        "color-card-marginals-background": "#F8FAFC",
        # Font stacks apply to light and dark mode; the dark palette only
        # overrides colors.
        "font-stack--headings": '"Avenir Next", "Segoe UI", system-ui, sans-serif',
        "font-stack--monospace": (
            '"SFMono-Regular", "JetBrains Mono", Menlo, Consolas, monospace'
        ),
    },
    "dark_css_variables": {
        "color-brand-primary": "#A78BFA",
        "color-brand-content": "#C4B5FD",
        "color-brand-visited": "#F472B6",
        "color-foreground-primary": "#E2E8F0",
        "color-foreground-secondary": "#A8B3C4",
        "color-foreground-muted": "#8292A8",
        "color-foreground-border": "#64748B",
        "color-background-primary": "#0B1220",
        "color-background-secondary": "#0F172A",
        "color-background-hover": "#1C2538",
        "color-background-hover--transparent": "#1C253800",
        "color-background-border": "#263449",
        "color-background-item": "#475569",
        "color-announcement-background": "#0B1220EE",
        "color-announcement-text": "#F8FAFC",
        "color-api-background": "transparent",
        "color-api-background-hover": "#1C2538",
        "color-api-overall": "#A8B3C4",
        "color-api-name": "#C4B5FD",
        "color-api-pre-name": "#A78BFA",
        "color-api-paren": "#A8B3C4",
        "color-api-keyword": "#E2E8F0",
        "color-api-added": "#4ADE80",
        "color-api-added-border": "#22C55E",
        "color-api-changed": "#38BDF8",
        "color-api-changed-border": "#0284C7",
        "color-api-deprecated": "#FACC15",
        "color-api-deprecated-border": "#CA8A04",
        "color-api-removed": "#FB7185",
        "color-api-removed-border": "#E11D48",
        "color-highlight-on-target": "#422006",
        "color-inline-code-background": "#0D1117",
        "color-highlighted-background": "#4C1D95",
        "color-highlighted-text": "#EDE9FE",
        "color-guilabel-background": "#4C1D9580",
        "color-guilabel-border": "#7C3AED80",
        "color-guilabel-text": "#EDE9FE",
        "color-admonition-background": "#111827",
        "color-sidebar-background": "#0F172A",
        "color-sidebar-background-border": "#1E293B",
        "color-sidebar-brand-text": "#F1F5F9",
        "color-sidebar-caption-text": "#8292A8",
        "color-sidebar-link-text": "#A8B3C4",
        "color-sidebar-link-text--top-level": "#C4B5FD",
        "color-sidebar-item-background": "#0F172A",
        "color-sidebar-item-background--current": "#1E1B4B",
        "color-sidebar-search-text": "#F1F5F9",
        "color-sidebar-search-background": "#0B1220",
        "color-sidebar-search-background--focus": "#0B1220",
        "color-sidebar-search-border": "#334155",
        "color-sidebar-search-icon": "#8292A8",
        "color-toc-background": "#0B1220",
        "color-toc-title-text": "#8292A8",
        "color-toc-item-text": "#A8B3C4",
        "color-toc-item-text--hover": "#F1F5F9",
        "color-toc-item-text--active": "#A78BFA",
        "color-content-foreground": "#E2E8F0",
        "color-header-background": "#0B1220",
        "color-header-border": "#1E293B",
        "color-header-text": "#F1F5F9",
        "color-table-header-background": "#111827",
        "color-table-border": "#263449",
        "color-card-border": "#263449",
        "color-card-background": "#0F172A",
        "color-card-marginals-background": "#111827",
    },
}

# Syntax highlighting styles matching the light and dark palettes.
pygments_style = "friendly"
pygments_dark_style = "github-dark"

# Browser tab icon, rendered from docs/_static/brand/omniload-favicon.svg.
html_favicon = "_static/brand/omniload-favicon.ico"

# Add any paths that contain custom static files (such as style sheets) here,
# relative to this directory. They are copied after the builtin static files,
# so a file named "default.css" will overwrite the builtin "default.css".
html_static_path = ["_static"]

# Theme-aware styling for connector logos in dark mode.
html_css_files = ["custom.css"]

# Custom sidebar templates, must be a dictionary that maps document names
# to template names.
#
# The default sidebars (for documents that don't match any pattern) are
# defined by theme itself.  Builtin themes are using these templates by
# default: ``['localtoc.html', 'relations.html', 'sourcelink.html',
# 'searchbox.html']``.
#
# html_sidebars = {}

html_show_sourcelink = True


# -- Intersphinx ----------------------------------------------------------

intersphinx_mapping = {}
linkcheck_ignore = [
    r"https://pulse.internetsociety.org/",
    r"https://www.g2.com/",
    r"https://www.trustpilot.com/",
    r"https://developer.eu.surveymonkey.com/",
    r"https://developer.salesforce.com/",
    r"https://developers.facebook.com/",
    r"https://docs.indeed.com/",
    r"https://quickbooks.intuit.com/",
    r"https://app.asana.com/",
    r"https://developer.ca.surveymonkey.com/",
    r"https://docs.customer.io/",
    r"https://personio.de/",
    r"https://www.adjust.com/",
    r"https://support.appsflyer.com/",
    r"https://help.docebo.com/",
    r"https://www.reddit.com/",
    r"https://www.linkedin.com/developers.*",
    r"https://github.com/",
    r"https://web.archive.org/",
    r"https://medium.com/",
    r"https://www.ibm.com/",
    r"https://developers.hubspot.com/",
    r"https://www.chess.com/",
    r"https://nextcloud.com/",
    r"https://cloud.getbruin.com",
]
linkcheck_anchors_ignore_for_url = [
    r"https://developers.zoom.us/",
    r"https://docs.customer.io/",
    r"https://github.com/",
    r"https://support.appsflyer.com/",
    r"https://support.axon.ai/",
    r"https://developers.zoom.us/",
    r"https://docs.customer.io/",
]

# Retry a link a few times before declaring it broken. The linkcheck runs against ~150
# external URLs on every PR (and nightly); without retries a single transient timeout on
# any one host reds the whole lane.
linkcheck_retries = 3

# Disable caching remote inventories completely.
# http://www.sphinx-doc.org/en/stable/ext/intersphinx.html#confval-intersphinx_cache_limit
# intersphinx_cache_limit = 0


# -- Extension configuration -------------------------------------------------

sphinx_tabs_valid_builders = ["linkcheck"]
todo_include_todos = True

# Configure sphinx-copybutton
copybutton_remove_prompts = True
copybutton_line_continuation_character = "\\"
copybutton_prompt_text = (
    r">>> |\.\.\. |\$ |sh\$ |PS> |cr> |mysql> |In \[\d*\]: | {2,5}\.\.\.: | {5,8}: "
)
copybutton_prompt_is_regexp = True

# Configure sphinx-llm.
llms_txt_full_build = True
llms_txt_build_parallel = True

# Emit only translated nodes. Preserving unknown nodes as source text leaks
# document metadata and captions into the Markdown output.
llms_txt_preserve_unknown_nodes = False

# Suppress warnings for node types that have no Markdown translation. The
# documentation build treats warnings as errors.
llms_txt_suppress_unknown_node_warnings = [
    "caption",
    "meta",
    "mermaid",
    "PassthroughTextElement",
    "todo_node",
]

# Configure sphinxext-opengraph
#
# Static social preview image (1200x630), rendered from
# docs/_static/social/omniload.svg with docs/_static/brand/omniload.svg. The
# explicit dimensions and MIME type help Signal, Telegram, and Discourse render
# a large preview card.
ogp_site_url = "https://omniload.readthedocs.io/"
ogp_description_length = 300
ogp_site_name = "omniload"
ogp_image = "_static/social/omniload.jpg"
ogp_image_alt = (
    "omniload logo with six colored connector nodes around a central hub above the "
    "connector categories API, database, filesystem, stream, and format"
)
ogp_use_first_image = False
ogp_type = "website"
ogp_enable_meta_description = True
ogp_custom_meta_tags = [
    '<meta property="og:image:width" content="1200" />',
    '<meta property="og:image:height" content="630" />',
    '<meta property="og:image:type" content="image/jpeg" />',
    '<meta name="twitter:card" content="summary_large_image" />',
]

# Configure sphinx-sitemap
sitemap_url_scheme = "{link}"
sitemap_excludes = [
    "search.html",
    "genindex.html",
    "_snippet/*",
]

# -- Options for MyST -------------------------------------------------

myst_heading_anchors = 3
myst_enable_extensions = [
    "attrs_block",
    "attrs_inline",
    "colon_fence",
    "deflist",
    "fieldlist",
    "html_admonition",
    "html_image",
    "linkify",
    "replacements",
    "strikethrough",
    "substitution",
    "tasklist",
]
myst_substitutions = {}
myst_html_meta = {
    "google-site-verification": "kDH2Ws762oLwf5V3l-fGrYR9-lgLF6S_Bpd4Dairh7A",
    "msvalidate.01": "E9B1983DD903904FDB7F4E5612962EE7",
}
