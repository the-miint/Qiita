"""The web pages: server-rendered Jinja pages at the top-level paths in
`qiita_common.page_paths`, outside the REST API.

`install.install_pages` wires them into the app. This module imports nothing, so
`pages.names` can be imported from anywhere in the control plane without loading
the page routes.
"""
