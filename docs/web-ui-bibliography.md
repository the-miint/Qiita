# Web interface: design references

The standards and guidance the qiita-miint web pages follow, and where their logo
comes from. The site's About page shows this file; the deploy copies it to the
control plane's host, which renders it at startup with raw HTML shown as text.

## Accessibility

- **Web Content Accessibility Guidelines (WCAG) 2.2**, W3C, at
  <https://www.w3.org/TR/WCAG22/>. The pages are built to level AA. The About
  page's accessibility statement says which pages the claim covers.
- **W3C ARIA Authoring Practices Guide (APG)**, at <https://www.w3.org/WAI/ARIA/apg/>.
  The interface's visual design decided that complex components are written from
  its descriptions, without its example code, and that each one gets keyboard tests
  in a browser test tier. That tier is not built yet.

## Design systems

- **U.S. Web Design System (USWDS)**, at <https://designsystem.digital.gov/>, and
  the **GOV.UK Design System**, at <https://design-system.service.gov.uk/>, with
  the **GOV.UK Service Manual**, at <https://www.gov.uk/service-manual>. The
  interface's visual design decided that their guidance is followed as ideas. No
  code, styles or assets are copied from them; the pages use their own design
  tokens.

## Browser sessions and forms

- **OWASP Session Management Cheat Sheet**, at
  <https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html>,
  and **OWASP Cross-Site Request Forgery Prevention Cheat Sheet**, at
  <https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html>.
  The browser-session design follows them for the session cookie's attributes, the
  session limits and the check on every form.
- **NIST SP 800-63B-4**, at <https://csrc.nist.gov/pubs/sp/800/63/b/4/final>. The
  browser-session design read its reauthentication guidance for AAL2 when it chose
  the session limits. The About page's accessibility statement gives the limits in
  force.

## Logo

The Qiita logo (`logo.png`, `logo-clear.png`) and the site icon (`favicon.ico`) are
copied from the Qiita repository, github.com/qiita-spots/qiita, at commit
`3b390e01199dd40ec1a3b51f938ce3b0cd2e579e` (files `qiita_pet/static/img/logo.png`,
`qiita_pet/static/img/logo-clear.png` and `qiita_pet/static/img/favicon.ico`). That
repository is under the Modified BSD license: "Copyright (c) 2013, Qiita development
team".
