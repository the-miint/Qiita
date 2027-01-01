# Web interface: design references

The standards and guidance the Qiita web pages follow, and where their logo
comes from. The site's About page shows this file; the deploy copies it to the
control plane's host, which renders it at startup with raw HTML shown as text.

## Accessibility

- [Web Content Accessibility Guidelines (WCAG) 2.2](https://www.w3.org/TR/WCAG22/),
  W3C. The pages are built to level AA. The About page's accessibility statement
  says which pages the claim covers.
- [W3C ARIA Authoring Practices Guide (APG)](https://www.w3.org/WAI/ARIA/apg/). The
  pages use the ARIA roles it describes where plain HTML says too little. None of
  its example code is used.

## Design systems

- [U.S. Web Design System (USWDS)](https://designsystem.digital.gov/), and the
  [GOV.UK Design System](https://design-system.service.gov.uk/), with the
  [GOV.UK Service Manual](https://www.gov.uk/service-manual). The pages take ideas
  from their guidance; no code, styles or assets are copied from them, and the
  pages' colors, type and spacing are their own.

## Browser sessions and forms

- [OWASP Session Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html),
  and [OWASP Cross-Site Request Forgery Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html).
  The pages follow them: a sign-in is kept in a `__Host-` cookie that is `Secure`,
  `HttpOnly` and `SameSite=Strict`, it ends after a fixed time and after a time
  without activity, and every form that sends a change carries a value tied to the
  browser, which the server checks before it acts on the form.
- [NIST SP 800-63B-4](https://csrc.nist.gov/pubs/sp/800/63/b/4/final). The two
  sign-in limits are within the ones it recommends for reauthentication at AAL2: at
  most 24 hours, and at most 1 hour without activity. The About page's
  accessibility statement gives the limits in force.

## Logo

The Qiita logo (`logo.png`, `logo-clear.png`) and the site icon (`favicon.ico`) are
copied from the
[Qiita repository](https://github.com/qiita-spots/qiita/tree/3b390e01199dd40ec1a3b51f938ce3b0cd2e579e/qiita_pet/static/img)
(`qiita_pet/static/img`, at commit `3b390e01199dd40ec1a3b51f938ce3b0cd2e579e`). That
repository is under the
[Modified BSD license](https://github.com/qiita-spots/qiita/blob/3b390e01199dd40ec1a3b51f938ce3b0cd2e579e/LICENSE):
"Copyright (c) 2013, Qiita development team".
