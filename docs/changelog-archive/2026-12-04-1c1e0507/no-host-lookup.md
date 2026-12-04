### Changed

- **Notification emails take their Message-ID domain from `SMTP_FROM` (#997).** The part
  after the `@` in a notification's `Message-ID` header is now the sender address's
  domain (`ucsd.edu` for the default `donotreply@ucsd.edu`), where it was the control
  plane host's name. Sending an email no longer looks up that name.
- **`qiita login` starts its local callback server without a hostname lookup (#997).**

### Fixed

- **macOS CI no longer waits on hostname lookups (#997).** On GitHub's macOS runners each
  `socket.getfqdn()` call took 35 s, once per email a test built and once per test
  loopback HTTP server it started.
