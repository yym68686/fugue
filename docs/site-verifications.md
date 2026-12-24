# Website ownership on a Fugue application hostname

Use the service's route panel. To verify a single HTTPS site without DNS, add
its URL prefix in Search Console and keep the supplied HTML tag on the public
homepage or serve the verification file. For a Domain property enter the exact
assigned hostname, without a scheme, path or www prefix. Never request the
platform parent. Paste the complete Google TXT value into the panel, check all
authoritative answers, then finish verification at Google. Keep the record
while it is needed. Bing Webmaster Tools can import a verified Google property.

Only an exclusive, single-label application root route can publish a value.
Platform infrastructure, explicit domain bindings, project route tables,
shared paths and child assignments do not qualify. Use Hosted DNS for a zone
you own. There is no new DNS zone permission, delegation, address override,
certificate grant or billing change. Google may use a token across products.
Publish only tokens for accounts you trust.

## CLI

Use the app name or ID. Add `--project` and `--tenant` to disambiguate names.
Check that the hostname shown by `ls` matches the Domain property in Search Console.

```sh
fugue app domain verification ls my-app
fugue app domain verification add my-app --value "$GOOGLE_SITE_VERIFICATION"
fugue app domain verification ls my-app --json
```

Set `GOOGLE_SITE_VERIFICATION` to the full `google-site-verification=…` TXT value.
The CLI submits the hostname from the resolved app. If it changed, check the new
hostname before submitting again. Wait for `published` before verifying at Google.
When the proof is no longer needed, use the record ID from `ls` to withdraw it.

```sh
fugue app domain verification delete my-app site_example
```

All three commands support `--json`. A successful delete may return `withdrawing`
while DNS converges. The `withdrawn` state includes the cache hold.

## API and lifecycle

Use GET and POST on `/v1/apps/{id}/route/site-verifications` with app.read
and app.write respectively. POST takes exactly `expected_hostname` and
`value`. The hostname guards against stale forms. Identical active submissions
reuse the row. Each allocation can retain up to five values including withdrawals.
Use DELETE on the same path with `/{verification_id}` and app.write. A value
is public by design, but it is never required in the request URL.

The producer reads current rows in the same PostgreSQL snapshot as routes
and mail, merging values into the owner's TXT RRset only. Existing TTLs
are retained and new sets use 300 seconds. Saving intent does not prove
publication. Check DNS again after the ordinary signed configuration rollout.
Published requires affirmative authoritative TXT answers from every configured
nameserver address. Unknown means that evidence is incomplete. Neither state
attests to Google account ownership.

Deleting the app or moving it off the name starts withdrawal automatically.
Before a transfer in place, a change to shared paths, or delegation, withdraw
the values and wait for clearance. The original assignment can continue
serving while the reservation is held. The global producer checks one due
withdrawal per capture. The database keeps reservations across process restarts
and app deletion. Release requires absence in the verified full DNS bundle and
on all authorities, followed by another successful check at least 24 hours
later. A failed check retains the reservation. Check producer status, the
verified full release, nameserver glue and authoritative TXT answers if the
hold persists. DNS cleanup cannot immediately revoke third-party permissions.
Review owners in the external product before transferring a site.
