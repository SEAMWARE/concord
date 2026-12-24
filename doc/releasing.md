# Releasing

A release is an annotated tag `v<version>` on main. Pushing it runs
[`.github/workflows/release.yml`](https://github.com/SEAMWARE/concord/blob/main/.github/workflows/release.yml), which
publishes the image and the GitHub release.

## Before the tag

One pull request to main, with:

| File | Change |
|---|---|
| `src/version.h` | `CONCORD_VERSION` is the version |
| `CHANGELOG.md`, `changelog.d/` | `tools/changelog.sh --release <version>`: the entries become the section `## <version> — <date>`, and their files are removed |
| `README.md` | the version line reads `- **Version:** <version>, released <date> - see the [changelog](CHANGELOG.md)` |

Then, on main once it is merged:

```sh
git tag -a v0.1.0 -m "concord 0.1.0"
git push origin v0.1.0
```

## What the workflow does

1. **Checks**: the tag's version is `src/version.h`'s; `CHANGELOG.md` has the version's section (not one that says
   "not released yet"); `changelog.d/` has no entries left; the README's version line names the version and doesn't
   say "not released yet". A failed check stops the workflow before anything is published.
2. **Builds the image** from the tag's commit and each cor-lib's main at that moment (`docker/vendor-libs.sh`), and
   checks that the image's `concord --version` is the release's.
3. **Pushes** `quay.io/seamware/concord:<version>` and `:latest`.
4. **Publishes the GitHub release** `concord <version>`. Its notes have the `docker run` line, the changelog section
   and the commit of each cor-lib.

It needs the repository secrets `QUAY_USERNAME` and `QUAY_PASSWORD`, of a quay.io robot account that can write
`seamware/concord`. The repository variable `QUAY_NAMESPACE`, if set, replaces `seamware`.

The image is amd64 only.
