## What this changes

<!-- What the change does, and why. If it fixes an issue, "Refs #N" - not "Closes #N": the person who reported it
     closes it, after verifying. -->

## How it was verified

<!-- Not "tests pass" - which tests, and what would have failed before.

     For a bug fix, the useful evidence is that the new test FAILS without the fix: revert the fix, run the test,
     watch it fail. Say so here. -->

- [ ] `make test` passes, and `make valgrind` (concord under valgrind) for a change in `src/` or a sink
- [ ] a test covers this change, and it fails without it
- [ ] a `changelog.d/` entry, if a user would notice the change
- [ ] documentation updated, if behaviour changed

## Anything a reviewer should look at first

<!-- The part you are least sure about. -->
