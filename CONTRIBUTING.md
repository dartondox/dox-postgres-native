# Contributing to dox_postgres_native

Thank you for helping Dox. The full guide is here:
https://dartondox.dev/latest/community/contribute/

## Bugs and feature requests

Use GitHub issues: https://github.com/dartondox/dox-postgres-native/issues

For security problems, see [SECURITY.md](SECURITY.md). Do not open a public issue.

## Pull requests

Send changes as pull requests against `main`. Before you ask for review:

- CI is green.
- `dart format` is clean.
- `dart analyze --fatal-infos` has no warnings.
- Add a changelog entry under `## Unreleased` in `CHANGELOG.md`.
- Do not change versions in the PR.

## Tests

Every new feature and every bug fix must add tests.

Run the tests with `dart test`. Most tests need Postgres 16 on `localhost`, with the user `postgres` and the password `postgres`:

```sh
docker run -d --name pg-test -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16
dart test --concurrency=1
```

- Set `DB_HOST` and `DB_PORT` to use a different server.
- The TLS tests start their own Postgres with TLS. They need `docker` and `openssl`. Without these, the TLS tests are skipped.
- `test/bad_server_test.dart`, `test/decode_test.dart` and `test/sql_test.dart` need no database.
- The code of the pool is in the package `dox_io` (`package:dox_io/pool.dart`). Its tests are there, in `test/pool/`.

CI runs the tests on Linux for each push and each pull request. For a pull request, CI also runs them on Windows. CI does not run them on macOS. Run them on a Mac before each release.

## Fuzz tests

A change in the code that reads bytes from the server must keep the fuzz targets in `fuzz/` green. A fix for a bad server message must add a case to `test/bad_server_test.dart`. Read the Fuzzing section of [README.md](README.md) for the targets and how to run them.
