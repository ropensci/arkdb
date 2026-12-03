Dear CRAN maintainers,

This release fixes the error in the `--run-donttest` check listed under
"Additional issues". The `local_db()` example set its database directory to
`tempdir()`, which collided with the `duckdb` directory that duckdb >= 2.0
creates there. The example now uses a subdirectory of `tempdir()`.

Changes in this release are described in NEWS.md.


Carl
