# Contributing

Thanks for helping improve `iceberg-catalog`! Contributions of every size are
welcome, including ideas, bug reports, code, tests, examples, and
documentation. You can send a pull request whenever you have something to
share.

## AI-assisted contributions

AI tools are welcome throughout the contribution process. Use them as much as
you like for exploring, planning, writing, reviewing, and improving your work.
Fully AI-generated contributions are welcome, and you do not need to disclose
AI use. Please check the result for correctness and fit with the project.

## Development

Use Node.js 22.15 or later and npm. From the repository root, install the
dependencies and run the checks:

```sh
npm ci
npm run build
npm run lint
npm test
```

See the [development guide](docs/development.md) for the Java REST
Compatibility Kit and additional interoperability instructions.

## Verify a coordinated release

Check out the matching `iceberg-typescript` and `iceberg-sql` revisions next to
this repository and install each repository's dependencies with `npm ci`.
Run `npm run test:packed-stack -- /path/to/artifacts` to build all three
packages, install their tarballs in a clean directory, and exercise recovery
and rename. The scenario workflow follows the release tags. Repository
variables `ICEBERG_TYPESCRIPT_REF` and `ICEBERG_SQL_REF` can select candidate
revisions for a coordinated pre-release check.
