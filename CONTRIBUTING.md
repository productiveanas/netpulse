# Contributing to netpulse

Thanks for helping improve this project!

## Workflow
1. Fork the repository and create a short feature/fix branch from `main`.
2. Keep changes focused, avoid unrelated edits, and never commit `.env` files or secrets.
3. Run the local verification check before opening a Pull Request:

```bash
go vet ./... && go test -race ./...
```

4. Update `README.md` if you change API routes, environment variables, or behavior.
5. Open a Pull Request describing **what changed**, **why**, and **how you verified it**.

## Code of Conduct
Be respectful, direct, and constructive in all issues and reviews. Security issues should be reported privately via [`SECURITY.md`](SECURITY.md).
