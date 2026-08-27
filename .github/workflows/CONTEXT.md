# .github/workflows/ — CI/CD

**Status: ⚪ not started.**

GitHub Actions: tests + builds for each Go module/Python agent, image builds, pushes to ECR,
cluster rollout. Reasonable to add a minimal `test.yml` (run `go test ./...` per module) as soon
as Phase 1 has real tests — no need to wait for the full stack.
