# infra/ — Terraform (AWS)

**Status: ⚪ not started.**

## What this module will be

Terraform provisioning: VPC, EC2 (cluster nodes, 3+), IAM (scoped roles, not root/broad
credentials — NFR 5.2), S3 (artifacts/log archive), ECR (images).

## Note on timing

Also fairly independent of the layer-by-layer sequence — can be started early/in parallel, since
local development happens via Docker Compose (a simulated 3-node cluster on the dev machine)
before anything touches AWS at all. No urgency to build this before Phase 1-3 are working
locally; AWS deployment is a later concern, not a blocker for early phases.

## Requirements

EC2 cluster nodes (Linux, 3+), VPC, scoped IAM roles, S3 for artifact/log archive, ECR for images.
GitHub Actions (`.github/workflows/`) handles CI/CD: tests, builds, image pushes to ECR, rollout.
