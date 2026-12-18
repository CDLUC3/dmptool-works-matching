# dmptool-works-matching change log

## 2026-12-18
- Added the `dmpworks opensearch roles works-reader` command, which creates a read-only works index role for another service and maps its IAM role

## 2026-11-04
- Fix issue where we were referencing the `latest` tag when we should be using `dmpworks-latest`
- Update Dockerfiles to run dnf clean and update
- Fix some issues with Makefile format
- Upgraded all Python dependencies
- Upgraded all Rust dependenices

## 2026-10-01
- Update Codebuild and CodePipelines to use shared UC3 codestar connections
- Added documentation in the docs/aws/architectur.md to explain how to include the var file when running sceptre commands

## 2026-06-25
- Update Dockerfile.builder to use the AWS public ECR instead of Dockerhub for the amazonlinux 2023 base image
- Update py03 rust dependency version

