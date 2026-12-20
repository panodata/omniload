(deploy)=

# Deployment

omniload runs as a CLI process, so it fits a scheduled job, a container task,
or a serverless function. For the published container image, see {ref}`Container
Setup <install-container>`. These pages cover recipes for managed compute
services.

## Managed runtimes

- [Managed runtimes](managed/index.md): recipes that build an image, provision
  the service, and run one bounded job per invocation.
- [Lambda container image](managed/aws-lambda.md): run one job on AWS Lambda.

```{toctree}
:maxdepth: 1
:hidden:
managed/index
```
