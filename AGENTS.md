# Repository guidance

## AWS

Use the AWS CLI for AWS work, never the AWS MCP server: it doesn't work in Amp.
Orbs have no AWS credentials, so run the CLI from an Amp thread on one of the
owner's runners, which have it configured: the Mac (`Joses-MacBook-Pro-2.local`)
or the Windows PC (`desktop`). Start that thread with `create_thread` and
`executor: runner`. The production nodes are EC2 instances tagged
`production-cluster-node-1` and `production-cluster-node-2`, reachable over SSM.
