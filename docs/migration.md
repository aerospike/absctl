# Migration Guide

Changes in behavior to check before you upgrade `absctl`.

## Upgrading from v1.3.0 or earlier

### `--services-alternate` requires an alternate address on every node

`absctl` now uses aerospike-client-go v8.11.0, which refuses to connect to a node that has no alternate address when
`--services-alternate` (`services-alternate: true` in the configuration file) is set. Earlier versions could still
connect in some cases, for example to a single-node cluster, or when every node was listed in `--host`. The option is
off by default; commands that do not set it are not affected.

Affected commands fail with exit code `1` and one of these errors:

- `ALTERNATE_ADDRESS_MISSING`. Its text names the client setting, `UseServicesAlternate`, which is `--services-alternate`
  in `absctl`.
- `Node not found for partition`, when only some of the nodes have no alternate address. A `restore` that fails this way
  may already have written some records.

Before upgrading, check each node. An empty result means that it has no alternate address:

```bash
asinfo -v service-clear-alt   # service-tls-alt when absctl connects over TLS
```

If any node has none, do one of the following:

- Set `alternate-access-address` on every node (`tls-alternate-access-address` for TLS).
- Remove `--services-alternate`, if `absctl` can reach the regular addresses of the nodes.
