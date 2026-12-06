# Aerospike server-integrated backup (`absctl snapshot-backup`)

This page describes the server-integrated backup commands exposed by `absctl snapshot-backup`.
These commands coordinate backups through the Aerospike cluster rather than scanning records from a client.

<!-- docgen -->

## start

Start a server-integrated backup

Start a server-integrated backup on the Aerospike cluster and
follow its progress until it completes. Interrupting the command
stops the reporting only; use the abort command to stop the backup.
With --async the command returns as soon as the cluster accepts
the backup.

When the job ends, the command prints a report. If the cluster does not
report when the job finished, the duration in the report is approximate:
it is measured up to when the command saw the job end, rounded to the
second, and marked with "~" in the text report (the JSON log carries the
same value without the mark). When the command cannot tell when the job
ended, such as for a job it never saw running, the text report shows the
duration as "-" and the JSON log leaves it out.

### Supported flags
```bash

Usage:
  absctl snapshot-backup start [flags]

General Flags:
  -Z, --help[=true|false]       Display help information.
  -v, --verbose[=true|false]    Enable more detailed logging.
      --log-level string        Determine log level for --verbose output. Log levels are: debug, info, warn, error. (default "debug")
      --log-json[=true|false]   Set output in JSON format for parsing by external tools.
      --log-file string         Path to log file. If empty, logs will be printed to stderr.
      --config string           Path to YAML configuration file. The file is the single source of truth: no other flags are allowed with --config, except --version, --help.

Aerospike Client Flags:
  -h, --host host[:tls-name][:port][,...]                                                                     The Aerospike host. (default 127.0.0.1)
  -p, --port int                                                                                              The default Aerospike port. (default 3000)
  -U, --user string                                                                                           The Aerospike user for the connection to the Aerospike cluster.
  -P, --password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"               The Aerospike password for the connection to the Aerospike
                                                                                                              cluster.
      --auth INTERNAL,EXTERNAL,PKI                                                                            The authentication mode used by the Aerospike server. INTERNAL
                                                                                                              uses standard user/pass. EXTERNAL uses external methods (like LDAP)
                                                                                                              which are configured on the server. EXTERNAL requires TLS. PKI allows
                                                                                                              TLS authentication and authorization based on a certificate. No
                                                                                                              username needs to be configured. (default INTERNAL)
      --tls-enable[=true|false]                                                                               Enable TLS authentication with Aerospike. If false, other TLS
                                                                                                              options are ignored.
      --tls-name string                                                                                       The server TLS context to use to authenticate the connection to
                                                                                                              Aerospike.
      --tls-cafile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                 The CA used when connecting to Aerospike.
      --tls-capath <cert-path-name>                                                                           A path containing CAs for connecting to Aerospike.
      --tls-certfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                               The certificate file for mutual TLS authentication with
                                                                                                              Aerospike.
      --tls-keyfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                The key file used for mutual TLS authentication with Aerospike.
      --tls-keyfile-password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"   The password used to decrypt the key file if encrypted.
      --tls-protocols "[[+][-]all] [[+][-]TLSv1] [[+][-]TLSv1.1] [[+][-]TLSv1.2] [[+][-]TLSv1.3]"             Set the TLS protocol selection criteria. This format is the same
                                                                                                              as Apache's SSLProtocol documented at
                                                                                                              https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol (default +TLSv1.2)
      --services-alternate[=true|false]                                                                       Determines if the client should use "services-alternate" instead
                                                                                                              of "services" in info request during cluster tending.
      --client-timeout int         Initial host connection timeout duration. The timeout when opening a connection
                                   to the server host for the first time. (default 30000)
      --client-idle-timeout int    Idle timeout. Every time a connection is used, its idle
                                   deadline will be extended by this duration. When this deadline is reached,
                                   the connection will be closed and discarded from the connection pool.
                                   The value is limited to 24 hours (86400s).
                                   It's important to set this value to a few seconds less than the server's proto-fd-idle-ms
                                   (default 60000 milliseconds or 1 minute), so the client does not attempt to use a socket
                                   that has already been reaped by the server.
                                   Connection pools are now implemented by a LIFO stack. Connections at the tail of the
                                   stack will always be the least used. These connections are checked for IdleTimeout
                                   on every tend (usually 1 second).

      --client-login-timeout int   Specifies the login operation timeout for external authentication methods such as LDAP. (default 10000)

Backup Flags:
  -n, --namespace string              The namespace to be backed up.
      --path string                   Key prefix in the bucket to write the backup under.
  -a, --modified-after string         <YYYY-MM-DD_HH:MM:SS>
                                      Perform an incremental backup; only include records
                                      that changed after the given date and time. The system's
                                      local timezone applies. If only HH:MM:SS is specified, then
                                      today's date is assumed as the date. If only YYYY-MM-DD is
                                      specified, then 00:00:00 (midnight) is assumed as the time.
                                      Must be after 2010-01-01 and not in the future.

  -b, --modified-before string        <YYYY-MM-DD_HH:MM:SS>
                                      Only include records that last changed before the given
                                      date and time. May be combined with --modified-after to specify a range.
                                      Must be after 2010-01-01.
  -s, --set-list string               The set(s) to be backed up. Accepts comma-separated values with no spaces: 'set1,set2,set3'
                                      If empty, include all sets.
  -B, --bin-list string               Only include the given bins in the backup.
                                      Accepts comma-separated values with no spaces: 'bin1,bin2,bin3'
                                      If empty include all bins.
  -f, --filter-exp string             Base64 encoded filter expression. Only live records are filtered,
                                      tombstones are always backed up.
  -I, --no-indexes[=true|false]       Exclude indexes from the backup.
  -u, --no-udfs[=true|false]          Exclude user-defined functions from the backup.
      --no-config[=true|false]        Do not upload the config file of each node with the backup.
      --policy string                 Backup policy: strict, best-effort or fuzzy. strict aborts the backup
                                      on any failure. best-effort commits the backup as fuzzy instead of
                                      aborting it on a failure after the base scan is durable cluster-wide.
                                      fuzzy runs the base scan only, without the change stream.
                                      The value is case-insensitive. If empty, the server default is used.
      --async[=true|false]            Return as soon as the cluster accepts the backup, without
                                      following its progress. Use the progress command to follow
                                      the backup later.
  -L, --records-per-second int        Limit the records per second of each scan on each node.
                                      A non-zero value must be at least 5 x --parallel-readers, or 20 when
                                      --parallel-readers is 0 and the server uses its default of 4 threads.
                                      If 0, the server default is used, which is no limit.
      --parallel-readers int          Number of scan threads per node, from 1 to 128.
                                      If 0, the server default is used.
      --parallel-upload-threads int   Number of upload threads per node, from 1 to 128.
                                      If 0, the server default is used.

AWS Storage Flags:
For S3, the storage bucket name must be set with the --s3-bucket-name flag.
--directory path will only contain the folder name.
--s3-endpoint-override is used for MinIO storage instead of AWS.
With a Secret Agent configured, the values of these flags can be fetched from it:
--s3-bucket-name, --s3-region, --s3-profile, --s3-endpoint-override, --s3-access-key-id,
--s3-secret-access-key.
      --s3-bucket-name string         Existing S3 bucket name
      --s3-region string              The S3 region that the bucket(s) exist in. Required.
      --s3-profile string             The S3 profile to use for credentials.
      --s3-access-key-id string       S3 access key ID. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-secret-access-key string   S3 secret access key. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-endpoint-override string   An alternate URL endpoint to send S3 API calls to.
                                      An http:// or https:// URL with a host, the scheme in lower case.
      --s3-throughput int             Target throughput of the S3 client per node, in gigabits per second
                                      (Gbit/s), from 1 to 400. If 0, the server default is used.

Secret Agent Flags:
Options pertaining to the Aerospike Secret Agent.
See documentation here: https://aerospike.com/docs/tools/secret-agent.
The values of these flags can be fetched from the Aerospike Secret Agent:
--host, --port, --user, --password, --tls-name, --tls-cafile, --tls-capath, --tls-certfile,
--tls-keyfile, --tls-keyfile-password, --tls-protocols.
Every storage section names the flags of the section that can be fetched too.
The --tls-* flags among them are used, and their secrets fetched, only with --tls-enable.
A 'secrets:' value is an error when no Secret Agent is configured with --sa-address.
To use a secret as an option, use this format: 'secrets:[<resource_name>:]<secret_name>'
Example: absctl snapshot-backup start --s3-secret-access-key secrets:resource1:s3secret
      --sa-connection-type string   Secret Agent connection type. Supported types: TCP, UNIX. (default "TCP")
      --sa-address string           Secret Agent host for TCP connection or socket file path for UDS connection.
      --sa-port int                 Secret Agent port (only for TCP connection).
      --sa-timeout int              Secret Agent request timeout in milliseconds. It bounds the whole request,
                                    from connecting to receiving the response. (default 10000)
      --sa-ca-file string           Path to ca file for encrypted connections.
      --sa-tls-name string          TLS name (SNI) for encrypted connections.
      --sa-cert-file string         Path to a client certificate file for mutual TLS authentication.
                                    Requires --sa-key-file and --sa-ca-file.
      --sa-key-file string          Path to a client private key file for mutual TLS authentication.
                                    Requires --sa-cert-file and --sa-ca-file.
      --sa-is-base64[=true|false]   Whether Secret Agent responses are Base64 encoded.
```

## list

List server-integrated backups

List available server-integrated backups from the configured storage.

### Supported flags
```bash

Usage:
  absctl snapshot-backup list [flags]

General Flags:
  -Z, --help[=true|false]       Display help information.
  -v, --verbose[=true|false]    Enable more detailed logging.
      --log-level string        Determine log level for --verbose output. Log levels are: debug, info, warn, error. (default "debug")
      --log-json[=true|false]   Set output in JSON format for parsing by external tools.
      --log-file string         Path to log file. If empty, logs will be printed to stderr.
      --config string           Path to YAML configuration file. The file is the single source of truth: no other flags are allowed with --config, except --version, --help.

Backup Flags:
      --path string   Path to list backups from.

AWS Storage Flags:
For S3, the storage bucket name must be set with the --s3-bucket-name flag.
--directory path will only contain the folder name.
--s3-endpoint-override is used for MinIO storage instead of AWS.
With a Secret Agent configured, the values of these flags can be fetched from it:
--s3-bucket-name, --s3-region, --s3-profile, --s3-endpoint-override, --s3-access-key-id,
--s3-secret-access-key.
      --s3-bucket-name string         Existing S3 bucket name
      --s3-region string              The S3 region that the bucket(s) exist in.
      --s3-profile string             The S3 profile to use for credentials.
      --s3-access-key-id string       S3 access key ID. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-secret-access-key string   S3 secret access key. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-endpoint-override string   An alternate URL endpoint to send S3 API calls to.
      --s3-retry-max-attempts int     Maximum number of attempts that should be made in case of an error.
                                      Used locally by absctl only, it is not sent to the server. (default 10)
      --s3-retry-max-backoff int      Max backoff duration (in ms) between retried attempts.
                                      The delay increases exponentially with each retry up to the maximum specified by s3-retry-max-backoff.
                                      Used locally by absctl only, it is not sent to the server. (default 90000)
      --s3-max-conns-per-host int     Max connections per host optionally limits the total number of connections per host,
                                      including connections in the dialing, active, and idle states. On limit violation, dials will block.
                                      0 means no limit.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-request-timeout int        Timeout (in ms) specifies a time limit for requests made by this Client.
                                      The timeout includes connection time, any redirects, and reading the response body.
                                      0 means no limit.
                                      Used locally by absctl only, it is not sent to the server. (default 600000)

Secret Agent Flags:
Options pertaining to the Aerospike Secret Agent.
See documentation here: https://aerospike.com/docs/tools/secret-agent.
Every storage section names the flags whose values can be fetched from the
Aerospike Secret Agent.
A 'secrets:' value is an error when no Secret Agent is configured with --sa-address.
To use a secret as an option, use this format: 'secrets:[<resource_name>:]<secret_name>'
Example: absctl snapshot-backup list --s3-secret-access-key secrets:resource1:s3secret
      --sa-connection-type string   Secret Agent connection type. Supported types: TCP, UNIX. (default "TCP")
      --sa-address string           Secret Agent host for TCP connection or socket file path for UDS connection.
      --sa-port int                 Secret Agent port (only for TCP connection).
      --sa-timeout int              Secret Agent request timeout in milliseconds. It bounds the whole request,
                                    from connecting to receiving the response. (default 10000)
      --sa-ca-file string           Path to ca file for encrypted connections.
      --sa-tls-name string          TLS name (SNI) for encrypted connections.
      --sa-cert-file string         Path to a client certificate file for mutual TLS authentication.
                                    Requires --sa-key-file and --sa-ca-file.
      --sa-key-file string          Path to a client private key file for mutual TLS authentication.
                                    Requires --sa-cert-file and --sa-ca-file.
      --sa-is-base64[=true|false]   Whether Secret Agent responses are Base64 encoded.
```

## progress

Show the progress of a backup

Show the progress of a currently running server-integrated backup.

When the job ends, the command prints a report. If the cluster does not
report when the job finished, the duration in the report is approximate:
it is measured up to when the command saw the job end, rounded to the
second, and marked with "~" in the text report (the JSON log carries the
same value without the mark). When the command cannot tell when the job
ended, such as for a job it never saw running, the text report shows the
duration as "-" and the JSON log leaves it out.

### Supported flags
```bash

Usage:
  absctl snapshot-backup progress [flags]

General Flags:
  -Z, --help[=true|false]       Display help information.
  -v, --verbose[=true|false]    Enable more detailed logging.
      --log-level string        Determine log level for --verbose output. Log levels are: debug, info, warn, error. (default "debug")
      --log-json[=true|false]   Set output in JSON format for parsing by external tools.
      --log-file string         Path to log file. If empty, logs will be printed to stderr.
      --config string           Path to YAML configuration file. The file is the single source of truth: no other flags are allowed with --config, except --version, --help.

Aerospike Client Flags:
  -h, --host host[:tls-name][:port][,...]                                                                     The Aerospike host. (default 127.0.0.1)
  -p, --port int                                                                                              The default Aerospike port. (default 3000)
  -U, --user string                                                                                           The Aerospike user for the connection to the Aerospike cluster.
  -P, --password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"               The Aerospike password for the connection to the Aerospike
                                                                                                              cluster.
      --auth INTERNAL,EXTERNAL,PKI                                                                            The authentication mode used by the Aerospike server. INTERNAL
                                                                                                              uses standard user/pass. EXTERNAL uses external methods (like LDAP)
                                                                                                              which are configured on the server. EXTERNAL requires TLS. PKI allows
                                                                                                              TLS authentication and authorization based on a certificate. No
                                                                                                              username needs to be configured. (default INTERNAL)
      --tls-enable[=true|false]                                                                               Enable TLS authentication with Aerospike. If false, other TLS
                                                                                                              options are ignored.
      --tls-name string                                                                                       The server TLS context to use to authenticate the connection to
                                                                                                              Aerospike.
      --tls-cafile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                 The CA used when connecting to Aerospike.
      --tls-capath <cert-path-name>                                                                           A path containing CAs for connecting to Aerospike.
      --tls-certfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                               The certificate file for mutual TLS authentication with
                                                                                                              Aerospike.
      --tls-keyfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                The key file used for mutual TLS authentication with Aerospike.
      --tls-keyfile-password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"   The password used to decrypt the key file if encrypted.
      --tls-protocols "[[+][-]all] [[+][-]TLSv1] [[+][-]TLSv1.1] [[+][-]TLSv1.2] [[+][-]TLSv1.3]"             Set the TLS protocol selection criteria. This format is the same
                                                                                                              as Apache's SSLProtocol documented at
                                                                                                              https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol (default +TLSv1.2)
      --services-alternate[=true|false]                                                                       Determines if the client should use "services-alternate" instead
                                                                                                              of "services" in info request during cluster tending.
      --client-timeout int         Initial host connection timeout duration. The timeout when opening a connection
                                   to the server host for the first time. (default 30000)
      --client-idle-timeout int    Idle timeout. Every time a connection is used, its idle
                                   deadline will be extended by this duration. When this deadline is reached,
                                   the connection will be closed and discarded from the connection pool.
                                   The value is limited to 24 hours (86400s).
                                   It's important to set this value to a few seconds less than the server's proto-fd-idle-ms
                                   (default 60000 milliseconds or 1 minute), so the client does not attempt to use a socket
                                   that has already been reaped by the server.
                                   Connection pools are now implemented by a LIFO stack. Connections at the tail of the
                                   stack will always be the least used. These connections are checked for IdleTimeout
                                   on every tend (usually 1 second).

      --client-login-timeout int   Specifies the login operation timeout for external authentication methods such as LDAP. (default 10000)

Backup Flags:
      --backup-id string     Backup id
      --path string          Key prefix in the bucket the backup was written under.
                             Must match the --path the backup was started with.
      --watch[=true|false]   Watch the progress of the backup.

AWS Storage Flags:
For S3, the storage bucket name must be set with the --s3-bucket-name flag.
--directory path will only contain the folder name.
--s3-endpoint-override is used for MinIO storage instead of AWS.
With a Secret Agent configured, the values of these flags can be fetched from it:
--s3-bucket-name, --s3-region, --s3-profile, --s3-endpoint-override, --s3-access-key-id,
--s3-secret-access-key.
      --s3-bucket-name string         Existing S3 bucket name
      --s3-region string              The S3 region that the bucket(s) exist in.
      --s3-profile string             The S3 profile to use for credentials.
      --s3-access-key-id string       S3 access key ID. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-secret-access-key string   S3 secret access key. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-endpoint-override string   An alternate URL endpoint to send S3 API calls to.
      --s3-retry-max-attempts int     Maximum number of attempts that should be made in case of an error.
                                      Used locally by absctl only, it is not sent to the server. (default 10)
      --s3-retry-max-backoff int      Max backoff duration (in ms) between retried attempts.
                                      The delay increases exponentially with each retry up to the maximum specified by s3-retry-max-backoff.
                                      Used locally by absctl only, it is not sent to the server. (default 90000)
      --s3-max-conns-per-host int     Max connections per host optionally limits the total number of connections per host,
                                      including connections in the dialing, active, and idle states. On limit violation, dials will block.
                                      0 means no limit.
                                      Used locally by absctl only, it is not sent to the server.

Secret Agent Flags:
Options pertaining to the Aerospike Secret Agent.
See documentation here: https://aerospike.com/docs/tools/secret-agent.
The values of these flags can be fetched from the Aerospike Secret Agent:
--host, --port, --user, --password, --tls-name, --tls-cafile, --tls-capath, --tls-certfile,
--tls-keyfile, --tls-keyfile-password, --tls-protocols.
Every storage section names the flags of the section that can be fetched too.
The --tls-* flags among them are used, and their secrets fetched, only with --tls-enable.
A 'secrets:' value is an error when no Secret Agent is configured with --sa-address.
To use a secret as an option, use this format: 'secrets:[<resource_name>:]<secret_name>'
Example: absctl snapshot-backup progress --s3-secret-access-key secrets:resource1:s3secret
      --sa-connection-type string   Secret Agent connection type. Supported types: TCP, UNIX. (default "TCP")
      --sa-address string           Secret Agent host for TCP connection or socket file path for UDS connection.
      --sa-port int                 Secret Agent port (only for TCP connection).
      --sa-timeout int              Secret Agent request timeout in milliseconds. It bounds the whole request,
                                    from connecting to receiving the response. (default 10000)
      --sa-ca-file string           Path to ca file for encrypted connections.
      --sa-tls-name string          TLS name (SNI) for encrypted connections.
      --sa-cert-file string         Path to a client certificate file for mutual TLS authentication.
                                    Requires --sa-key-file and --sa-ca-file.
      --sa-key-file string          Path to a client private key file for mutual TLS authentication.
                                    Requires --sa-cert-file and --sa-ca-file.
      --sa-is-base64[=true|false]   Whether Secret Agent responses are Base64 encoded.
```

## validate

Validate server-integrated backups

Validate available server-integrated backups from the configured storage.

### Supported flags
```bash

Usage:
  absctl snapshot-backup validate [flags]

Validation is done by the absctl tool; nothing is sent to the server.

Every checked segment is compared against the size and checksum its manifest records.
With --parse-segments every checked segment is also parsed record by record and its
records are counted, which costs more CPU and memory; without it, records are counted
from the manifests only.

Issues found are written to the issues file (--issues-file), one JSON object per line. The file is
created only when an issue is found.

Record counts, from the manifests and from parsed segments, are not the number of
records a restore writes: they add up the base round, the incremental round and the
change stream, which save the same record more than once, and a restore keeps one
copy of each.

General Flags:
  -Z, --help[=true|false]       Display help information.
  -v, --verbose[=true|false]    Enable more detailed logging.
      --log-level string        Determine log level for --verbose output. Log levels are: debug, info, warn, error. (default "debug")
      --log-json[=true|false]   Set output in JSON format for parsing by external tools.
      --log-file string         Path to log file. If empty, logs will be printed to stderr.
      --config string           Path to YAML configuration file. The file is the single source of truth: no other flags are allowed with --config, except --version, --help.

Backup Flags:
      --sample-size int               Number of segments for random validation. 0 means validate all segments. (default 10000)
      --backup-id string              Backup id
      --path string                   Key prefix in the bucket the backup was written under.
                                      Must match the --path the backup was started with.
      --parse-segments[=true|false]   Parse every checked segment record by record and count the records it holds.
                                      Without it, segments are checked against the size and checksum their manifest records,
                                      and records are counted from the manifests only. Parsing costs more CPU and memory.
      --issues-file string            Regular file to write the issues found by validation to, one JSON object per line.
                                      The file is created only when an issue is found, and overwritten if it exists.
                                      A run that finds no issue leaves an existing file untouched, so check the
                                      report rather than whether the file exists.
                                      Default: <backup-id>-validation-<UTC timestamp>.jsonl in the current directory,
                                      or in the temporary directory when the current one cannot be written to;
                                      an existing file of that name is not overwritten, a random suffix is added instead.

AWS Storage Flags:
For S3, the storage bucket name must be set with the --s3-bucket-name flag.
--directory path will only contain the folder name.
--s3-endpoint-override is used for MinIO storage instead of AWS.
With a Secret Agent configured, the values of these flags can be fetched from it:
--s3-bucket-name, --s3-region, --s3-profile, --s3-endpoint-override, --s3-access-key-id,
--s3-secret-access-key.
      --s3-bucket-name string         Existing S3 bucket name
      --s3-region string              The S3 region that the bucket(s) exist in.
      --s3-profile string             The S3 profile to use for credentials.
      --s3-access-key-id string       S3 access key ID. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-secret-access-key string   S3 secret access key. If not set, profile auth info will be used.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-endpoint-override string   An alternate URL endpoint to send S3 API calls to.
      --s3-retry-max-attempts int     Maximum number of attempts that should be made in case of an error.
                                      Used locally by absctl only, it is not sent to the server. (default 10)
      --s3-retry-max-backoff int      Max backoff duration (in ms) between retried attempts.
                                      The delay increases exponentially with each retry up to the maximum specified by s3-retry-max-backoff.
                                      Used locally by absctl only, it is not sent to the server. (default 90000)
      --s3-max-conns-per-host int     Max connections per host optionally limits the total number of connections per host,
                                      including connections in the dialing, active, and idle states. On limit violation, dials will block.
                                      0 means no limit.
                                      Used locally by absctl only, it is not sent to the server.
      --s3-request-timeout int        Timeout (in ms) specifies a time limit for requests made by this Client.
                                      The timeout includes connection time, any redirects, and reading the response body.
                                      0 means no limit.
                                      Used locally by absctl only, it is not sent to the server. (default 600000)

Secret Agent Flags:
Options pertaining to the Aerospike Secret Agent.
See documentation here: https://aerospike.com/docs/tools/secret-agent.
Every storage section names the flags whose values can be fetched from the
Aerospike Secret Agent.
A 'secrets:' value is an error when no Secret Agent is configured with --sa-address.
To use a secret as an option, use this format: 'secrets:[<resource_name>:]<secret_name>'
Example: absctl snapshot-backup validate --s3-secret-access-key secrets:resource1:s3secret
      --sa-connection-type string   Secret Agent connection type. Supported types: TCP, UNIX. (default "TCP")
      --sa-address string           Secret Agent host for TCP connection or socket file path for UDS connection.
      --sa-port int                 Secret Agent port (only for TCP connection).
      --sa-timeout int              Secret Agent request timeout in milliseconds. It bounds the whole request,
                                    from connecting to receiving the response. (default 10000)
      --sa-ca-file string           Path to ca file for encrypted connections.
      --sa-tls-name string          TLS name (SNI) for encrypted connections.
      --sa-cert-file string         Path to a client certificate file for mutual TLS authentication.
                                    Requires --sa-key-file and --sa-ca-file.
      --sa-key-file string          Path to a client private key file for mutual TLS authentication.
                                    Requires --sa-cert-file and --sa-ca-file.
      --sa-is-base64[=true|false]   Whether Secret Agent responses are Base64 encoded.
```

## abort

Abort a server-integrated backup

Abort a server-integrated backup on the Aerospike cluster and wait
until it stops. With --async the command returns as soon as the
cluster accepts the abort.

### Supported flags
```bash

Usage:
  absctl snapshot-backup abort [flags]

General Flags:
  -Z, --help[=true|false]       Display help information.
  -v, --verbose[=true|false]    Enable more detailed logging.
      --log-level string        Determine log level for --verbose output. Log levels are: debug, info, warn, error. (default "debug")
      --log-json[=true|false]   Set output in JSON format for parsing by external tools.
      --log-file string         Path to log file. If empty, logs will be printed to stderr.
      --config string           Path to YAML configuration file. The file is the single source of truth: no other flags are allowed with --config, except --version, --help.

Aerospike Client Flags:
  -h, --host host[:tls-name][:port][,...]                                                                     The Aerospike host. (default 127.0.0.1)
  -p, --port int                                                                                              The default Aerospike port. (default 3000)
  -U, --user string                                                                                           The Aerospike user for the connection to the Aerospike cluster.
  -P, --password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"               The Aerospike password for the connection to the Aerospike
                                                                                                              cluster.
      --auth INTERNAL,EXTERNAL,PKI                                                                            The authentication mode used by the Aerospike server. INTERNAL
                                                                                                              uses standard user/pass. EXTERNAL uses external methods (like LDAP)
                                                                                                              which are configured on the server. EXTERNAL requires TLS. PKI allows
                                                                                                              TLS authentication and authorization based on a certificate. No
                                                                                                              username needs to be configured. (default INTERNAL)
      --tls-enable[=true|false]                                                                               Enable TLS authentication with Aerospike. If false, other TLS
                                                                                                              options are ignored.
      --tls-name string                                                                                       The server TLS context to use to authenticate the connection to
                                                                                                              Aerospike.
      --tls-cafile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                 The CA used when connecting to Aerospike.
      --tls-capath <cert-path-name>                                                                           A path containing CAs for connecting to Aerospike.
      --tls-certfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                               The certificate file for mutual TLS authentication with
                                                                                                              Aerospike.
      --tls-keyfile env-b64:<cert>,b64:<cert>,<cert-file-name>                                                The key file used for mutual TLS authentication with Aerospike.
      --tls-keyfile-password "env:<env-var>,env-b64:<env-var>,b64:<b64-pass>,file:<pass-file>,<clear-pass>"   The password used to decrypt the key file if encrypted.
      --tls-protocols "[[+][-]all] [[+][-]TLSv1] [[+][-]TLSv1.1] [[+][-]TLSv1.2] [[+][-]TLSv1.3]"             Set the TLS protocol selection criteria. This format is the same
                                                                                                              as Apache's SSLProtocol documented at
                                                                                                              https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol (default +TLSv1.2)
      --services-alternate[=true|false]                                                                       Determines if the client should use "services-alternate" instead
                                                                                                              of "services" in info request during cluster tending.
      --client-timeout int         Initial host connection timeout duration. The timeout when opening a connection
                                   to the server host for the first time. (default 30000)
      --client-idle-timeout int    Idle timeout. Every time a connection is used, its idle
                                   deadline will be extended by this duration. When this deadline is reached,
                                   the connection will be closed and discarded from the connection pool.
                                   The value is limited to 24 hours (86400s).
                                   It's important to set this value to a few seconds less than the server's proto-fd-idle-ms
                                   (default 60000 milliseconds or 1 minute), so the client does not attempt to use a socket
                                   that has already been reaped by the server.
                                   Connection pools are now implemented by a LIFO stack. Connections at the tail of the
                                   stack will always be the least used. These connections are checked for IdleTimeout
                                   on every tend (usually 1 second).

      --client-login-timeout int   Specifies the login operation timeout for external authentication methods such as LDAP. (default 10000)

Backup Flags:
      --backup-id string     Backup id
      --async[=true|false]   Return as soon as the cluster accepts the abort, without
                             waiting for the backup to stop.

Secret Agent Flags:
Options pertaining to the Aerospike Secret Agent.
See documentation here: https://aerospike.com/docs/tools/secret-agent.
The values of these flags can be fetched from the Aerospike Secret Agent:
--host, --port, --user, --password, --tls-name, --tls-cafile, --tls-capath, --tls-certfile,
--tls-keyfile, --tls-keyfile-password, --tls-protocols.
The --tls-* flags among them are used, and their secrets fetched, only with --tls-enable.
A 'secrets:' value is an error when no Secret Agent is configured with --sa-address.
To use a secret as an option, use this format: 'secrets:[<resource_name>:]<secret_name>'
Example: absctl snapshot-backup abort --password secrets:resource1:password
      --sa-connection-type string   Secret Agent connection type. Supported types: TCP, UNIX. (default "TCP")
      --sa-address string           Secret Agent host for TCP connection or socket file path for UDS connection.
      --sa-port int                 Secret Agent port (only for TCP connection).
      --sa-timeout int              Secret Agent request timeout in milliseconds. It bounds the whole request,
                                    from connecting to receiving the response. (default 10000)
      --sa-ca-file string           Path to ca file for encrypted connections.
      --sa-tls-name string          TLS name (SNI) for encrypted connections.
      --sa-cert-file string         Path to a client certificate file for mutual TLS authentication.
                                    Requires --sa-key-file and --sa-ca-file.
      --sa-key-file string          Path to a client private key file for mutual TLS authentication.
                                    Requires --sa-cert-file and --sa-ca-file.
      --sa-is-base64[=true|false]   Whether Secret Agent responses are Base64 encoded.
```

## Configuration file schema with example values

A single file describes the whole `absctl snapshot-backup` command tree. Pass it to any subcommand with `--config`:
only the section named after that subcommand is read, the others are ignored.
The file is the single source of truth: no other flags are allowed with `--config`, except `--version`, `--help`.

```bash
absctl snapshot-backup start --config cfg.yaml
```

```yaml
app:
  # Enable more detailed logging.
  verbose: false
  # Determine log level for verbose output. Log levels are: debug, info, warn, error.
  log-level: debug
  # Set output in JSON format for parsing by external tools.
  log-json: false
  # Path to log file. If empty, logs will be printed to stderr.
  log-file: ""
cluster:
  seeds:
    - host: 127.0.0.1
      tls-name: ""
      port: 3000
  # The Aerospike user for the connection to the Aerospike cluster.
  user: db_user
  # The Aerospike password for the connection to the Aerospike
  # cluster.
  password: db_password
  # The authentication mode used by the Aerospike server. INTERNAL
  # uses standard user/pass. EXTERNAL uses external methods (like LDAP)
  # which are configured on the server. EXTERNAL requires TLS. PKI allows
  # TLS authentication and authorization based on a certificate. No
  # username needs to be configured.
  auth: INTERNAL
  # Initial host connection timeout duration. The timeout when opening a connection
  # to the server host for the first time.
  client-timeout: 30000
  # Idle timeout. Every time a connection is used, its idle
  # deadline will be extended by this duration. When this deadline is reached,
  # the connection will be closed and discarded from the connection pool.
  # The value is limited to 24 hours (86400s).
  # It's important to set this value to a few seconds less than the server's proto-fd-idle-ms
  # (default 60000 milliseconds or 1 minute), so the client does not attempt to use a socket
  # that has already been reaped by the server.
  # Connection pools are now implemented by a LIFO stack. Connections at the tail of the
  # stack will always be the least used. These connections are checked for IdleTimeout
  # on every tend (usually 1 second).
  client-idle-timeout: 60000
  # Specifies the login operation timeout for external authentication methods such as LDAP.
  client-login-timeout: 10000
  # Determines if the client should use "services-alternate" instead
  # of "services" in info request during cluster tending.
  services-alternate: false
  tls:
    # Enable TLS authentication with Aerospike. If false, other TLS
    # options are ignored.
    enable: true
    # Set the TLS protocol selection criteria. This format is the same
    # as Apache's SSLProtocol documented at
    # https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol
    protocols: +TLSv1.2 +TLSv1.3
    # The CA used when connecting to Aerospike.
    cafile: ""
    # A path containing CAs for connecting to Aerospike.
    capath: ""
    # The certificate file for mutual TLS authentication with
    # Aerospike.
    certfile: ""
    # The key file used for mutual TLS authentication with Aerospike.
    keyfile: ""
    # The password used to decrypt the key file if encrypted.
    keyfile-password: ""
backup:
  # The namespace to be backed up.
  namespace: source-ns1
  # Key prefix in the bucket to write the backup under.
  path: ""
  # <YYYY-MM-DD_HH:MM:SS>
  # Perform an incremental backup; only include records
  # that changed after the given date and time. The system's
  # local timezone applies. If only HH:MM:SS is specified, then
  # today's date is assumed as the date. If only YYYY-MM-DD is
  # specified, then 00:00:00 (midnight) is assumed as the time.
  # Must be after 2010-01-01 and not in the future.
  modified-after: ""
  # <YYYY-MM-DD_HH:MM:SS>
  # Only include records that last changed before the given
  # date and time. May be combined with modified-after to specify a range.
  # Must be after 2010-01-01.
  modified-before: ""
  # The set(s) to be backed up. Accepts comma-separated values with no spaces: 'set1,set2,set3'
  # If empty, include all sets.
  set-list:
    - set1
    - set2
  # Only include the given bins in the backup.
  # Accepts comma-separated values with no spaces: 'bin1,bin2,bin3'
  # If empty include all bins.
  bin-list: []
  # Base64 encoded filter expression. Only live records are filtered,
  # tombstones are always backed up.
  filter-exp: ""
  # Exclude indexes from the backup.
  no-indexes: false
  # Exclude user-defined functions from the backup.
  no-udfs: false
  # Do not upload the config file of each node with the backup.
  no-config: false
  # Backup policy: strict, best-effort or fuzzy. strict aborts the backup
  # on any failure. best-effort commits the backup as fuzzy instead of
  # aborting it on a failure after the base scan is durable cluster-wide.
  # fuzzy runs the base scan only, without the change stream.
  # The value is case-insensitive. If empty, the server default is used.
  policy: ""
  # Return as soon as the cluster accepts the backup, without
  # following its progress. Use the progress command to follow
  # the backup later.
  async: false
  # Limit the records per second of each scan on each node.
  # A non-zero value must be at least 5 x parallel-readers, or 20 when
  # parallel-readers is 0 and the server uses its default of 4 threads.
  # If 0, the server default is used, which is no limit.
  records-per-second: 0
  # Number of scan threads per node, from 1 to 128.
  # If 0, the server default is used.
  parallel-readers: 0
  # Number of upload threads per node, from 1 to 128.
  # If 0, the server default is used.
  parallel-upload-threads: 0
list:
  # Path to list backups from.
  path: backup_dir
validate:
  # Backup id
  backup-id: backup-id-1
  # Key prefix in the bucket the backup was written under.
  # Must match the path the backup was started with.
  path: ""
  # Number of segments for random validation. 0 means validate all segments.
  sample-size: 10000
  # Parse every checked segment record by record and count the records it holds.
  # Without it, segments are checked against the size and checksum their manifest records,
  # and records are counted from the manifests only. Parsing costs more CPU and memory.
  parse-segments: false
  # Regular file to write the issues found by validation to, one JSON object per line.
  # The file is created only when an issue is found, and overwritten if it exists.
  # A run that finds no issue leaves an existing file untouched, so check the
  # report rather than whether the file exists.
  # Default: <backup-id>-validation-<UTC timestamp>.jsonl in the current directory,
  # or in the temporary directory when the current one cannot be written to;
  # an existing file of that name is not overwritten, a random suffix is added instead.
  issues-file: ""
progress:
  # Backup id
  backup-id: backup-id-1
  # Key prefix in the bucket the backup was written under.
  # Must match the path the backup was started with.
  path: ""
  # Watch the progress of the backup.
  watch: false
abort:
  # Backup id
  backup-id: ""
  # Return as soon as the cluster accepts the abort, without
  # waiting for the backup to stop.
  async: false
secret-agent:
  # Secret Agent connection type. Supported types: TCP, UNIX.
  connection-type: TCP
  # Secret Agent host for TCP connection or socket file path for UDS connection.
  address: ""
  # Secret Agent port (only for TCP connection).
  port: 0
  # Secret Agent request timeout in milliseconds. It bounds the whole request,
  # from connecting to receiving the response.
  timeout: 10000
  # Path to ca file for encrypted connections.
  ca-file: ""
  # Path to a client certificate file for mutual TLS authentication.
  # Requires sa-key-file and sa-ca-file.
  cert-file: ""
  # Path to a client private key file for mutual TLS authentication.
  # Requires sa-cert-file and sa-ca-file.
  key-file: ""
  # TLS name (SNI) for encrypted connections.
  tls-name: ""
  # Whether Secret Agent responses are Base64 encoded.
  is-base64: false
aws:
  s3:
    # Existing S3 bucket name
    bucket-name: backup-bucket
    # The S3 region that the bucket(s) exist in. Required.
    region: us-east-1
    # The S3 profile to use for credentials.
    profile: ""
    # An alternate URL endpoint to send S3 API calls to.
    # An http:// or https:// URL with a host, the scheme in lower case.
    endpoint-override: ""
    # S3 access key ID. If not set, profile auth info will be used.
    # Used locally by absctl only, it is not sent to the server.
    access-key-id: ""
    # S3 secret access key. If not set, profile auth info will be used.
    # Used locally by absctl only, it is not sent to the server.
    secret-access-key: ""
    # Maximum number of attempts that should be made in case of an error.
    # Used locally by absctl only, it is not sent to the server.
    retry-max-attempts: 10
    # Max backoff duration (in ms) between retried attempts.
    # The delay increases exponentially with each retry up to the maximum specified by s3-retry-max-backoff.
    # Used locally by absctl only, it is not sent to the server.
    retry-max-backoff: 90000
    # Max connections per host optionally limits the total number of connections per host,
    # including connections in the dialing, active, and idle states. On limit violation, dials will block.
    # 0 means no limit.
    # Used locally by absctl only, it is not sent to the server.
    max-conns-per-host: 0
    # Timeout (in ms) specifies a time limit for requests made by this Client.
    # The timeout includes connection time, any redirects, and reading the response body.
    # 0 means no limit.
    # Used locally by absctl only, it is not sent to the server.
    request-timeout: 600000
    # Target throughput of the S3 client per node, in gigabits per second
    # (Gbit/s), from 1 to 400. If 0, the server default is used.
    throughput: 0
```
