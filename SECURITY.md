# Security

Use GitHub's **Report a vulnerability** entry in this repository's Security
tab when private reporting is enabled. Include a minimal reproduction,
affected version and expected impact. If that entry is unavailable, open an
issue requesting a private reporting channel without disclosing the exploit.
Do not include production credentials, customer data or access tokens.

Applications must authenticate actors and tenant identities before calling
this library. A nil authorizer delegates authorization to the application.
All bindings and command constructors belong to trusted startup code; expose
only selected commands in HTTP handlers. Model state validation is not access
control. See [the guarantees](docs/guarantees.md) before extending an adapter.
