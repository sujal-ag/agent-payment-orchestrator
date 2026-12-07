# 3. Record nonce and signed transaction before broadcast

**Status:** accepted

## Context

If the process dies after broadcasting a stablecoin transfer but before saving it, recovery cannot tell
whether the transfer was sent. Signing a fresh transaction to be safe would send the money twice.

## Decision

In one database transaction: allocate the wallet's next nonce under a row lock, sign the transfer offline,
and save the nonce, the signed bytes and the transaction hash on the attempt as `SUBMITTED`. Only then
broadcast. Recovery looks up the receipt by hash. If there is none, it broadcasts the same saved bytes again.
It never signs a new transaction for that attempt.

## Consequences

- A crash at any point leads to the transfer happening once or not at all: a chain executes a given
  (wallet, nonce) pair at most once, and the same bytes always have the same hash (test T6).
- Nonces are handed out in database order, so one wallet's transfers are serialized through one row.
- If the chain permanently rejects a saved transaction, its nonce stays unused and every later transfer from
  that wallet waits behind it. Recovering needs a replacement transaction for that nonce, which is not built.
- Gas price is fixed at signing time. It is twice the current base fee plus a 1 gwei tip, capped at 200 gwei.
  The first version used the node's `eth_gasPrice` suggestion, which includes the tips we had just paid, so
  prices compounded until the wallet could not afford gas. The chaos run found it.
