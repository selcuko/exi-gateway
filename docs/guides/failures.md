# Failures, idempotency, and retries

Two failed calls can look similar in a log and require opposite responses. A
bad request should be corrected. A read can often be repeated after reconnect.
A mutation the venue may have received must be resolved from venue facts before
another order is sent.

## First decide which layer failed

| Layer | Example | What to do |
| --- | --- | --- |
| Contract boundary | gRPC `INVALID_ARGUMENT` for an invalid request | Correct the request; do not retry unchanged. |
| Transport | unavailable channel, deadline, cancellation | Reconnect and read `GetIdentity` again; operation retry depends on the mutation identity and the prior outcome. |
| Typed Problem | a scope this EXI does not serve, catalog failure | Follow its category and retry disposition. A not-declared refusal is terminal: fix the consumer's configuration rather than retry. Do not substitute another authority. |
| Typed `OperationFailure` | terminal, retryable, throttled, authentication, not found | Handle the active variant and preserve any retry timing. |
| Possibly-sent mutation | transport failed after request bytes may have left | Read the order facts before sending anything else; never duplicate the economic intent. |
| Contained authenticated origin | EXI returns problem `7328` with origin, incident ID, and next probe | Stop caller fan-out; let one EXI-owned read-only probe test recovery. |
| Invalid server response | gRPC `INTERNAL` after response validation fails | Preserve the record and stop trusting that response. |

A successful gRPC status means a valid response envelope arrived. The active
variant inside that envelope may still be a failure.

## A practical retry decision

```text
Did a valid typed result arrive?
    no  → reconnect and compare the version from GetIdentity
          if a mutation may have crossed the boundary, read the order facts
    yes → success? keep it
        → terminal / unsupported / authentication? stop and report it
        → throttled / retryable? follow retry evidence and reuse the identity
```

Read-only calls may be repeated after transport recovery when their read
context is still valid. A mutation retry reuses the original `MutationIdentity`
and the same request.

For authenticated venue REST, transmission phase decides what the failure
proves:

- a proved-not-sent request changes no order fact and must be replanned from
  current authority;
- after a lost reply, EXI reads the same venue identity when reachable and
  returns the venue order or explicit absence with its observation time;
- EXI stores no requested-order row and does not turn absence into a rejected
  order. The consumer decides what that observation means for its own intent,
  acceptance evidence and unsettled executions;
- if EXI restarts before answering, the consumer retains its intent and reads
  the venue identity after reconnecting;
- a second order is not a repair for a lost reply.

A later pre-write failure cannot weaken an earlier ambiguous attempt. The origin
circuit is process-local availability state, not order truth, and neither can be
inferred from the other.

## What idempotency does—and does not—mean

`MutationIdentity` is correlation, not durable state. It ties a request to the
order or movement it creates until a venue reference exists.

- same identity, same request: a retry of that intent;
- same identity, different request: a different intent that the consumer must
  not disguise as a retry;
- a new identity while an earlier request may have reached the venue: a possible
  duplicate order.

Keep the client and exchange order IDs, the venue order and fill facts, and the
source build identity with the workflow that created the mutation.

## Deadlines do not prove non-application

The generated Python client currently uses a 60-second unary deadline. Server
streams continue until the caller cancels or closes the channel.

A deadline on a credentialed command says the client stopped waiting. It does
not prove the venue did nothing.

After reconnecting to another EXI process, read `GetIdentity` again. Contract compatibility
belongs to the server identity and channel that returned it.

Shared problem and failure shapes are described in
[Wire format](../contract/wire-format.md#problems-and-operation-failures).
