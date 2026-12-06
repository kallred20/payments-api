# ECR payment recipes

Use the credentials and bearer header from the [ECR sale quickstart](ecr-sale-quickstart.md#1-get-an-access-token). Send each request as JSON with `Content-Type: application/json` to your assigned sandbox Gateway. The values and responses below are illustrative.

## Gift card operations

Send `POST /payments/gift`. This example redeems $5.00 from a gift card at the configured terminal.

```json
{
  "merchant_id": "sandbox-merchant",
  "store_id": "sandbox-store",
  "terminal_id": "sandbox-terminal",
  "ecr_reference_number": "ECR-GIFT-1043",
  "type": "redeem",
  "amount": 500,
  "invoice_id": "INV-1043",
  "clerk_id": "sandbox-clerk",
  "idempotency_key": "sandbox-gift-1043"
}
```

Use the exact capitalization for `type`.

| Type | Amount |
| --- | --- |
| `SALE` | Positive integer cents |
| `ACTIVATE` | Positive integer cents |
| `redeem` | Positive integer cents |
| `inquiry` | Omit `amount` |

An HTTP 200 response includes the payment ID, subtype, and current status. Read the status before deciding what to do next.

```json
{
  "payment_id": "27a3319f-ea46-45a7-9df6-321e60f9f5f0",
  "type": "redeem",
  "operation": "GIFT",
  "status": "IN_PROGRESS"
}
```

Save the returned ID and use `GET /payments/{payment_id}` to check the outcome. The lookup can include `balance_cents` when the worker reports a balance. A matching replay can return the existing payment and its current status. Keep the original body, ECR reference, and key together. For HTTP 409, check whether the key or reference is already associated with an existing payment. For HTTP 422, check the exact subtype and its amount rules.

## Void an approved payment

Send `POST /payments/{payment_id}/void` with the original payment ID. The original payment must be `APPROVED`. The API takes the terminal and original transaction references from that payment.

```json
{
  "reason": "Cashier canceled the sale",
  "idempotency_key": "sandbox-void-1042"
}
```

HTTP 200 can return:

```json
{
  "payment_id": "89e15070-36e3-4cf5-a38e-68eba8ba5581",
  "void_requested": true,
  "status": "APPROVED"
}
```

The response acknowledges the request. The status is the original payment's current state. Confirm the outcome using the reconciliation guidance below.

## Return a settled payment

Send `POST /payments/{payment_id}/return` with the original payment ID. It must be `SETTLED`. Supply a new ECR reference for the return. The API uses the original payment's stored references to identify the transaction at the terminal.

```json
{
  "ecr_reference_number": "ECR-RETURN-1044",
  "reason": "Customer returned the item",
  "idempotency_key": "sandbox-return-1044"
}
```

The request has no amount field for a partial return. HTTP 200 can return:

```json
{
  "payment_id": "89e15070-36e3-4cf5-a38e-68eba8ba5581",
  "return_requested": true,
  "status": "SETTLED"
}
```

The response acknowledges the request. The status is the original payment's current state.

## Reconcile void and return outcomes

HTTP 404 means the API could not find the original payment. HTTP 409 indicates that its current state disallows the operation. If a request times out or returns 5xx, retain the original ID and operation key. Reconcile the terminal or processor record before submitting another request. A recorded request can outlive a failed dispatch, so a matching replay alone cannot confirm terminal execution.

Use `GET /payments/{payment_id}` to inspect the original API record. The checked-in worker does not post a completion event for voids or returns, so the API can still show `APPROVED` or `SETTLED` after the terminal acts. Confirm completion against the terminal or processor record.

The request and response examples were checked against the repository contract and application models. Live Gateway, PAX outcomes, and reconciliation behavior still need sandbox verification.
