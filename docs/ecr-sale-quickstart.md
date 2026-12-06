# ECR sale quickstart

Use the HTTPS base URL for your assigned BridgePay API Gateway environment. To try the examples, use an authorized sandbox with a provisioned ECR login and sandbox merchant, store, and terminal IDs. The credentials, IDs, and responses below are illustrative.

**A valid ECR bearer token is required to submit a sale and look up its status.** Get the token before calling `POST /payments/pay` or `GET /payments/{payment_id}`.

## 1. Get an access token

Exchange the register's ECR ID and password at `POST /auth/token`. This request uses the register credentials in the JSON body.

```http
POST /auth/token
Content-Type: application/json
```

```json
{
  "username": "<ecr-id>",
  "password": "<ecr-password>"
}
```

A successful request returns HTTP 200 with `Cache-Control: no-store`.

```json
{
  "access_token": "<access-token>",
  "token_type": "Bearer",
  "expires_in": 900
}
```

Keep the password and token out of logs. Send `Authorization: Bearer <access-token>` on each sale submission and status lookup. A missing, invalid, or expired token returns HTTP 401. Obtain a fresh token when it expires.

## 2. Submit the sale

Assign an ECR reference and an idempotency key to the logical sale. Save both with your local record before sending the request. Use a positive integer number of USD cents for `amount`. This example requests $12.34. Include `invoice_id` for compatibility with the Gateway contract.

```http
POST /payments/pay
Authorization: Bearer <access-token>
Content-Type: application/json
```

```json
{
  "merchant_id": "sandbox-merchant",
  "store_id": "sandbox-store",
  "terminal_id": "sandbox-terminal",
  "ecr_reference_number": "ECR-SALE-1042",
  "invoice_id": "INV-1042",
  "amount": 1234,
  "idempotency_key": "sandbox-sale-1042"
}
```

The ECR reference must be 1–32 characters and the idempotency key must be 8–128 characters. Use a fresh reference and key for each new sale. The API matches repeated submissions by merchant and idempotency key, so keep the request body unchanged if your integration's recovery procedure calls for replaying the same sale.

HTTP 200 returns the payment ID and an initial status.

```json
{
  "payment_id": "89e15070-36e3-4cf5-a38e-68eba8ba5581",
  "status": "IN_PROGRESS"
}
```

Save `payment_id` with your local record. The sale handler returns `IN_PROGRESS` even when it returns the ID of an existing payment. Use the lookup endpoint to learn the current outcome.

## 3. Look up the outcome

Use the returned ID and a valid token. While the response reports `IN_PROGRESS`, keep the sale pending and poll according to your integration's timeout and polling policy.

```http
GET /payments/89e15070-36e3-4cf5-a38e-68eba8ba5581
Authorization: Bearer <access-token>
```

Example excerpt from an HTTP 200 response after approval.

```json
{
  "status": "APPROVED",
  "amount": {
    "amount": 1234,
    "currency": "USD",
    "debitCredit": "CREDIT"
  }
}
```

Use `APPROVED` as the checkout approval signal. `DECLINED`, `FAILED`, and `CANCELED` are distinct outcomes. The checked-in worker reports unsuccessful sale results as `FAILED`, so the API status list alone does not establish how a particular terminal decline will appear. A later lookup can reflect settlement or follow-up operations. Preserve the reported status and reconcile unexpected states with the terminal or processor record.

## Errors and uncertain outcomes

| Result | What to do |
| --- | --- |
| Token request returns 401 | Check the ECR ID, password, and register provisioning. |
| Token request returns 422 or 503 | For 422, check the request body. For 503, treat authentication as temporarily unavailable. |
| Sale or lookup returns 401 | Check the bearer header and token expiry. Obtain a fresh token before retrying the lookup. |
| Sale returns 422 | Check required fields, amount, reference length, and idempotency key length against the request example. |
| Sale returns 409 for a duplicate ECR reference | Check your local sale record and look up its existing payment ID if available. Reconcile the original sale before issuing a new one. |
| Lookup returns 404 | Check the environment and payment ID. Reconcile the sale if the ID remains unresolved. |
| Sale or lookup times out, returns 5xx, or stays pending beyond your timeout | Keep the outcome unknown. If you have a payment ID, look up the same payment. Otherwise retain the original reference and key and reconcile using your terminal or support process before starting another sale. |

The application records the payment and claims dispatch before publishing the terminal command. A lost response or dispatch failure can leave the sale outcome unclear. Reusing the original idempotency key can return the existing payment ID. It does not guarantee a failed publish is sent again or establish what happened at the terminal.

## Verification scope

The examples follow the checked-in API contract and handler models. The implementation expects whole cents although the Gateway schema declares `amount` as a number. The request includes `invoice_id` because the Gateway schema requires it while the application accepts its omission. The Gateway spec lists lookup response codes and the application model defines the response body.

Token issuance and authenticated route handling are covered by local tests with mocked dependencies. Live Gateway behavior and end-to-end sale approval, decline, timeout, and recovery through the PAX terminal still need sandbox verification. If the status stays `IN_PROGRESS` beyond your timeout, follow the uncertain-outcome guidance above before retrying the sale.

## More payment operations

See the [ECR payment recipes](ecr-payment-recipes.md) for gifts, voids, and returns.
