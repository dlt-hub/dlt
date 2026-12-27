---
title: Paymos
description: dlt verified source for Paymos Merchant API
keywords: [paymos api, paymos verified source, verified source, paymos, crypto payments, stablecoins]
---
# Paymos

import Header from './_source-info-header.md';

<Header/>

[Paymos](https://paymos.io) is a custodial crypto payment processor for stablecoins (`USDT`, `USDC`,
`USD1`, `DAI`) and tokenized gold (`XAUT`) across 13 deposit networks and 11 withdrawal networks.

Resources that can be loaded using this verified source are:

| Name                     | Description                                                                        |
| ------------------------ | ---------------------------------------------------------------------------------- |
| invoices                 | Retrieves merchant invoices via `GET /v1/invoices` (`merge` on `id`)               |
| payment_channels         | Retrieves customer Payment Channels via `GET /v1/payment-channels` (`merge` on `id`) |
| payment_channel_deposits | Incrementally loads confirmed Payment Channel deposits using Paymos's 24h cursor   |
| balances                 | Opt-in snapshot of unified per-asset balances via `GET /v1/balances` (`rk_*` key)  |

## Setup guide

### Grab credentials

Create a Paymos account at [paymos.io](https://paymos.io) and generate a **Payment API key**
(`pk_live_*` or `pk_test_*`) and **API secret** (`sk_live_*` or `sk_test_*`) in your Merchant
Dashboard. Both Sandbox and Production use the single canonical origin `https://api.paymos.io`.
Optionally generate a **Payout API key** (`rk_live_*` or `rk_test_*`) if you want to load the
opt-in `balances` resource.

See the [Paymos Server SDKs documentation](https://paymos.io/docs/server-sdks) for authentication
and HMAC-SHA256 signing details.

### Initialize the verified source

```cli
dlt init paymos duckdb
```

### Add credentials

Add your credentials to `.dlt/secrets.toml`:

```toml
[sources.paymos]
api_key = "pk_test_..."
api_secret = "sk_test_..."
project_id = "prj_..."
```

### Run the pipeline

```cli
python paymos_pipeline.py
```

For standalone PyPI installation (`pip install dlt-paymos`) and webhook verification utilities, see
the [Paymos-labs/dlt-paymos](https://github.com/Paymos-labs/dlt-paymos) repository.
