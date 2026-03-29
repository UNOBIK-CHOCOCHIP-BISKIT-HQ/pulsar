# Schema Risk Report

- Risk score: **46**
- Risk level: **CRITICAL**

## Change Set
- Added fields: coupon_code
- Removed fields: currency
- Type changed: amount
- Required removed: currency
- Required added: status

## Downstream Blast Radius
| Consumer | Criticality | Risk Score | Impacted Fields |
|---|---|---:|---|
| billing-service | high | 20 | amount, currency |
| fraud-detector | high | 11 | amount |
| warehouse-sync | medium | 3 | none |
| analytics-pipeline | low | 5 | amount, currency |
