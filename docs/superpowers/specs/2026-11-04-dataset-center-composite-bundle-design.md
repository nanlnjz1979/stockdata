# Dataset Center Composite Bundle Design

**Date:** 2026-11-04

**Status:** Awaiting user review

## Goal

Add two coordinated capabilities to the stockdata and Helix dataset centers:

1. Show detailed descriptions for every published dataset and add a first-class
   "all datasets" composite entry in the stockdata dataset center.
2. Publish a real, immutable `cn-all-in-one` dataset that Helix can register and
   use for backtests by resolving its referenced component datasets before
   creating the existing QWeSDK RunSpec.

The composite must be a versioned bundle of references, not a physical copy of
ClickHouse tables. A single v2 daily Manifest cannot represent both the A-share
and ETF primary market datasets because `components.daily` has one market and one
set of `none/qfq/hfq` tables. It also cannot mix executable daily capability with
catalog-only auxiliary capability. The bundle contract is therefore a new,
explicit artifact type rather than an overload of v2 Manifest fields.

## Current Constraints

- stockdata automatically publishes six independent datasets:
  `cn-stock-daily`, `cn-etf-daily`, `cn-stock-dimensions`, `cn-sw-industry`,
  `cn-index-daily`, and `cn-stock-financials`.
- `cn-stock-daily` and `cn-etf-daily` are executable daily datasets.
- The other four are catalog-only auxiliary datasets.
- Helix requires `backtestDailyExecution` and `catalogOnly` to be opposite values
  for a v2 Manifest.
- Helix currently resolves auxiliary roles through a static mapping from role to
  one of the four auxiliary dataset IDs.
- QWeSDK already accepts a RunSpec containing one primary daily dataset plus a
  frozen `auxiliaryComponents` array.
- Versions are immutable. A changed component set always requires a new bundle
  version.
- Existing dirty worktree changes in stockdata, Helix, and QWeSDK must be
  preserved.

## Approaches Considered

### 1. UI-only combined export

Add a row that combines the six existing registration packages and call that the
"all datasets" dataset.

This is useful as a shortcut but does not satisfy the requirement for a real
Helix-registerable dataset. Rejected as incomplete.

### 2. One flattened executable v2 Manifest

Create a seventh v2 Manifest containing stock and ETF daily mappings plus all
auxiliary tables.

This conflicts with the established v2 capability split, gives `market` an
ambiguous meaning, requires changing QWeSDK execution semantics, and would make
the execution projection much larger. Rejected.

### 3. Versioned dataset bundle

Create `cn-all-in-one` as a `dataset_bundle` artifact whose immutable `v1`
contract references the six component dataset versions. Helix validates and
expands the bundle into one primary dataset plus required auxiliary datasets
before building the existing RunSpec.

This keeps QWeSDK unchanged, preserves the v2 Manifest contract, supports both
A-share and ETF backtests, and gives users one stable dataset entry. This is the
selected approach.

## Dataset Description Model

Extend the stockdata catalog metadata for each dataset with a structured
`details` object. The API remains backward compatible by adding fields rather
than renaming existing ones.

```json
{
  "dataset_id": "cn-stock-daily",
  "label": "A股日线",
  "description": "A 股全市场日线行情与复权执行映射",
  "kind": "component",
  "capability": "backtest_executable",
  "details": {
    "purpose": "提供 A 股策略回测所需的主行情面板。",
    "contents": ["stock_daily", "fq_factor", "stock_daily_v", "..."],
    "updateCadence": "交易日更新；每日 07:00 自动发布",
    "coverageRule": "覆盖结束取最新完整且证券数量未明显缺失的交易日。",
    "adjustmentModes": ["none", "qfq", "hfq"],
    "pointInTime": {
      "financials": false,
      "indexConstituents": false
    },
    "helixUsage": "作为 A 股主数据集，或由 cn-all-in-one 展开后使用。",
    "limitations": ["不能单独表示 ETF 行情。"]
  }
}
```

The dataset detail drawer renders the description model independently of publish
progress. A failed publication must show both the detailed dataset explanation
and the classified error, instead of replacing the explanation with error text.

The six dataset descriptions must cover:

- purpose;
- included tables and source domains;
- update cadence;
- coverage semantics;
- adjustment modes;
- Point-in-Time capabilities;
- Helix roles and whether the dataset is executable or auxiliary-only;
- material limitations.

## Composite UI

The overview table renders `cn-all-in-one` as the first row, visually marked as a
composite dataset. The six physical datasets remain below it as component rows.

The composite row displays:

- component count;
- effective common coverage;
- whether every component has an active immutable version;
- composite publication status;
- a detail action;
- a "copy Helix bundle registration package" action.

The composite drawer lists each component with:

- display name and ID;
- active version and manifest hash prefix;
- capability and Helix role;
- component coverage;
- quality status;
- whether it will be used as a primary or auxiliary dataset during expansion.

The UI must state that `cn-all-in-one` is a bundle. It must not imply that all
six datasets are physically copied into one ClickHouse table.

## Bundle Artifact

### Identity

- dataset ID: `cn-all-in-one`
- schema version: `dataset-bundle-v1`
- source type: `dataset_bundle`
- storage mode: `bundle`
- release version: `YYYY-MM-DD-bN`

The release version uses the current Shanghai date and a bundle revision suffix.
If an existing bundle has exactly the same component references, it is reused.
If the date has bundles with different component references, the next `bN`
revision is created.

### Shape

```json
{
  "sourceType": "dataset_bundle",
  "schemaVersion": "dataset-bundle-v1",
  "datasetId": "cn-all-in-one",
  "releaseVersion": "2026-11-04-b1",
  "generatedAt": "2026-11-04T20:15:00+08:00",
  "coverage": {
    "start": "2016-10-31",
    "end": "2026-09-30"
  },
  "qualityStatus": "ready",
  "marketSelection": {
    "CN_A_SHARE": "cn-stock-daily",
    "CN_A_ETF": "cn-etf-daily"
  },
  "members": [
    {
      "datasetId": "cn-stock-daily",
      "version": "2026-11-04",
      "manifestHash": "sha256:...",
      "role": "primaryStockDaily",
      "required": true,
      "market": "CN_A_SHARE",
      "coverage": {
        "start": "2010-01-01",
        "end": "2026-11-04"
      },
      "qualityStatus": "ready",
      "storageMode": "current_view"
    }
  ],
  "bundleHash": "sha256:..."
}
```

`bundleHash` uses the same canonical JSON SHA-256 rules as `manifestHash`, with
the `bundleHash` field excluded from the hashed content.

### Required Members and Roles

The bundle must contain exactly one member for each required dataset:

| Dataset | Bundle role |
|---|---|
| `cn-stock-daily` | `primaryStockDaily` |
| `cn-etf-daily` | `primaryEtfDaily` |
| `cn-stock-dimensions` | `dimensions` |
| `cn-sw-industry` | `industry` |
| `cn-index-daily` | `indexDaily` |
| `cn-stock-financials` | `financials` |

Unknown, duplicate, or missing dataset IDs invalidate the bundle.

### Coverage

The bundle common coverage is:

- `start = max(member.coverage.start)`;
- `end = min(member.coverage.end)`.

The effective end may be materially earlier than the daily market dataset, for
example when financial data ends at the latest report period. The UI must display
the computed common end and explain which component limits it.

The bundle must never advertise the union or the primary dataset's end date.

### Quality

All member versions must exist, have a non-blocked quality status, and have a
readable immutable artifact. The bundle quality is:

- `ready` when all members are `ready`;
- `warning` when all members are publishable but at least one is `warning`;
- publication is refused when any member is missing or `blocked`.

## Stockdata Publication Flow

1. The existing six component datasets publish through the current
   `auto_publish_dataset` path.
2. After the selected component batch finishes, resolve the latest local
   immutable version of each of the six required datasets.
3. If any selected component failed, or any required member version is missing
   or blocked, skip composite publication and record a classified composite
   error.
4. Build the bundle from immutable member references and its computed common
   coverage.
5. Reuse an existing bundle when the six member `(id, version, manifestHash)`
   tuples are identical.
6. Otherwise persist a new immutable `cn-all-in-one` artifact and register it
   with Helix through the existing administrator sync flow.
7. The publish progress reporter includes `cn-all-in-one` as a seventh logical
   dataset with stages: coverage, version, quality, bundle, Helix sync, result.
   The existing six stage names remain unchanged for compatibility.

Component publication concurrency remains unchanged. Bundle generation is
sequential after component resolution because it depends on all six results.

## Stockdata Persistence

The existing `dataset_manifest_versions` table remains the source of version
records because its fields are generic enough for dataset ID, version, artifact
hash, coverage, quality, storage mode, JSON, path, and published time.

Add a separate bundle verifier and reader:

- `verify_dataset_bundle(bundle)`;
- `read_published_bundle(record)`;
- `publish_dataset_bundle(conn, bundle)`.

Bundle files use:

```text
datasets/cn-all-in-one/releases/{version}/bundle.json
```

The version table stores the bundle JSON in `manifest_json` for the existing API
contract, but the JSON itself remains unambiguously identified by
`sourceType=dataset_bundle` and `schemaVersion=dataset-bundle-v1`.

## Helix Registration

Helix adds `dataset_bundle` as an allowed source type and `bundle` as an allowed
storage mode. A new Flyway migration extends the existing constraints without
modifying any prior migration.

`AdminDatasetService.register` branches by source type:

- `clickhouse` keeps the current v1/v2 Manifest validation;
- `dataset_bundle` uses `DatasetBundleValidator`;
- any other source type is rejected.

The bundle validator checks:

- request and bundle ID/version/hash alignment;
- schema and storage mode;
- coverage alignment and computed common coverage;
- exact required member set;
- member IDs, versions, hashes, roles, markets, and quality status;
- primary market selection;
- bundle hash;
- no duplicate or unknown members.

The existing request field `manifestHash` carries the bundle hash for API
compatibility. The response still exposes `schemaVersion=dataset-bundle-v1`.
The bundle registration request uses `adjustmentMode=hfq` as the catalog default,
because both executable members declare `none`, `qfq`, and `hfq`. A backtest
still selects its actual mode against the resolved primary member.

## Helix Backtest Resolution

When a user selects `cn-all-in-one`, admission proceeds in this order:

1. Load the bundle version from the catalog and verify its bundle hash and
   lifecycle/quality status.
2. Load every referenced member version from `dataset_versions`; every member
   must be `ready`, non-blocked, and have the referenced hash.
3. Infer the requested market from explicit symbols and statically declared
   strategy stock pools.
4. Choose the primary member:
   - `CN_A_ETF` when the pool is exclusively ETF;
   - `CN_A_SHARE` otherwise;
   - mixed stock/ETF pools remain invalid.
5. Validate the selected primary member's date range, adjustment modes,
   storage mappings, quality, and market compatibility.
6. Resolve required auxiliary roles against the bundle's frozen member versions,
   not the latest catalog versions.
7. Authorize the bundle and every actually used member.
8. Build the normal RunSpec using the resolved primary dataset and frozen
   `auxiliaryComponents`.

The dataset snapshot stores both:

```json
{
  "selectedBundle": {
    "id": "cn-all-in-one",
    "version": "2026-11-04-b1",
    "bundleHash": "sha256:..."
  },
  "dataset": {
    "id": "cn-stock-daily",
    "version": "2026-11-04",
    "manifestHash": "sha256:..."
  }
}
```

`sourceRef` and the QWeSDK RunSpec continue to point at the resolved primary
dataset. `selectedBundle` exists only in the Helix audit snapshot. This avoids a
cross-repository QWeSDK protocol change.

Non-bundle primary datasets keep their current behavior. The existing static
auxiliary role mapping remains for those datasets.

## Authorization and Isolation

- The bundle must be authorized before use.
- Each member used by the run must also have an active authorization.
- Possessing access to the bundle does not bypass member-level authorization.
- A bundle cannot reference itself or another bundle in the initial contract.
- Bundle members must point to leaf `clickhouse` datasets.
- A withdrawn or blocked member invalidates new runs.
- Historical RunSpecs and audit snapshots are not rewritten when a member is
  later withdrawn.

## Error Handling

User-facing errors must distinguish:

- `BUNDLE_MEMBER_MISSING`;
- `BUNDLE_MEMBER_NOT_READY`;
- `BUNDLE_MEMBER_HASH_MISMATCH`;
- `BUNDLE_COVERAGE_MISMATCH`;
- `BUNDLE_MARKET_AMBIGUOUS`;
- `BUNDLE_UNAUTHORIZED_MEMBER`;
- `BUNDLE_INVALID`.

stockdata publication errors are recorded on the composite progress entry.
Helix registration errors remain classified through the existing
registered/blocked/conflict model.

## API Changes

stockdata:

- `GET /api/datasets/overview` adds the composite catalog entry and structured
  `details` for every dataset.
- `GET /api/datasets/versions/{id}/{version}` returns bundle JSON for
  `cn-all-in-one`.
- `GET /api/datasets/versions/{id}/{version}/registration` returns a Helix
  registration request with bundle fields.

Helix:

- `DatasetAdminRequest.storageMode` accepts `bundle`.
- admin dataset summaries may expose `executionCapability=composite`.
- no change is required to the backtest create request shape; users still submit
  ID, version, hash, and adjustment mode.

Helix OpenAPI and the stockdata data-contract document must be updated in the
same change.

## Testing

### stockdata backend

- structured metadata contains all required detail fields for six components;
- composite coverage equals the minimum member end;
- bundle verification rejects missing, duplicate, unknown, blocked, or
  hash-invalid members;
- identical member tuples reuse a bundle;
- changed members create a new revision;
- failed component batch does not publish a new bundle;
- registration export maps `bundleHash` to Helix `manifestHash`;
- progress includes the composite as the final logical dataset.

### stockdata frontend

- composite row renders before component rows;
- detail drawer shows descriptions and member details;
- bundle registration copy uses the active composite version;
- component registration copy remains unchanged;
- existing light and dark themes remain readable.

### Helix

- admin registration accepts a valid bundle;
- database migration accepts `dataset_bundle` and `bundle`;
- invalid hashes, member sets, coverage, and schema fail registration;
- stock strategy using `cn-all-in-one` resolves `cn-stock-daily`;
- ETF strategy using `cn-all-in-one` resolves `cn-etf-daily`;
- mixed stock/ETF pool is rejected;
- auxiliary roles use bundle-frozen versions rather than latest versions;
- member readiness, quality, and authorization are enforced;
- existing v2 primary and auxiliary dataset tests remain green.

### End-to-end

After implementation:

1. Publish the six component datasets.
2. Verify `cn-all-in-one` is created and its members match the active component
   versions.
3. Copy its Helix registration package and register/publish it.
4. Create one stock backtest and one ETF backtest from the bundle.
5. Inspect both RunSpecs to confirm the primary datasets differ while the bundle
   audit reference is retained.

## Compatibility and Rollback

- Existing v1/v2 Manifest validation is unchanged.
- Existing datasets and RunSpecs continue to use their current paths.
- QWeSDK receives no new fields.
- `cn-all-in-one` is additive.
- If bundle resolution must be rolled back, users can select the existing primary
  dataset directly.
- The Helix migration is append-only.
- A bad bundle version is blocked or withdrawn; existing `ready` versions are
  never overwritten.

## Non-Goals

- Flattening all component tables into one physical ClickHouse table.
- Combining stock and ETF signals into one strategy run.
- Allowing nested bundles.
- Changing QWeSDK's RunSpec schema.
- Changing the meaning of existing v2 Manifest capability fields.
