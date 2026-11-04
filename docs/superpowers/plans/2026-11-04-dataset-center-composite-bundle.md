# Dataset Center Composite Bundle Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add structured dataset descriptions, a first-class all-datasets view, and a real `cn-all-in-one` bundle that stockdata publishes and Helix expands into existing QWeSDK RunSpecs.

**Architecture:** stockdata publishes six leaf datasets unchanged, then creates an immutable `dataset-bundle-v1` artifact referencing their exact versions and hashes. Helix registers the bundle as a new artifact type and resolves it to one primary market dataset plus frozen auxiliary datasets before creating the normal RunSpec. The stockdata UI presents the bundle as the first composite row and shows data-model details in every dataset drawer.

**Tech Stack:** Django 4.2, DRF, ClickHouse driver, vanilla JavaScript, Java 21/Spring Boot/PostgreSQL/Flyway, Jackson, JUnit 5, Mockito, Node test runner.

## Global Constraints

- Preserve all existing dirty worktree changes in stockdata, Helix, and QWeSDK.
- Do not modify QWeSDK RunSpec fields for this feature.
- Do not change the established v1/v2 Manifest semantics.
- `cn-all-in-one` is `sourceType=dataset_bundle`, `schemaVersion=dataset-bundle-v1`, `storageMode=bundle`.
- Bundle members are exactly `cn-stock-daily`, `cn-etf-daily`, `cn-stock-dimensions`, `cn-sw-industry`, `cn-index-daily`, and `cn-stock-financials`.
- Bundle coverage is `start=max(member.start)` and `end=min(member.end)`.
- Bundle and member versions are immutable; never overwrite an existing release or hash.
- Helix must enforce bundle, member lifecycle, member quality, member hash, and member authorization.
- `dataset_versions.manifest_hash` and `DatasetAdminRequest.manifestHash` carry the bundle hash for compatibility.
- Flyway changes are new append-only migrations only.
- Existing API fields remain backward compatible.
- New behavior is implemented test-first and every task ends with its focused tests passing.
- Use `apply_patch` for manual edits; do not overwrite unrelated user changes.

---

### Task 1: Bundle Contract and Canonical Hash

**Files:**

- Modify: `backend/stocks/manifest_hash.py`
- Create: `backend/stocks/dataset_bundle.py`
- Create: `backend/stocks/tests/test_dataset_bundle.py`

**Interfaces:**

- Produces: `sha256_excluding(payload: dict, excluded_field: str) -> str`
- Produces: `REQUIRED_BUNDLE_MEMBERS: dict[str, tuple[str, str]]`
- Produces: `build_dataset_bundle(member_manifests: list[dict], *, generated_at=None) -> dict`
- Produces: `verify_dataset_bundle(bundle: dict) -> None`
- Produces: `dataset_bundle_hash(bundle: dict) -> str`

- [ ] **Step 1: Write failing hash and contract tests**

```python
class DatasetBundleContractTests(unittest.TestCase):
    def test_bundle_coverage_is_common_component_interval(self):
        bundle = build_dataset_bundle([
            member("cn-stock-daily", "2026-11-04", "2026-11-04",
                   "primaryStockDaily", "CN_A_SHARE", "2010-01-01"),
            member("cn-etf-daily", "2026-11-03", "2026-11-03",
                   "primaryEtfDaily", "CN_A_ETF", "2016-10-31"),
            member("cn-stock-dimensions", "2026-11-03", "2026-11-03",
                   "dimensions", None, "2010-01-01"),
            member("cn-sw-industry", "2026-11-03", "2026-11-03",
                   "industry", None, "2010-01-01"),
            member("cn-index-daily", "2026-11-04", "2026-11-04",
                   "indexDaily", None, "2010-01-01"),
            member("cn-stock-financials", "2026-09-30", "2026-09-30",
                   "financials", None, "2010-01-01"),
        ], generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST))
        self.assertEqual(bundle["coverage"], {
            "start": "2016-10-31",
            "end": "2026-09-30",
        })
        self.assertEqual(bundle["bundleHash"], dataset_bundle_hash(bundle))

    def test_bundle_rejects_missing_or_duplicate_members(self):
        with self.assertRaisesRegex(ManifestError, "缺少成员"):
            verify_dataset_bundle(bundle_without("cn-etf-daily"))
        with self.assertRaisesRegex(ManifestError, "重复成员"):
            verify_dataset_bundle(bundle_with_duplicate("cn-stock-daily"))

    def test_bundle_hash_ignores_only_its_own_hash(self):
        payload = {"bundleHash": "old", "nested": {"bundleHash": "keep"}}
        self.assertEqual(
            sha256_excluding(payload, "bundleHash"),
            sha256_excluding({**payload, "bundleHash": "new"}, "bundleHash"),
        )
```

- [ ] **Step 2: Run tests and verify RED**

Run:

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test stocks.tests.test_dataset_bundle -v 2
```

Expected: import error because `dataset_bundle.py` does not exist.

- [ ] **Step 3: Add generic canonical hashing**

```python
def sha256_excluding(payload: Dict[str, Any], excluded_field: str) -> str:
    if not isinstance(payload, dict):
        raise ManifestError("待摘要内容必须是 JSON 对象")
    normalized = {
        key: value for key, value in payload.items()
        if key != excluded_field
    }
    digest = hashlib.sha256(
        canonical_json(normalized).encode("utf-8")
    ).hexdigest()
    return f"sha256:{digest}"


def manifest_sha256(manifest: Dict[str, Any]) -> str:
    return sha256_excluding(manifest, "manifestHash")
```

- [ ] **Step 4: Implement the bundle contract**

```python
BUNDLE_DATASET_ID = "cn-all-in-one"
BUNDLE_SCHEMA_VERSION = "dataset-bundle-v1"
BUNDLE_SOURCE_TYPE = "dataset_bundle"
BUNDLE_STORAGE_MODE = "bundle"

REQUIRED_BUNDLE_MEMBERS = {
    "cn-stock-daily": ("primaryStockDaily", "CN_A_SHARE"),
    "cn-etf-daily": ("primaryEtfDaily", "CN_A_ETF"),
    "cn-stock-dimensions": ("dimensions", None),
    "cn-sw-industry": ("industry", None),
    "cn-index-daily": ("indexDaily", None),
    "cn-stock-financials": ("financials", None),
}


def build_dataset_bundle(member_manifests, *, generated_at=None):
    members = [
        bundle_member_from_manifest(
            manifest,
            role=REQUIRED_BUNDLE_MEMBERS[manifest["datasetId"]][0],
            market=REQUIRED_BUNDLE_MEMBERS[manifest["datasetId"]][1],
        )
        for manifest in member_manifests
    ]
    coverage_start = max(date.fromisoformat(item["coverage"]["start"])
                         for item in members)
    coverage_end = min(date.fromisoformat(item["coverage"]["end"])
                       for item in members)
    quality = bundle_quality(members)
    bundle = {
        "sourceType": BUNDLE_SOURCE_TYPE,
        "schemaVersion": BUNDLE_SCHEMA_VERSION,
        "datasetId": BUNDLE_DATASET_ID,
        "releaseVersion": bundle_release_version(generated_at),
        "generatedAt": _format_generated_at(generated_at),
        "coverage": {
            "start": coverage_start.isoformat(),
            "end": coverage_end.isoformat(),
        },
        "qualityStatus": quality,
        "marketSelection": {
            "CN_A_SHARE": "cn-stock-daily",
            "CN_A_ETF": "cn-etf-daily",
        },
        "members": sorted(members, key=lambda item: item["datasetId"]),
    }
    bundle["bundleHash"] = dataset_bundle_hash(bundle)
    verify_dataset_bundle(bundle)
    return bundle
```

`verify_dataset_bundle` must validate source/schema/ID/version, exact member set,
unique roles, exact market selection, non-blocked quality, common coverage, and
the bundle hash. Use `member_manifest_from_record()` to read leaf Manifest data.

- [ ] **Step 5: Run focused tests**

Run:

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test stocks.tests.test_dataset_bundle -v 2
```

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/manifest_hash.py backend/stocks/dataset_bundle.py \
  backend/stocks/tests/test_dataset_bundle.py
git commit -m "feat: define dataset bundle contract"
```

---

### Task 2: Bundle Persistence, Registration Export, and Helix Sync

**Files:**

- Modify: `backend/stocks/dataset_bundle.py`
- Modify: `backend/stocks/dataset_publish.py`
- Modify: `backend/stocks/dataset_registration.py`
- Modify: `backend/stocks/helix_dataset_client.py`
- Modify: `backend/stocks/tests/test_dataset_publish.py`
- Modify: `backend/stocks/tests/test_dataset_registration.py`
- Modify: `backend/stocks/tests/test_helix_dataset_client.py`

**Interfaces:**

- Produces: `publish_dataset_bundle(conn, bundle, base_dir=None) -> PublishedVersion`
- Produces: `read_published_bundle(record) -> dict`
- Produces: `read_published_artifact(record) -> dict`
- Produces: `published_artifact_hash(record) -> str`
- Registration export maps `bundleHash` to request `manifestHash`.
- Helix sync recognizes `bundleHash` without changing its HTTP contract.

- [ ] **Step 1: Write failing persistence and registration tests**

```python
def test_bundle_is_written_under_bundle_json_and_read_back(self):
    bundle = make_test_bundle()
    record = publish_dataset_bundle(self.conn, bundle, base_dir=self.base)
    self.assertTrue(record.manifest_path.endswith("/bundle.json"))
    self.assertEqual(read_published_bundle(record), bundle)
    self.assertEqual(find_published(self.conn, "cn-all-in-one",
                                    bundle["releaseVersion"]).manifest_hash,
                     bundle["bundleHash"])


def test_registration_export_uses_bundle_hash(self):
    bundle = make_test_bundle()
    request = build_registration_request(bundle)
    self.assertEqual(request["manifestHash"], bundle["bundleHash"])
    self.assertEqual(request["schemaVersion"], "dataset-bundle-v1")
    self.assertEqual(request["storageMode"], "bundle")
    self.assertEqual(request["adjustmentMode"], "hfq")
    self.assertEqual(set(request["componentCoverage"]),
                     set(REQUIRED_BUNDLE_MEMBERS))
```

- [ ] **Step 2: Run tests and verify RED**

Run:

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test \
  stocks.tests.test_dataset_publish \
  stocks.tests.test_dataset_registration \
  stocks.tests.test_helix_dataset_client -v 2
```

Expected: failures for missing `publish_dataset_bundle`, `bundleHash`, and
`dataset-bundle-v1` support.

- [ ] **Step 3: Implement bundle persistence**

Reuse the immutable publication guards from `dataset_publish.py`. Register the
artifact in `dataset_manifest_versions`, use `bundle.json`, verify the file after
writing, and roll back the file if the ClickHouse registration insert fails.

```python
def publish_dataset_bundle(conn, bundle, base_dir=None):
    verify_dataset_bundle(bundle)
    target_dir = manifest_dir(
        base_dir, bundle["datasetId"], bundle["releaseVersion"],
    )
    target_path = os.path.join(target_dir, "bundle.json")
    existing = find_published(
        conn, bundle["datasetId"], bundle["releaseVersion"],
    )
    if existing is not None:
        raise VersionAlreadyPublished("组合数据集版本已发布")
    return _publish_artifact(
        conn, bundle, target_path,
        artifact_hash=bundle["bundleHash"],
        verifier=verify_dataset_bundle,
    )
```

- [ ] **Step 4: Add generic artifact reading**

```python
def published_artifact_hash(record):
    return record.manifest_hash


def read_published_artifact(record):
    if record.storage_mode == "bundle":
        return read_published_bundle(record)
    return read_published_manifest(record)
```

Update API callers to use `read_published_artifact`, while retaining the existing
manifest-specific function for current tests and callers.

- [ ] **Step 5: Extend registration export**

At the top of `build_registration_request`, detect `sourceType == "dataset_bundle"`:

```python
is_bundle = manifest.get("sourceType") == "dataset_bundle"
artifact_hash = (
    manifest.get("bundleHash") if is_bundle
    else manifest.get("manifestHash")
)
component_coverage = {
    member["datasetId"]: member["coverage"]
    for member in manifest["members"]
}
market = "CN_A_SHARE+CN_A_ETF" if is_bundle else manifest.get("market")
adjustment_mode = "hfq" if is_bundle else derived_adjustment_mode
point_in_time = {"financials": True, "indexConstituents": False}
```

Do not duplicate the rest of the request builder. Branch only the fields that
differ.

- [ ] **Step 6: Extend Helix sync identity extraction**

```python
def _artifact_hash(artifact):
    return str(
        artifact.get("bundleHash")
        or artifact.get("manifestHash")
        or ""
    ).strip()


dataset_id = str(manifest.get("datasetId", "")).strip()
version = str(manifest.get("releaseVersion", "")).strip()
manifest_hash = _artifact_hash(manifest)
```

- [ ] **Step 7: Run tests**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test \
  stocks.tests.test_dataset_bundle \
  stocks.tests.test_dataset_publish \
  stocks.tests.test_dataset_registration \
  stocks.tests.test_helix_dataset_client -v 2
```

Expected: PASS.

- [ ] **Step 8: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/dataset_bundle.py backend/stocks/dataset_publish.py \
  backend/stocks/dataset_registration.py backend/stocks/helix_dataset_client.py \
  backend/stocks/tests/test_dataset_publish.py \
  backend/stocks/tests/test_dataset_registration.py \
  backend/stocks/tests/test_helix_dataset_client.py
git commit -m "feat: persist and register dataset bundles"
```

---

### Task 3: Automatic Composite Publication and Catalog Metadata

**Files:**

- Modify: `backend/stocks/dataset_auto_publish.py`
- Modify: `backend/stocks/dataset_publish_progress.py`
- Modify: `backend/stocks/tests/test_dataset_auto_publish.py`
- Modify: `backend/stocks/tests/test_dataset_publish_progress.py`
- Modify: `backend/stocks/tests/test_dataset_manifest_views.py`

**Interfaces:**

- Produces: `COMPOSITE_DATASET_ID = "cn-all-in-one"`
- Produces: `publish_composite_dataset(component_results, progress=None) -> dict`
- `published_dataset_catalog()` returns the composite first, then six components.
- Each catalog item contains `kind`, `capability`, and `details`.
- A publish run includes the composite as the seventh logical progress dataset.

- [ ] **Step 1: Write failing publication and catalog tests**

```python
def test_publish_all_creates_bundle_after_successful_components(self):
    results = auto_publish_all()
    self.assertIn("cn-all-in-one", results)
    bundle = read_published_bundle(
        find_published(self.conn, "cn-all-in-one",
                       results["cn-all-in-one"]["version"])
    )
    self.assertEqual(
        {item["datasetId"] for item in bundle["members"]},
        set(REQUIRED_BUNDLE_MEMBERS),
    )


def test_failed_component_blocks_new_bundle(self):
    results = auto_publish_all(dataset_ids=["cn-stock-daily"])
    self.assertEqual(results["cn-all-in-one"]["status"], "skipped")
    self.assertIn("cn-stock-daily", results["cn-all-in-one"]["reason"])


def test_catalog_starts_with_detailed_composite(self):
    catalog = published_dataset_catalog()
    self.assertEqual(catalog[0]["dataset_id"], "cn-all-in-one")
    self.assertEqual(catalog[0]["kind"], "composite")
    self.assertIn("purpose", catalog[0]["details"])
    self.assertTrue(all("details" in item for item in catalog))
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test \
  stocks.tests.test_dataset_auto_publish \
  stocks.tests.test_dataset_publish_progress \
  stocks.tests.test_dataset_manifest_views -v 2
```

Expected: failures for missing composite publication and metadata.

- [ ] **Step 3: Expand structured catalog metadata**

For each of the six datasets, add a `details` dict containing these exact keys:

```python
{
    "purpose": "...",
    "contents": [...],
    "updateCadence": "...",
    "coverageRule": "...",
    "adjustmentModes": [...],
    "pointInTime": {"financials": False, "indexConstituents": False},
    "helixUsage": "...",
    "limitations": [...],
}
```

Use the existing source comments and `frontend/js/dataset-info.js` as factual
input, but keep the backend catalog authoritative.

- [ ] **Step 4: Add composite catalog metadata**

```python
COMPOSITE_METADATA = {
    "label": "全部数据集",
    "description": "六个数据集版本的不可变组合引用，供 Helix 自动展开",
    "kind": "composite",
    "capability": "backtest_composite",
    "details": {
        "purpose": "用一个入口引用全部行情和辅助数据。",
        "contents": [spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS],
        "updateCadence": "成员发布完成后生成；成员未变化时复用旧组合版本。",
        "coverageRule": "开始取成员最晚开始日，结束取成员最早结束日。",
        "adjustmentModes": ["none", "qfq", "hfq"],
        "pointInTime": {
            "financials": True,
            "indexConstituents": False,
        },
        "helixUsage": "根据策略市场展开为 A 股或 ETF 主数据集。",
        "limitations": ["不会把六份数据物理复制成一张表。"],
    },
}
```

- [ ] **Step 5: Implement composite publication**

Resolve the latest local version for each required member, reject selected
failure classes, compare member tuples with existing bundles, reuse an exact
bundle, otherwise publish a new one and sync it to Helix.

```python
def publish_composite_dataset(component_results, progress=None):
    failed = [
        dataset_id for dataset_id, result in component_results.items()
        if result.get("status") in {"failed", "blocked", "conflict"}
    ]
    if failed:
        return {"status": "skipped",
                "reason": f"组成数据集失败: {sorted(failed)}"}
    manifests = latest_required_member_manifests(conn)
    existing = find_matching_bundle(conn, manifests)
    if existing is not None:
        bundle = read_published_bundle(existing)
        return sync_bundle(existing, bundle, reused=True, progress=progress)
    bundle = build_dataset_bundle(manifests)
    record = publish_dataset_bundle(conn, bundle)
    return sync_bundle(record, bundle, progress=progress)
```

- [ ] **Step 6: Add composite progress**

Append a reporter spec with label `全部数据集` and composite metadata when
`auto_publish_job` initializes progress. Keep component stage names unchanged and
use the existing `manifest` stage message `正在构建并登记组合数据包` for the
bundle artifact. The composite result is the seventh dataset and must not be
added to `AUTO_PUBLISH_DATASETS`.

- [ ] **Step 7: Run tests**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test \
  stocks.tests.test_dataset_bundle \
  stocks.tests.test_dataset_auto_publish \
  stocks.tests.test_dataset_publish_progress \
  stocks.tests.test_dataset_manifest_views -v 2
```

Expected: PASS.

- [ ] **Step 8: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/dataset_auto_publish.py \
  backend/stocks/dataset_publish_progress.py \
  backend/stocks/tests/test_dataset_auto_publish.py \
  backend/stocks/tests/test_dataset_publish_progress.py \
  backend/stocks/tests/test_dataset_manifest_views.py
git commit -m "feat: publish composite dataset automatically"
```

---

### Task 4: Stockdata API Artifact Support

**Files:**

- Modify: `backend/views/dataset_manifest_views.py`
- Modify: `backend/stocks/tests/test_dataset_manifest_views.py`
- Modify: `backend/stocks/urls.py` only if a new route is required

**Interfaces:**

- Version detail returns either `manifest` or `bundle` based on storage mode.
- Registration endpoint returns the correct request for bundle versions.
- Overview includes the composite row and member references.

- [ ] **Step 1: Write failing endpoint tests**

```python
def test_bundle_version_detail_returns_bundle_payload(self):
    record = publish_test_bundle(self.conn)
    response = self.view(self.factory.get("/x"),
                         dataset_id=record.dataset_id, version=record.version)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.data["artifactType"], "dataset_bundle")
    self.assertEqual(response.data["bundle"]["bundleHash"],
                     record.manifest_hash)


def test_bundle_registration_endpoint_returns_bundle_hash(self):
    record = publish_test_bundle(self.conn)
    response = self.view(self.factory.get("/x"),
                         dataset_id=record.dataset_id, version=record.version)
    self.assertEqual(response.data["request"]["manifestHash"],
                     record.manifest_hash)
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test stocks.tests.test_dataset_manifest_views -v 2
```

Expected: detail still calls `read_published_manifest` and fails on bundle JSON.

- [ ] **Step 3: Use generic artifact reading**

```python
artifact = read_published_artifact(record)
artifact_type = (
    "dataset_bundle"
    if artifact.get("sourceType") == "dataset_bundle"
    else "manifest"
)
return Response({
    "success": True,
    "version": record.as_dict(),
    "artifactType": artifact_type,
    "manifest": artifact if artifact_type == "manifest" else None,
    "bundle": artifact if artifact_type == "dataset_bundle" else None,
})
```

- [ ] **Step 4: Run focused tests**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test stocks.tests.test_dataset_manifest_views -v 2
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/views/dataset_manifest_views.py \
  backend/stocks/tests/test_dataset_manifest_views.py
git commit -m "feat: expose dataset bundle artifacts"
```

---

### Task 5: Stockdata Composite UI and Detail Drawers

**Files:**

- Modify: `frontend/js/dataset-center.js`
- Modify: `frontend/js/dataset-center-json.js`
- Modify: `frontend/styles.css`
- Modify: `frontend/index.html`
- Modify: `frontend/tests/dataset-center-json.test.js`
- Create: `frontend/tests/dataset-center-bundle.test.js`

**Interfaces:**

- Composite is rendered first with class `is-composite`.
- `DatasetCenterJson.helixRegistrationTarget()` supports composite versions.
- `DatasetCenterJson.compositePayload()` returns frozen member references.
- Detail drawer renders `catalog.details` before progress/error sections.

- [ ] **Step 1: Write failing frontend tests**

```javascript
test('composite registration target uses active composite version', () => {
  const target = DatasetCenterJson.helixRegistrationTarget({
    overview: {
      datasets: [{
        dataset_id: 'cn-all-in-one',
        label: '全部数据集',
        activeVersion: '2026-11-04-b1',
        kind: 'composite',
      }],
    },
    progressDatasets: [],
    datasetId: 'cn-all-in-one',
  });
  assert.deepEqual(target, {
    id: 'cn-all-in-one',
    label: '全部数据集',
    version: '2026-11-04-b1',
    kind: 'composite',
  });
});

test('composite payload lists exact member versions and hashes', () => {
  const payload = DatasetCenterJson.compositePayload({
    catalog: {
      dataset_id: 'cn-all-in-one',
      members: [{ datasetId: 'cn-stock-daily',
                  version: '2026-11-04',
                  manifestHash: 'sha256:a',
                  role: 'primaryStockDaily' }],
    },
  });
  assert.equal(payload.members[0].version, '2026-11-04');
});
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/stockdata
node --test frontend/tests/*.test.js
```

Expected: failures for missing `kind` support and `compositePayload`.

- [ ] **Step 3: Add composite icon and row treatment**

```javascript
datasetIcons['cn-all-in-one'] = 'ri-database-2-line';

const kindTag = catalog.kind === 'composite'
  ? '<span class="dataset-center-pill is-running">组合</span>'
  : '';

const tableCount = catalog.kind === 'composite'
  ? (catalog.members || []).length
  : (catalog.tables || []).length;
```

Sort the catalog so `kind === "composite"` is first, then preserve backend order.

- [ ] **Step 4: Render detailed descriptions in the drawer**

```javascript
function datasetDescriptionSection(catalog) {
  const details = catalog?.details || {};
  return `
    <section class="dataset-center-drawer-section">
      <h4>数据集说明</h4>
      <p class="dataset-center-description">${escapeHtml(
        details.purpose || catalog?.description || '暂无说明',
      )}</p>
      <dl class="dataset-center-detail-list">
        ${detailRow('包含内容', (details.contents || []).join('、'))}
        ${detailRow('更新频率', details.updateCadence)}
        ${detailRow('覆盖口径', details.coverageRule)}
        ${detailRow('复权方式', (details.adjustmentModes || []).join(' / '))}
        ${detailRow('Point-in-Time', details.pointInTime?.financials
          ? '财务数据支持可见日'
          : '当前不声明财务时点能力')}
        ${detailRow('Helix 用法', details.helixUsage)}
        ${detailRow('限制', (details.limitations || []).join('；'))}
      </dl>
    </section>
  `;
}
```

Always include this section, including when an error section is present.

- [ ] **Step 5: Render composite member table**

Add a section for `catalog.members` with dataset, version, coverage, quality,
role, and hash-prefix columns. Use stable table dimensions and horizontal
scrolling at narrow widths.

- [ ] **Step 6: Run syntax and frontend tests**

```bash
cd /Users/nan/git/stockdata
node --check frontend/js/dataset-center.js
node --test frontend/tests/*.test.js
```

Expected: all tests pass.

- [ ] **Step 7: Commit**

```bash
cd /Users/nan/git/stockdata
git add frontend/index.html frontend/styles.css frontend/js/dataset-center.js \
  frontend/js/dataset-center-json.js frontend/tests/dataset-center-json.test.js \
  frontend/tests/dataset-center-bundle.test.js
git commit -m "feat: show composite dataset details"
```

---

### Task 6: Helix Bundle Registration Contract

**Files:**

- Create: `backend/src/main/java/com/helix/quant/admin/DatasetBundleContract.java`
- Modify: `backend/src/main/java/com/helix/quant/admin/AdminDatasetService.java`
- Modify: `backend/src/test/java/com/helix/quant/admin/AdminDatasetServiceTest.java`
- Create: `backend/src/main/resources/db/migration/V076__dataset_bundle.sql`
- Modify: `backend/src/test/java/com/helix/quant/backtest/DatasetCatalogMigrationTest.java`

**Interfaces:**

- Produces: `DatasetBundleContract.validate(DatasetAdminRequest request,
  ObjectMapper mapper) -> void`
- Accepts `sourceType=dataset_bundle`, `schemaVersion=dataset-bundle-v1`,
  `storageMode=bundle`.
- Existing ClickHouse validation remains unchanged.

- [ ] **Step 1: Write failing registration tests**

```java
@Test
void registersValidDatasetBundle() {
    DatasetAdminRequest request = bundleRequest();
    AdminDatasetSummary summary = service.register(request, "admin-1");
    assertThat(summary.schemaVersion()).isEqualTo("dataset-bundle-v1");
    assertThat(summary.storageMode()).isEqualTo("bundle");
    assertThat(summary.manifestHash()).isEqualTo(request.manifestHash());
}

@Test
void rejectsBundleWithMemberHashMismatch() {
    DatasetAdminRequest request = bundleRequestWith(
            "members[0].manifestHash", "sha256:tampered");
    assertThatThrownBy(() -> service.register(request, "admin-1"))
            .isInstanceOf(AdminDatasetValidationException.class)
            .hasMessageContaining("bundle hash");
}
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/Helix
./scripts/helix-java21.sh mvn -f backend \
  -Dtest=AdminDatasetServiceTest,DatasetCatalogMigrationTest test
```

Expected: validation rejects `dataset_bundle` or `bundle`.

- [ ] **Step 3: Implement strict bundle validation**

```java
public final class DatasetBundleContract {
    public static void validate(DatasetAdminRequest request,
                                ObjectMapper mapper) {
        Map<String, Object> bundle = request.manifestJson();
        require("dataset_bundle".equals(bundle.get("sourceType")),
                "bundle sourceType 必须为 dataset_bundle");
        require("dataset-bundle-v1".equals(bundle.get("schemaVersion")),
                "bundle schemaVersion 必须为 dataset-bundle-v1");
        require("bundle".equals(request.storageMode()),
                "bundle storageMode 必须为 bundle");
        requireIdentityAndCoverage(request, bundle);
        List<Map<String, Object>> members = requireMembers(bundle);
        requireExactMemberSet(members);
        requireMarketSelection(bundle);
        String expectedHash = ManifestHashing.sha256Excluding(
                bundle, "bundleHash", mapper);
        require(expectedHash.equals(request.manifestHash()),
                "bundle hash 与 bundle JSON 不一致");
    }
}
```

`requireExactMemberSet` must reject missing, duplicate, and unknown IDs and must
validate each member's id, version, manifestHash, role, market, coverage, quality,
and storage mode.

- [ ] **Step 4: Branch AdminDatasetService validation by source type**

```java
private void validateDatasetArtifact(DatasetAdminRequest request) {
    Map<String, Object> artifact = request.manifestJson();
    require(artifact != null, "数据集产物不能为空");
    String sourceType = textValue(artifact.get("sourceType"));
    if ("dataset_bundle".equals(sourceType)) {
        DatasetBundleContract.validate(request, objectMapper);
        return;
    }
    require("clickhouse".equals(sourceType),
            "数据集 sourceType 必须为 clickhouse 或 dataset_bundle");
    validateClickHouseManifest(request);
}
```

Add `bundle` to `STORAGE_MODES`.

- [ ] **Step 5: Add the Flyway migration**

Create a new migration that extends the storage-mode constraint and replaces the
manifest check with a branch that accepts either:

- the existing clickhouse path; or
- `sourceType=dataset_bundle`, `schemaVersion=dataset-bundle-v1`,
  `storageMode=bundle`, six-member array, marketSelection object, and a valid
  `sha256:*` `bundleHash`.

Never edit prior Flyway files.

- [ ] **Step 6: Run tests**

```bash
cd /Users/nan/git/Helix
./scripts/helix-java21.sh mvn -f backend \
  -Dtest=AdminDatasetServiceTest,DatasetCatalogMigrationTest test
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
cd /Users/nan/git/Helix
git add backend/src/main/java/com/helix/quant/admin/DatasetBundleContract.java \
  backend/src/main/java/com/helix/quant/admin/AdminDatasetService.java \
  backend/src/test/java/com/helix/quant/admin/AdminDatasetServiceTest.java \
  backend/src/main/resources/db/migration/V076__dataset_bundle.sql \
  backend/src/test/java/com/helix/quant/backtest/DatasetCatalogMigrationTest.java
git commit -m "feat: register dataset bundles"
```

---

### Task 7: Helix Bundle Resolution for Backtests

**Files:**

- Create: `backend/src/main/java/com/helix/quant/backtest/DatasetBundleSelection.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/DatasetAdmissionResult.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/BacktestRunService.java`
- Modify: `backend/src/test/java/com/helix/quant/backtest/DatasetExecutionAdmissionTest.java`
- Modify: `backend/src/test/java/com/helix/quant/backtest/BacktestRunServiceTest.java`

**Interfaces:**

- Produces:

```java
public record DatasetBundleSelection(
        String id,
        String version,
        String bundleHash) {
}
```

- `DatasetAdmissionResult` gains `DatasetBundleSelection selectedBundle` while
  retaining constructors that default it to `null`.
- Bundle selection resolves A-share to `cn-stock-daily`, ETF to
  `cn-etf-daily`, and uses bundle-frozen auxiliary versions.
- Backtest snapshot records `selectedBundle` and uses the resolved primary in
  `dataset`.

- [ ] **Step 1: Write failing admission tests**

```java
@Test
void resolvesAllInOneToStockPrimaryAndFrozenAuxiliary() {
    CatalogFixture fixture = bundleFixture("CN_A_SHARE");
    DatasetAdmissionResult result = fixture.admission().requireExecutable(
            "user-1", fixture.request("cn-all-in-one"), fixture.strategy());
    assertThat(result.primary().id()).isEqualTo("cn-stock-daily");
    assertThat(result.primary().version()).isEqualTo("2026-11-04");
    assertThat(result.selectedBundle().id()).isEqualTo("cn-all-in-one");
    assertThat(result.auxiliaryComponents())
            .extracting(AuxiliaryDatasetSummary::version)
            .containsOnly("frozen-version");
}

@Test
void resolvesAllInOneToEtfPrimary() {
    CatalogFixture fixture = bundleFixture("CN_A_ETF");
    DatasetAdmissionResult result = fixture.admission().requireExecutable(
            "user-1", fixture.request("cn-all-in-one"), fixture.strategy());
    assertThat(result.primary().id()).isEqualTo("cn-etf-daily");
}

@Test
void rejectsBundleWhenReferencedMemberIsNotReady() {
    CatalogFixture fixture = bundleFixture("CN_A_SHARE");
    fixture.markMemberMissing("cn-index-daily");
    assertThatThrownBy(() -> fixture.admission().requireExecutable(
            "user-1", fixture.request("cn-all-in-one"), fixture.strategy()))
            .isInstanceOf(BacktestValidationException.class)
            .hasMessageContaining("BUNDLE_MEMBER_MISSING");
}

@Test
void recordsBundleAndResolvedPrimaryInSnapshot() {
    BacktestRunSnapshot snapshot = runCreatedFromBundle("cn-stock-daily");
    assertThat(snapshot.requestSnapshot().get("selectedBundle"))
            .isEqualTo(Map.of(
                    "id", "cn-all-in-one",
                    "version", "2026-11-04-b1",
                    "bundleHash", "sha256:bundle"));
    assertThat(((Map<?, ?>) snapshot.requestSnapshot().get("dataset")).get("id"))
            .isEqualTo("cn-stock-daily");
}
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/Helix
./scripts/helix-java21.sh mvn -f backend \
  -Dtest=DatasetExecutionAdmissionTest,BacktestRunServiceTest test
```

Expected: bundle request is treated as a primary and rejected by v2 capability
validation.

- [ ] **Step 3: Implement bundle resolution**

Add a private bundle branch in `requireExecutable` before normal primary
validation:

```java
private DatasetAdmissionResult requireBundle(
        String ownerId,
        CreateBacktestRequest request,
        StrategyVersionRecord strategyVersion,
        DatasetVersionRecord bundle,
        List<AuxiliaryDatasetSummary> frozenAuxiliary) {
    authorize(ownerId, bundle);
    validateBundleIdentityAndHash(bundle);
    Map<String, DatasetVersionRecord> members = loadReadyMembers(bundle);
    String market = inferRequiredMarket(request, strategyVersion);
    String primaryId = "CN_A_ETF".equals(market)
            ? "cn-etf-daily" : "cn-stock-daily";
    DatasetVersionRecord primary = members.get(primaryId);
    validateResolvedPrimary(primary, request);
    Set<String> roles = requiredAuxiliaryRoles(request, strategyVersion);
    List<AuxiliaryDatasetSummary> auxiliary = bundleAuxiliary(
            ownerId, request, roles, members, frozenAuxiliary);
    return new DatasetAdmissionResult(
            primary,
            auxiliary,
            new DatasetBundleSelection(
                    bundle.id(), bundle.version(), bundle.manifestHash()));
}
```

Every member load must use the exact ID/version/hash from the bundle. Reuse the
existing manifest hash, lifecycle, quality, coverage, adjustment, and mapping
validators rather than creating weaker duplicate checks.

- [ ] **Step 4: Add market inference**

Reuse `declaredStockPool`, symbol parsing, and `inferMarket`. Return
`CN_A_ETF` only when all inferred symbols are ETF; return `CN_A_SHARE` when none
or all are stock; throw `BUNDLE_MARKET_AMBIGUOUS` for mixed pools.

- [ ] **Step 5: Freeze the selected bundle in the run snapshot**

```java
if (datasetAdmissionResult != null
        && datasetAdmissionResult.selectedBundle() != null) {
    DatasetBundleSelection selected =
            datasetAdmissionResult.selectedBundle();
    snapshot.put("selectedBundle", Map.of(
            "id", selected.id(),
            "version", selected.version(),
            "bundleHash", selected.bundleHash()));
}
```

Use `datasetAdmissionResult.primary()` for the RunSpec dataset ID, version, and
manifest hash. Do not send `selectedBundle` to QWeSDK.

- [ ] **Step 6: Run tests**

```bash
cd /Users/nan/git/Helix
./scripts/helix-java21.sh mvn -f backend \
  -Dtest=DatasetExecutionAdmissionTest,BacktestRunServiceTest test
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
cd /Users/nan/git/Helix
git add backend/src/main/java/com/helix/quant/backtest/DatasetBundleSelection.java \
  backend/src/main/java/com/helix/quant/backtest/DatasetAdmissionResult.java \
  backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java \
  backend/src/main/java/com/helix/quant/backtest/BacktestRunService.java \
  backend/src/test/java/com/helix/quant/backtest/DatasetExecutionAdmissionTest.java \
  backend/src/test/java/com/helix/quant/backtest/BacktestRunServiceTest.java
git commit -m "feat: resolve dataset bundles for backtests"
```

---

### Task 8: Helix Admin UI, Contracts, and End-to-End Verification

**Files:**

- Modify: `frontend/src/pages/AdminDatasets.js`
- Modify: `frontend/src/services/typedHelixApi.ts`
- Modify: `frontend/src/generated/helix-api.d.ts`
- Modify: `docs/current/api/openapi.yaml`
- Modify: `docs/current/stockdata数据契约.md`
- Create: `frontend/src/pages/AdminDatasets.test.js`

**Interfaces:**

- Admin UI displays `bundle` storage and a "组合数据集" capability tag.
- OpenAPI allows `storageMode=bundle`.
- Data-contract docs describe the bundle artifact and expansion semantics.

- [ ] **Step 1: Write failing frontend and contract tests**

```javascript
test('renders bundle storage and composite capability', () => {
  render(<AdminDatasets />);
  expect(screen.getByText('组合数据集')).toBeInTheDocument();
  expect(screen.getByText('组合包')).toBeInTheDocument();
});

test('openapi includes bundle storage mode', () => {
  const spec = readFileSync(
    'docs/current/api/openapi.yaml', 'utf8');
  expect(spec).toContain(
    'enum: [immutable_table, current_view, versioned_view, versioned_base, bundle]');
});
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd /Users/nan/git/Helix
CI=true npm --prefix frontend test -- --watchAll=false \
  --runTestsByPath frontend/src/pages/AdminDatasets.test.js
```

Expected: missing labels and OpenAPI enum.

- [ ] **Step 3: Update admin labels and capability rendering**

```javascript
const storageModeLabels = {
  immutable_table: ['不可变发布表', 'blue'],
  current_view: ['滚动视图', 'orange'],
  versioned_view: ['固定版本视图', 'green'],
  versioned_base: ['冻结基表', 'cyan'],
  bundle: ['组合包', 'purple'],
};

if (schemaVersion === 'dataset-bundle-v1') {
  return <Tag color="geekblue">组合数据集</Tag>;
}
```

Do not use purple as the dominant page palette; this is a single semantic tag.

- [ ] **Step 4: Update OpenAPI and the data contract**

Change only the additive fields:

```yaml
storageMode:
  enum: [immutable_table, current_view, versioned_view, versioned_base, bundle]
```

Document the bundle shape, exact member set, common coverage, hash field,
registration behavior, and Helix expansion.

- [ ] **Step 5: Regenerate typed API artifacts**

```bash
cd /Users/nan/git/Helix
npm --prefix frontend run generate:api
```

Review generated changes to ensure they contain only the additive storage mode
and related schema changes.

- [ ] **Step 6: Run Helix verification**

```bash
cd /Users/nan/git/Helix
./scripts/helix-java21.sh mvn -f backend \
  -Dtest=AdminDatasetServiceTest,DatasetCatalogMigrationTest,DatasetExecutionAdmissionTest,BacktestRunServiceTest test
CI=true npm --prefix frontend test -- --watchAll=false
npm --prefix frontend run typecheck
npm --prefix frontend run build
git diff --check
```

Expected: all commands exit 0.

- [ ] **Step 7: Run full stockdata verification**

```bash
cd /Users/nan/git/stockdata/backend
./venv/bin/python manage.py test \
  stocks.tests.test_dataset_bundle \
  stocks.tests.test_dataset_publish \
  stocks.tests.test_dataset_registration \
  stocks.tests.test_helix_dataset_client \
  stocks.tests.test_dataset_auto_publish \
  stocks.tests.test_dataset_publish_progress \
  stocks.tests.test_dataset_manifest_views -v 2

cd /Users/nan/git/stockdata
node --test frontend/tests/*.test.js
git diff --check
```

Expected: all commands exit 0.

- [ ] **Step 8: Perform local end-to-end verification**

Use the running stockdata service and Helix environment when available:

1. Trigger an all-dataset publication.
2. Confirm `cn-all-in-one` exists and references all six active component
   versions.
3. Copy its Helix registration package and register/publish it.
4. Create one A-share and one ETF backtest request against the bundle.
5. Confirm both RunSpecs carry the resolved leaf dataset while their Helix
   snapshots retain `selectedBundle`.

If Helix credentials, services, or a usable strategy are unavailable, record
the specific blocked dependency instead of claiming end-to-end success.

- [ ] **Step 9: Commit**

```bash
cd /Users/nan/git/Helix
git add frontend/src/pages/AdminDatasets.js frontend/src/services/typedHelixApi.ts \
  frontend/src/generated/helix-api.d.ts docs/current/api/openapi.yaml \
  "docs/current/stockdata数据契约.md" \
  frontend/src/pages/AdminDatasets.test.js
git commit -m "docs: document dataset bundle contracts"
```

## Plan Self-Review

- Spec coverage: UI descriptions and aggregate row map to Tasks 3-5; real bundle
  persistence and publication map to Tasks 1-4; Helix registration and expansion
  map to Tasks 6-7; docs and verification map to Task 8.
- Placeholder scan: no TBD/TODO markers; validation rules and interfaces are
  explicitly defined.
- Type consistency: stockdata uses `bundleHash`; Helix compatibility field remains
  `manifestHash`; the QWeSDK boundary remains the existing leaf dataset fields.
