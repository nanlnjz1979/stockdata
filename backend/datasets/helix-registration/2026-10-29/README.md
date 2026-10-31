# Helix 数据集登记请求体

生成日期：2026-10-29。每个 JSON 对应一次 `POST /api/v1/admin/datasets`。
登记成功后，再调用 `POST /api/v1/admin/datasets/{id}/versions/{version}/publish`。

| datasetId | version | manifestHash | adjustmentMode | request body |
|---|---|---|---|---|
| `cn-stock-daily` | `2026-10-28-v3` | `sha256:ca7c322aecb5b2372653d4986034a963f80460b769e8aeafc6a8559f69d5ebe9` | `hfq` | [`cn-stock-daily.json`](./cn-stock-daily.json) |
| `cn-etf-daily` | `2026-10-28-v3` | `sha256:730251cde336bdb4b5559b7373df61746d19e2c1267547b15e6a78d856eeb031` | `hfq` | [`cn-etf-daily.json`](./cn-etf-daily.json) |
| `cn-stock-dimensions` | `2026-10-29` | `sha256:8bebeaea3d4b43398ac3db953cc71314720f01eb6f70d06f6fadb038b1d81c75` | `none` | [`cn-stock-dimensions.json`](./cn-stock-dimensions.json) |
| `cn-sw-industry` | `2026-10-29` | `sha256:a49bc7e08c8d18b55fbb7f2008ddf496c146b42ef41038809620f866a7b10ef3` | `none` | [`cn-sw-industry.json`](./cn-sw-industry.json) |
| `cn-index-daily` | `2026-10-29` | `sha256:b65cbdb4c9724b4fe26d65ec3cfbd106850bcf10d319ce0786346de49159b180` | `none` | [`cn-index-daily.json`](./cn-index-daily.json) |
| `cn-stock-financials` | `2026-10-29` | `sha256:4f764383d1163ac58e593b9381b0b85aa9baef7c474cdbe88e24ffdd1beb8bd0` | `none` | [`cn-stock-financials.json`](./cn-stock-financials.json) |

本次自动同步结果见 [`publish-result.json`](./publish-result.json)。

## coverage 修订版（尚未登记到 Helix）

以下三个版本修正了目录型数据集把交易日历未来日期当成业务覆盖终点的问题。请求体已按发布库中的实际 Manifest 导出，可直接作为 `POST /api/v1/admin/datasets` 的 JSON body。

| datasetId | version | manifestHash | coverage.end | request body |
|---|---|---|---|---|
| `cn-stock-dimensions` | `2026-10-29-v2` | `sha256:0a81e6e358bc62241c2eb14b3b9d2a94b2101c464e90c96e82f329868755c318` | `2026-10-28` | [`cn-stock-dimensions-2026-10-29-v2.json`](./cn-stock-dimensions-2026-10-29-v2.json) |
| `cn-sw-industry` | `2026-10-29-v2` | `sha256:52cab2651150fcb53a0958ea1c1cc2a2c5e166cf346265932c2c6b72a377d987` | `2026-10-28` | [`cn-sw-industry-2026-10-29-v2.json`](./cn-sw-industry-2026-10-29-v2.json) |
| `cn-stock-financials` | `2026-10-29-v2` | `sha256:7b26c56ef6a380dad13bb2e0fcec640983d02198752d2d513f24822201ece51b` | `2026-09-30` | [`cn-stock-financials-2026-10-29-v2.json`](./cn-stock-financials-2026-10-29-v2.json) |

登记后仍需分别调用：

```text
POST /api/v1/admin/datasets/{id}/versions/{version}/publish
```

实时校验快照见 [`verification-v2.json`](./verification-v2.json)。三个 Manifest 均包含全部 29 个 ClickHouse 对象，catalog hash 为 `sha256:0bbfd3a0f3b022b9eb019839bc36317f45d2b57e1b8407e7069b4380f2163826`。
