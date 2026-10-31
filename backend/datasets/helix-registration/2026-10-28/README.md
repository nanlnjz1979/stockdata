# Helix 数据集登记请求体

生成日期：2026-10-28。每个 JSON 对应一次 `POST /api/v1/admin/datasets`。
登记成功后，再调用 `POST /api/v1/admin/datasets/{id}/versions/{version}/publish`。

本次本地发布与远端同步结果见 [`publish-result.json`](./publish-result.json)。当前因管理员凭据未注入，六个版本的远端登记均为 `blocked`。

| datasetId | version | manifestHash | request body |
|---|---|---|---|
| `cn-stock-daily` | `2026-10-28-v2` | `sha256:f1d9e55ee4c695a6f8954cd6d2c3b74f3ef081a1d9db873d25940bb8a69e7dd8` | [`cn-stock-daily.json`](./cn-stock-daily.json) |
| `cn-etf-daily` | `2026-10-28-v2` | `sha256:0eb7a908f236c7d0cd4d6e9d0430a67736622e2b122d0270545cc0ebd41dc0c0` | [`cn-etf-daily.json`](./cn-etf-daily.json) |
| `cn-stock-dimensions` | `2026-10-28` | `sha256:4dc4a36f9048b2742dc6e89ad3e8ac6e7def0dead1102cec5de5f7dfe6c1b8fa` | [`cn-stock-dimensions.json`](./cn-stock-dimensions.json) |
| `cn-sw-industry` | `2026-10-28` | `sha256:890a8dde0e993f48ddc230a52080db8bc8fa8c5d1d6d4ae338d9958b2e23aa69` | [`cn-sw-industry.json`](./cn-sw-industry.json) |
| `cn-index-daily` | `2026-10-28` | `sha256:9dc8f8a423ac9335d530eb60b4f5bac71758670cf8a984eef522f715f9752d30` | [`cn-index-daily.json`](./cn-index-daily.json) |
| `cn-stock-financials` | `2026-10-28` | `sha256:2e75c46398bb4d548d22fd58d2b54d369c9011f980443485e77dcf1d641324e0` | [`cn-stock-financials.json`](./cn-stock-financials.json) |
