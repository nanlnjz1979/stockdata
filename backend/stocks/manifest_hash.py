"""数据集 Manifest 的规范化与摘要计算。

必须与 Helix 的 ManifestHashing.java 逐字节一致，否则 Helix 登记会以
「manifest hash 与 Manifest JSON 不一致」拒绝。算法：

1. 复制 Manifest，移除顶层 manifestHash 字段（嵌套同名字段保留）。
2. 递归按 key 字典序排序。
3. 序列化为无空白分隔符的 JSON。
4. UTF-8 编码后取 SHA-256，格式化为 sha256:{64位小写十六进制}。

跨语言互通的三个约束（均由 Jackson 实测确认，见 test_manifest_hash.py）：

- 数值字段禁用浮点。Java 的 Double.toString 对绝对值 >= 1e7 使用科学计数法
  （18413186.0 -> 1.8413186E7），Python 的 json.dumps 不使用，两者 hash 不同。
  行数、交易日数用 int；比率类若必须出现，用字符串。
- 必须显式 ensure_ascii=False。Python 默认转义非 ASCII（中文变 \\uXXXX），
  而 Jackson 直接输出 UTF-8 原字符。
- hash 覆盖 generatedAt 等时间戳，因此同一份数据重新生成会得到不同 hash。
  这是预期行为（每次发布都是新版本），但意味着不能事后重算已有 Manifest 的
  hash，必须保留原始 JSON 原文。
"""

import hashlib
import json
from typing import Any, Dict, Mapping


class ManifestError(ValueError):
    """Manifest 结构或取值不合法。"""


def canonical_json(manifest: Dict[str, Any]) -> str:
    """按 Helix/Jackson 的语义产出规范化 JSON 文本。"""
    if not isinstance(manifest, dict):
        raise ManifestError("Manifest 必须是 JSON 对象")
    return json.dumps(
        manifest,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def sha256_excluding(payload: Dict[str, Any], excluded_field: str) -> str:
    """计算 payload 的 SHA-256 摘要，排除指定的顶层字段。

    嵌套对象内的同名字段保留。用于 Bundle 的 bundleHash 计算，确保
    其计算结果不受 bundleHash 自身取值影响。
    """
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
    """计算 manifestHash，格式 sha256:{64位小写十六进制}。

    计算前移除顶层的 manifestHash 字段；若调用方已填入该字段，结果不受影响，
    因此本函数可安全地用于校验既有 Manifest。
    """
    if not isinstance(manifest, dict):
        raise ManifestError("Manifest 必须是 JSON 对象")
    return sha256_excluding(manifest, "manifestHash")


def verify_manifest_hash(manifest: Dict[str, Any], expected_hash: str) -> None:
    """校验 manifestHash 与 Manifest 内容一致，不一致时抛 ManifestError。"""
    actual = manifest_sha256(manifest)
    if not expected_hash or expected_hash.strip() != actual:
        raise ManifestError(
            f"manifestHash 与 Manifest 内容不一致: 期望 {expected_hash!r}，实际 {actual}"
        )
