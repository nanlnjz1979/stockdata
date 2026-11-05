# 本地凭证配置（Helix 远端数据集同步）

## 用途

stockdata 每天 07:00 自动发布数据集后，会把 Manifest 登记并发布到 Helix。
这一步需要 Helix 管理员凭据，缺失时本地发布照常进行、远端同步标记 `blocked`。

## 凭证放哪

`scripts/.env`（本机文件，已被 `.gitignore` 忽略，权限 600）：

```bash
HELIX_API_BASE_URL=http://127.0.0.1:8082
HELIX_ADMIN_EMAIL=<管理员邮箱>
HELIX_ADMIN_PASSWORD=<管理员密码>
```

**不要**把真实密码写进 `application.yml`、源码、命令行参数或日志。

## 谁会加载它

三处，任意一处生效即可：

| 位置 | 覆盖场景 |
|---|---|
| `backend/stockserver/settings.py` 的 `_load_local_env()` | **兜底**：launchd 守护、手工 runserver、管理命令都能读到 |
| `scripts/start_project.sh` → `scripts/load_env.sh` | 常规 `./scripts/start_project.sh start` |
| `scripts/start_backend.sh` → `scripts/load_env.sh` | 单独起后端 |

已经存在的环境变量优先，文件不覆盖——所以临时改密码可以直接：

```bash
HELIX_ADMIN_PASSWORD=新密码 ./scripts/start_project.sh start
```

## 已存在的环境变量

`HELIX_API_BASE_URL` / `HELIX_ADMIN_EMAIL` / `HELIX_ADMIN_PASSWORD`。
未配置时远端同步返回 `blocked`，原因文案是「未配置 HELIX_API_BASE_URL/...，已保留本地发布」。

## 改密码

Helix 管理员密码只能通过 Helix 的恢复机制或数据库更新改（BCrypt 哈希不可逆）。
恢复流程见 `Helix/backend/README.md` 的 `HELIX_ADMIN_BOOTSTRAP_RESET` 一节：
恢复后账号会被标记 `must_change_password`，首次登录要改密。
