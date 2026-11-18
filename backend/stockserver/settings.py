"""Django 配置。

本项目只做本机开发/测试，默认取最保守的值（DEBUG 关、仅本机 host、CORS 白名单），
需要放开时用 `STOCKDATA_*` 环境变量显式打开。业务行情存 ClickHouse；这里的 SQLite
只给 Django ORM 自己的表用（见 `DATABASES` 与 `stocks/models.py` 注释）。
"""

import os
import tempfile
from pathlib import Path

# 禁用代理设置
# 防止服务端代码受到客户端代理设置的影响
#
# 只清空 http(s)_proxy 是不够的，实测仍会走代理并报
# ``ProxyError('Cannot connect to proxy', RemoteDisconnected)`：
# - ``all_proxy``/``ALL_PROXY`` 没被清，requests 会把它套到所有协议上；
# - macOS 上 requests 还会读**系统代理**（getproxies 走 SystemConfiguration），
#   与进程环境变量无关。
# 行情数据源都在国内，走代理只会断线，因此把这些域名显式写进 no_proxy——
# requests 命中 no_proxy 后不再使用任何代理（含系统代理）。
_DATA_HOSTS_NO_PROXY = (
    'localhost', '127.0.0.1', '0.0.0.0',
    'eastmoney.com',        # 东财：个股/指数/ETF 日线与列表
    'sinajs.cn', 'sina.com.cn',
    'swsresearch.com',      # 申万行业
    'legulegu.com',
    'csindex.com.cn',       # 中证指数成份
    'sse.com.cn', 'szse.cn',
    'gtimg.cn', 'qq.com',   # 腾讯行情
    '10jqka.com.cn',
)
os.environ['http_proxy'] = ''
os.environ['https_proxy'] = ''
os.environ['HTTP_PROXY'] = ''
os.environ['HTTPS_PROXY'] = ''
os.environ['all_proxy'] = ''
os.environ['ALL_PROXY'] = ''
os.environ['no_proxy'] = ','.join(_DATA_HOSTS_NO_PROXY)
os.environ['NO_PROXY'] = os.environ['no_proxy']

BASE_DIR = Path(__file__).resolve().parent.parent


def _load_local_env():
    """加载本地 .env 里的凭证（如 Helix 远端数据集同步的管理员账号）。

    这些值只在本机保存（.env 已被 .gitignore 忽略），不能进仓库或日志。
    已经存在的环境变量优先，不被文件覆盖——这样临时用
    ``HELIX_ADMIN_PASSWORD=xxx ./start_backend.sh`` 覆盖是可行的。

    在这里加载（而不是只放在启动脚本里）是为了覆盖所有启动方式：launchd
    守护、手工跑 runserver、或者直接调管理命令。
    """
    for candidate in (BASE_DIR.parent / "scripts" / ".env", BASE_DIR / ".env"):
        try:
            if not candidate.is_file():
                continue
            for raw in candidate.read_text(encoding="utf-8").splitlines():
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, value = line.partition("=")
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and not os.environ.get(key):
                    os.environ[key] = value
        except OSError:
            continue


_load_local_env()

# 日志目录。启动时确保存在，否则 RotatingFileHandler 会因目录缺失而报错。
LOG_DIR = Path(os.getenv('STOCKDATA_LOG_DIR', BASE_DIR / 'logs'))
LOG_DIR.mkdir(parents=True, exist_ok=True)

SECRET_KEY = os.getenv('SECRET_KEY', 'dev-secret-key-change-me')

# 以下三项改为环境变量驱动，默认取安全值；本地开发需要时再显式放开。
#
# 原先硬编码 DEBUG=True、ALLOWED_HOSTS=['*']、CORS_ALLOW_ALL_ORIGINS=True，
# 意味着一旦端口可达（例如笔记本接入共享网络），任意站点都能跨域读取响应，
# 且异常页会泄露源码与配置。当前仅本机使用，但默认值不应依赖这一点。
def _env_flag(name, default=False):
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in ('1', 'true', 'yes', 'on')


def _env_positive_int(name, default):
    """读取正整数环境变量；缺失、非法或非正数时使用安全默认值。"""
    value = os.getenv(name)
    if value is None:
        return default
    try:
        parsed = int(value.strip())
    except (TypeError, ValueError):
        return default
    return parsed if parsed > 0 else default


# 开发时设 STOCKDATA_DEBUG=1 以保留 traceback 与静态文件服务
DEBUG = _env_flag('STOCKDATA_DEBUG', default=False)

# 默认仅允许本机；需要局域网访问时用 STOCKDATA_ALLOWED_HOSTS 指定，逗号分隔
_hosts = os.getenv('STOCKDATA_ALLOWED_HOSTS', '')
ALLOWED_HOSTS = [h.strip() for h in _hosts.split(',') if h.strip()] or [
    'localhost', '127.0.0.1', '[::1]',
]

# 跨域来源白名单，默认只允许本地前端（5500 与 Vite 常用端口）
_origins = os.getenv('STOCKDATA_CORS_ORIGINS', '')
CORS_ALLOWED_ORIGINS = [o.strip() for o in _origins.split(',') if o.strip()] or [
    'http://localhost:5500', 'http://127.0.0.1:5500',
    'http://localhost:3002', 'http://127.0.0.1:3002',
]

INSTALLED_APPS = [
    'django.contrib.admin',
    'django.contrib.auth',
    'django.contrib.contenttypes',
    'django.contrib.sessions',
    'django.contrib.messages',
    'django.contrib.staticfiles',
    'rest_framework',
    'corsheaders',
    'stocks',
]

MIDDLEWARE = [
    'django.middleware.security.SecurityMiddleware',
    'django.contrib.sessions.middleware.SessionMiddleware',
    'corsheaders.middleware.CorsMiddleware',
    'django.middleware.common.CommonMiddleware',
    'django.middleware.csrf.CsrfViewMiddleware',
    'django.contrib.auth.middleware.AuthenticationMiddleware',
    'django.contrib.messages.middleware.MessageMiddleware',
    'django.middleware.clickjacking.XFrameOptionsMiddleware',
]

ROOT_URLCONF = 'stockserver.urls'

TEMPLATES = [
    {
        'BACKEND': 'django.template.backends.django.DjangoTemplates',
        'DIRS': [BASE_DIR / 'templates'],
        'APP_DIRS': True,
        'OPTIONS': {
            'context_processors': [
                'django.template.context_processors.debug',
                'django.template.context_processors.request',
                'django.contrib.auth.context_processors.auth',
                'django.contrib.messages.context_processors.messages',
            ],
        },
    },
]

ASGI_APPLICATION = 'stockserver.asgi.application'
WSGI_APPLICATION = 'stockserver.wsgi.application'

# 应用元数据库：Django ORM 自己的表（调度定义、执行日志、任务队列、巡检结果）。
# 行情数据在 ClickHouse，两者互不替代。
#
# timeout 调到 20 秒：任务队列默认起 10 个 worker 线程，加上调度线程与 Web 请求，
# 同时写库时默认的 5 秒会直接抛 "database is locked"。WAL 由 stocks/apps.py
# 在连接建立时打开（读写互不阻塞）。
DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.sqlite3',
        'NAME': BASE_DIR / 'db.sqlite3',
        'OPTIONS': {
            'timeout': 20,
        },
        # Django 默认给 SQLite 测试库使用 ``cache=shared`` 内存库。该模式
        # 无法启用 WAL，并发 UPDATE 会直接抛 "database table is locked"
        # （SQLITE_LOCKED，busy timeout 不生效），与生产文件库的行为不同。
        # 使用进程隔离的临时文件，才能真正覆盖调度线程与任务线程的并发路径。
        'TEST': {
            'NAME': Path(tempfile.gettempdir()) / f'stockdata-test-{os.getpid()}.sqlite3',
        },
    }
}

APPEND_SLASH = False

REST_FRAMEWORK = {
    'DEFAULT_AUTHENTICATION_CLASSES': (
        'rest_framework_simplejwt.authentication.JWTAuthentication',
    ),
    'DEFAULT_PERMISSION_CLASSES': (
        'rest_framework.permissions.AllowAny',
    ),
}

# 默认放开任意来源。本项目测试环境仅本机接入；且浏览器对带 JSON 体的 POST 会先发
# CORS 预检——白名单一旦与前端实际 origin 不完全一致，所有 POST 都会被浏览器拦成
# "Failed to fetch"（GET 走简单请求、不预检，所以只坏 POST、GET 正常）。
# 需要收紧时设 STOCKDATA_CORS_ALLOW_ALL=0，并按 CORS_ALLOWED_ORIGINS 白名单放行。
CORS_ALLOW_ALL_ORIGINS = _env_flag('STOCKDATA_CORS_ALLOW_ALL', default=True)

LANGUAGE_CODE = 'zh-hans'
TIME_ZONE = 'Asia/Shanghai'
USE_I18N = True
USE_TZ = False

STATIC_URL = 'static/'
DEFAULT_AUTO_FIELD = 'django.db.models.BigAutoField'

# 定时任务由 stocks/scheduler_light.py 的线程调度器执行（原先用 django-q 的
# qcluster 进程）。开关默认开启；测试环境可设 STOCKDATA_DISABLE_SCHEDULER=1
# 避免后台线程干扰。
DISABLE_SCHEDULER = os.getenv('STOCKDATA_DISABLE_SCHEDULER', '') in ('1', 'true', 'yes')

# 进程内内存上限。股票 DataFrame 缓存同时按 LRU 条目数和估算字节数淘汰；
# 装载任务另有待执行队列上限，避免短时间批量请求堆积后台线程与任务对象。
STOCKDATA_STOCK_CACHE_MAX_ENTRIES = _env_positive_int(
    'STOCKDATA_STOCK_CACHE_MAX_ENTRIES', 512,
)
STOCKDATA_STOCK_CACHE_MAX_BYTES = _env_positive_int(
    'STOCKDATA_STOCK_CACHE_MAX_BYTES', 256 * 1024 * 1024,
)
STOCKDATA_MAX_PENDING_LOAD_JOBS = _env_positive_int(
    'STOCKDATA_MAX_PENDING_LOAD_JOBS', 32,
)

LOGGING = {
    'version': 1,
    'disable_existing_loggers': False,
    'filters': {
        'suppress_polling_access_log': {
            '()': 'stockserver.logging_filters.SuppressPollingAccessLog',
        },
    },
    'formatters': {
        'standard': {
            'format': '%(asctime)s %(levelname)s %(name)s: %(message)s',
        },
    },
    'handlers': {
        'console': {
            'class': 'logging.StreamHandler',
            'filters': ['suppress_polling_access_log'],
            'formatter': 'standard',
        },
        # 原先只输出到 console，终端关闭后日志即丢失，告警无从追溯。
        # 落一份滚动文件，供事后排查（如交易日历到期告警）。
        'file': {
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': str(LOG_DIR / 'stockdata.log'),
            'maxBytes': 10 * 1024 * 1024,
            'backupCount': 5,
            'encoding': 'utf-8',
            'formatter': 'standard',
        },
    },
    # 未配置 root 时 WARNING 只走 lastResort（仅 stderr、无格式、不落文件），
    # 业务模块的 logger.warning 等于看不见。这里显式配置 root。
    'root': {
        'handlers': ['console', 'file'],
        'level': 'INFO',
    },
    'loggers': {
        'django.server': {
            'handlers': ['console', 'file'],
            'level': 'INFO',
            'propagate': False,
        },
    },
}
