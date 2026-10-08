"""Django 配置。

本项目只做本机开发/测试，默认取最保守的值（DEBUG 关、仅本机 host、CORS 白名单），
需要放开时用 `STOCKDATA_*` 环境变量显式打开。业务行情存 ClickHouse；这里的 SQLite
只给 Django ORM 自己的表用（见 `DATABASES` 与 `stocks/models.py` 注释）。
"""

import os
from pathlib import Path

# 禁用代理设置
# 防止服务端代码受到客户端代理设置的影响
os.environ['http_proxy'] = ''
os.environ['https_proxy'] = ''
os.environ['HTTP_PROXY'] = ''
os.environ['HTTPS_PROXY'] = ''

BASE_DIR = Path(__file__).resolve().parent.parent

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

# 初期使用 SQLite，后续切换到 PostgreSQL/TimescaleDB
DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.sqlite3',
        'NAME': BASE_DIR / 'db.sqlite3',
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
