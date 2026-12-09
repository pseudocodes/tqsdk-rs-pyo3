"""TqAuth。参数校验照 Python 3.10.4 `auth.TqAuth.__init__`；登录在 TqApi 构造中进行。"""

import datetime
import os

from tqsdk_rs import _core

_CST = datetime.timezone(datetime.timedelta(hours=8))


class TqAuth:
    def __init__(self, user_name: str, password: str):
        if not isinstance(user_name, str):
            raise Exception("快期账户必须是字符串")
        if not user_name.strip():
            raise Exception("快期账户不能为空")
        if not isinstance(password, str):
            raise Exception("快期账户密码必须是字符串")
        if not password.strip():
            raise Exception("快期账户密码不能为空")
        self._user_name = user_name
        self._password = password
        # 与原版相同，在构造时读取。
        self._auth_url = os.getenv("TQ_AUTH_URL", "https://auth.shinnytech.com")
        self._expire_datetime = None
        self._expire_days_left = None
        self._product_type = None

    @property
    def expire_datetime(self):
        """第一次读取时登录并查询授权到期信息，之后用缓存；照原版 `TqAuth.expire_datetime`。"""
        if self._expire_datetime is None or self._expire_days_left is None or self._product_type is None:
            try:
                exp, days_left, product_type = _core.Core.grant_info(self._auth_url, self._user_name, self._password)
            except Exception:
                raise Exception("查询快期账户授权到期日期失败") from None
            self._expire_datetime = datetime.datetime.fromtimestamp(exp, tz=_CST)
            self._expire_days_left = days_left
            self._product_type = product_type
        return self._expire_datetime
