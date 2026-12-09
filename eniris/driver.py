#!/usr/bin/python
from typing import Callable, Optional, Tuple
from dataclasses import dataclass
import datetime
import logging
import time
import math
import warnings
from threading import RLock
from http import HTTPStatus

import requests

DEFAULT_RETRY_CODES: "set[HTTPStatus|int]" = set(
    [
        HTTPStatus.TOO_MANY_REQUESTS,
        HTTPStatus.INTERNAL_SERVER_ERROR,
        HTTPStatus.BAD_GATEWAY,
        HTTPStatus.SERVICE_UNAVAILABLE,
        HTTPStatus.GATEWAY_TIMEOUT,
    ]
)


class AuthenticationFailure(Exception):
    "Raised when failing to authentiate to the Insights API"


def printKwargs(kwargs: dict, maxChars: int = 256):
    res = ""
    for k, v in kwargs.items():
        res += f"{k}={v}, "
    if len(res) >= 2:
        res = res[-2:]
    if len(res) > maxChars:
        res = res[:maxChars] + "..."
    return res


def retryRequest(
    requestsFunction: Callable,
    path: str,
    authorizationHeaderFunction: "Callable|None" = None,
    maximumRetries: int = 4,
    initialRetryDelayS: int = 1,
    maximumRetryDelayS: int = 60,
    retryStatusCodes: "Optional[set[int|HTTPStatus]]" = None,
    retryNr: int = 0,
    **req_function_kwargs,
) -> requests.Response:
    """Execute the given requests_function with the provided req_function_kwargs
    keyword arguments. If the function fails, it will try again until the amount
    of retries has exceeded.

    Args:
        requestsFunction (Callable): Requests function to use. Can be \
          requests.session.get, requests.session.post, requests.session.put \
          or requests.session.delete
        path (str): Url to use with the requests function
        authorizationHeaderFunction (Callable, optional): A function returning a valid \
          authorization header, if None no authorization header is attached to the \
          request. Defaults to None
        maximumRetries (int, optional): How many times to try again in case of a \
          failure. Defaults to 4
        initialRetryDelayS (int, optional): The initial delay between successive \
          retries in seconds. Defaults to 1
        maximumRetryDelayS (int, optional): The maximum delay between successive \
          retries in seconds. Defaults to 60
        retryStatusCodes (set[int], optional): A set of all response code for which \
          a retry attempt must be made. Defaults to {429, 500, 503}
        retryNr (int, optional): How often the call has been tried already. \
          Defaults to 0
        req_function_kwargs (dict): Keyword arguments for the requests_function.

    Returns:
        requests.Response: HTTP response
    """
    retryStatusCodes = (
        DEFAULT_RETRY_CODES if retryStatusCodes is None else retryStatusCodes
    )
    resp: "requests.Response|Exception"
    try:
        headers: "dict[str, str]" = req_function_kwargs.get("headers", {})
        if authorizationHeaderFunction is not None:
            headers["Authorization"] = authorizationHeaderFunction()
        req_function_kwargs["headers"] = headers
        resp = requestsFunction(path, **req_function_kwargs)
    except requests.Timeout as ex:
        resp = ex
    except requests.ConnectionError as ex:
        resp = ex
    if isinstance(resp, Exception):
        if retryNr + 1 <= maximumRetries:
            respText = str(resp).replace("\n", "\\n ").replace("\r", "\\r ")
            logging.warning(
                f"Retrying request after exception: {respText}. "
                f"API call: requests.{requestsFunction.__name__}({path}, "
                f"{printKwargs(req_function_kwargs)})"
            )
            time.sleep(min(initialRetryDelayS * 2**retryNr, maximumRetryDelayS))
            resp = retryRequest(
                requestsFunction,
                path,
                authorizationHeaderFunction,
                maximumRetries,
                initialRetryDelayS,
                maximumRetryDelayS,
                retryStatusCodes,
                retryNr + 1,
                **req_function_kwargs,
            )
        else:
            raise resp
    elif resp.status_code in retryStatusCodes and retryNr + 1 <= maximumRetries:
        respText = resp.text.replace("\n", "\\n ").replace("\r", "\\r ")
        logging.warning(
            f"Retrying request after response with status code {resp.status_code} "
            f"({HTTPStatus(resp.status_code).phrase}): {respText}. "
            f"API call: requests.{requestsFunction.__name__}({path}, "
            f"{printKwargs(req_function_kwargs)})"
        )
        sleepTimeS: "float|None" = None
        if "retry-after" in resp.headers:
            try:
                retryAfterStr = resp.headers["retry-after"]
                retryAfterFloat = float(retryAfterStr)
                if not math.isfinite(retryAfterFloat):
                    raise ValueError(f"Invalid 'retry-after' header: {retryAfterStr}")
                sleepTimeS = retryAfterFloat
            except ValueError as ex:
                logging.warning(
                    f"Invalid 'retry-after' header will be ignored: {retryAfterStr}"
                )
        if sleepTimeS is None and 500 <= resp.status_code < 600:
            # In case of a server-side error without a specific retry-after header,
            # we use a 60 sleep time to give the system extra time to recover
            sleepTimeS = 60.0
        if sleepTimeS is None:
            sleepTimeS = initialRetryDelayS * 2**retryNr
        time.sleep(max(initialRetryDelayS, min(sleepTimeS, maximumRetryDelayS)))
        resp = retryRequest(
            requestsFunction,
            path,
            authorizationHeaderFunction,
            maximumRetries,
            initialRetryDelayS,
            maximumRetryDelayS,
            retryStatusCodes,
            retryNr + 1,
            **req_function_kwargs,
        )
    return resp


REFRESHTOKEN_LIFETIME_DURATION_S = 13 * 24 * 60 * 60
REFRESHTOKEN_FRESHNESS_DURATION_S = 7 * 24 * 60 * 60
# A driver does not log in again within this time after its last login, whether that
# one gave a refresh token or failed
LOGIN_INTERVAL_S = 60


DtAndToken = Tuple[datetime.datetime, str]
"""A token, with the moment it was handed out"""


@dataclass(frozen=True)
class _Login:
    """A login the driver tried"""

    endS: float
    """The moment the login ended, as given by time.monotonic"""
    error: "Optional[str]"
    """Why it failed: the message of the exception it raised. None for a login
    which gave a refresh token"""


@dataclass
class _RefreshTokenState:
    """What a driver knows about its refresh token. Guarded by the refreshTokenLock"""

    dtAndToken: "Optional[DtAndToken]" = None
    """The refresh token. It need not come from lastLogin: it may have been renewed
    or set since, or dropped because the authentication server rejected it"""
    lastLogin: "Optional[_Login]" = None
    """The last login the driver tried, which holds back the next one"""


def _warnDeprecatedCredential(name: str):
    """Warn the code which uses ApiDriver.username or ApiDriver.password"""
    warnings.warn(
        f"ApiDriver.{name} is deprecated, use ApiDriver.credentials instead",
        DeprecationWarning,
        stacklevel=3,
    )


class ApiDriver:
    """An easy thread-save interface to interact with the API, with get, post, put and
    delete methods in the style of the requests library
    (see: https://docs.python-requests.org/en/master/)"""

    def __init__(
        self,
        username: str,
        password: str,
        authUrl: str = "https://authentication.eniris.be",
        apiUrl: str = "https://api.eniris.be",
        timeoutS: int = 60,
        maximumRetries: int = 4,
        initialRetryDelayS: int = 1,
        maximumRetryDelayS: int = 60,
        retryStatusCodes: "Optional[set[int|HTTPStatus]]" = None,
        session: "Optional[requests.Session]" = None,
    ):
        """Constructor. You must specify at least a username and password

        Args:
            username (str, optional): Insights username
            password (str, optional): Insights password of the user
            authUrl (str, optional): Url of authentication endpoint. Defaults to \
              https://authentication.eniris.be
            apiUrl (str, optional): Url of api endpoint. Defaults to \
              https://api.eniris.be Use https://neodata-ingress.eniris.be/v1/telemetry \
              when writing telemetry
            timeoutS (int, optional): API timeout in seconds. Defaults to 60
            maximumRetries (int, optional): How many times to try again in case of a \
              failure. Defaults to 4
            initialRetryDelayS (int, optional): The initial delay between successive \
              retries in seconds. Defaults to 1
            maximumRetryDelayS (int, optional): The maximum delay between successive \
              retries in seconds. Defaults to 60
            retryStatusCodes (set[int], optional): A set of all response code for \
              which a retry attempt must be made. Defaults to {429, 500, 503}
            session (requests.Session, optional): A session object to use for all API \
              calls. If None, a requests.Session without extra options is created. \
              Defaults to None
        """
        self._credentials: "Tuple[Optional[str], Optional[str]]" = (username, password)
        self.authUrl = authUrl
        self.apiUrl = apiUrl
        self.timeoutS = timeoutS
        self.maximumRetries = maximumRetries
        self.initialRetryDelayS = initialRetryDelayS
        self.maximumRetryDelayS = maximumRetryDelayS
        self.retryStatusCodes: "set[int|HTTPStatus]" = (
            DEFAULT_RETRY_CODES if retryStatusCodes is None else retryStatusCodes
        )
        self.refreshTokenLock = RLock()
        self.accessTokenLock = RLock()
        # Guarded by the refreshTokenLock
        self._refreshTokenState = _RefreshTokenState()
        # Guarded by the accessTokenLock: the access token which the authentication
        # server gave for the refresh token. Code which needs both locks takes the
        # accessTokenLock first
        self._accessTokenState: "Optional[DtAndToken]" = None
        self.session = requests.Session() if session is None else session

    @property
    def credentials(self) -> "Tuple[Optional[str], Optional[str]]":
        """The username and the password the driver logs in with. Either is None for
        a driver which was not given it.

        Everything the driver holds to authenticate with belongs to its username and
        password. So setting them makes the driver forget its refresh token, its
        access token and its last login: it logs in at its next call. The
        refresh token is not logged out: call close() first for that.
        """
        return self._credentials

    @credentials.setter
    def credentials(self, credentials: "Tuple[Optional[str], Optional[str]]"):
        username, password = credentials
        with self.accessTokenLock, self.refreshTokenLock:
            self._credentials = (username, password)
            self._refreshTokenState = _RefreshTokenState()
            self._accessTokenState = None

    @property
    def username(self) -> "Optional[str]":
        """Deprecated, use credentials: the username of the credentials. Setting it
        sets the credentials, with the present password"""
        _warnDeprecatedCredential("username")
        return self._credentials[0]

    @username.setter
    def username(self, username: "Optional[str]"):
        _warnDeprecatedCredential("username")
        self.credentials = (username, self._credentials[1])

    @property
    def password(self) -> "Optional[str]":
        """Deprecated, use credentials: the password of the credentials. Setting it
        sets the credentials, with the present username"""
        _warnDeprecatedCredential("password")
        return self._credentials[1]

    @password.setter
    def password(self, password: "Optional[str]"):
        _warnDeprecatedCredential("password")
        self.credentials = (self._credentials[0], password)

    @property
    def refreshDtAndToken(self) -> "Optional[DtAndToken]":
        """The refresh token of the driver with the moment it was handed out, or None
        when the driver has none.

        Setting it, also to None, gives the driver another refresh token than the
        one it worked with. What came from that one is forgotten: the access token
        and the last login. The driver itself does not use this setter.
        """
        return self._refreshTokenState.dtAndToken

    @refreshDtAndToken.setter
    def refreshDtAndToken(self, dtAndToken: "Optional[DtAndToken]"):
        with self.accessTokenLock, self.refreshTokenLock:
            self._refreshTokenState = _RefreshTokenState(dtAndToken=dtAndToken)
            self._accessTokenState = None

    @property
    def accessDtAndToken(self) -> "Optional[DtAndToken]":
        """The access token of the driver with the moment it was handed out, or None
        when the driver has none"""
        return self._accessTokenState

    @accessDtAndToken.setter
    def accessDtAndToken(self, dtAndToken: "Optional[DtAndToken]"):
        with self.accessTokenLock:
            self._accessTokenState = dtAndToken

    def _login(self):
        """Log in with the username and password, and store the refresh token this
        results in.

        The driver does not log in within LOGIN_INTERVAL_S seconds after the end of
        its last login, whether that one failed or gave a refresh token: until then,
        this method raises without asking the server. So refused credentials, a
        server which does not answer, or a server which rejects the refresh tokens
        it hands out cause one login per interval, not one per call. Setting the
        credentials or the refresh token makes the driver forget its last login, so
        another username or password is tried at once.

        Raises:
            AuthenticationFailure: The login was refused or not answered in time, \
              the previous login was too recent, or the driver has no username and \
              password
        """
        with self.refreshTokenLock:
            username, password = self._credentials
            if username is None:
                # A driver which was only given a refresh token cannot log in
                raise AuthenticationFailure(
                    "Unable to login: the driver has no username"
                )
            if password is None:
                # A driver which was only given a refresh token cannot log in
                raise AuthenticationFailure(
                    "Unable to login: the driver has no password"
                )
            last = self._refreshTokenState.lastLogin
            if last is not None and time.monotonic() - last.endS < LOGIN_INTERVAL_S:
                if last.error is None:
                    # When the driver itself logs in so soon again, the server
                    # rejected the refresh token of that login
                    raise AuthenticationFailure(
                        "Unable to login: the previous login was less than "
                        f"{LOGIN_INTERVAL_S} s ago"
                    )
                raise AuthenticationFailure(
                    "Unable to login: the previous login failed less than "
                    f"{LOGIN_INTERVAL_S} s ago ({last.error})"
                )
            currentDt = datetime.datetime.now()
            try:
                try:
                    resp = retryRequest(
                        self.session.post,
                        f"{self.authUrl}/auth/login",
                        json={"username": username, "password": password},
                        timeout=self.timeoutS,
                        maximumRetries=self.maximumRetries,
                        initialRetryDelayS=self.initialRetryDelayS,
                        maximumRetryDelayS=self.maximumRetryDelayS,
                        retryStatusCodes=self.retryStatusCodes,
                    )
                except requests.Timeout as ex:
                    raise AuthenticationFailure(
                        "Unable to login: the API did not respond in time"
                    ) from ex
                if resp.status_code != 200:
                    raise AuthenticationFailure(f"Unable to login: {resp.text}")
            except Exception as ex:
                self._refreshTokenState.lastLogin = _Login(time.monotonic(), str(ex))
                raise
            self._refreshTokenState = _RefreshTokenState(
                dtAndToken=(currentDt, resp.text),
                lastLogin=_Login(time.monotonic(), None),
            )

    def refreshtoken(self):
        """Get a refresh token to authenticate with the API

        Returns:
            string: A refresh token of the format `Bearer token`
        """
        with self.refreshTokenLock:
            currentDt = datetime.datetime.now()
            if (
                self.refreshDtAndToken is None
                or (currentDt - self.refreshDtAndToken[0]).total_seconds()
                > REFRESHTOKEN_LIFETIME_DURATION_S
            ):  # 13 days
                self._login()
            elif (
                currentDt - self.refreshDtAndToken[0]
            ).total_seconds() > REFRESHTOKEN_FRESHNESS_DURATION_S:
                try:
                    # No retries here, since this is not critical...
                    resp = self.session.get(
                        f"{self.authUrl}/auth/refreshtoken",
                        headers={
                            "Authorization": f"Bearer {self.refreshDtAndToken[1]}"
                        },
                        timeout=self.timeoutS,
                    )
                    if resp.status_code == 200:
                        self._refreshTokenState.dtAndToken = (currentDt, resp.text)
                    else:
                        # Not the biggest problem, sice the refresh token will still be
                        # valid for a while, but we should log an exception
                        logging.warning(
                            f"Unable to renew the refresh token: {resp.text}"
                        )
                except requests.Timeout:
                    # Not the biggest problem, sice the refresh token will still be
                    # valid for a while, but we should log an exception
                    logging.warning(
                        "Unable to renew the refresh token: "
                        "the API did not respond in time"
                    )
            return f"Bearer {self.refreshDtAndToken[1]}"

    def _requestAccesstoken(self) -> requests.Response:
        """Ask the authentication server for an access token, using the refresh token"""
        return retryRequest(
            self.session.get,
            f"{self.authUrl}/auth/accesstoken",
            authorizationHeaderFunction=self.refreshtoken,
            timeout=self.timeoutS,
            maximumRetries=self.maximumRetries,
            initialRetryDelayS=self.initialRetryDelayS,
            maximumRetryDelayS=self.maximumRetryDelayS,
            retryStatusCodes=self.retryStatusCodes,
        )

    def accesstoken(self):
        """Get an access token to authenticate with the API

        When the authentication server rejects the stored refresh token (HTTP 401),
        for example because it was revoked, the driver drops that token and asks for
        the access token once more, which makes it log in with the username and
        password. See _login for when it does not: right after its last login.

        Returns:
            string: An access token of the format `Bearer token`
        """
        with self.accessTokenLock:
            currentDt = datetime.datetime.now()
            if (
                self.accessDtAndToken is not None
                and (currentDt - self.accessDtAndToken[0]).total_seconds() <= 3.75 * 60
            ):  # 3.75 minutes (max 5 minutes, minus some leeway)
                return f"Bearer {self.accessDtAndToken[1]}"
            try:
                resp = self._requestAccesstoken()
                if resp.status_code == 401:
                    logging.warning(
                        "The authentication server rejected the refresh token, "
                        "logging in again"
                    )
                    with self.refreshTokenLock:
                        self._refreshTokenState.dtAndToken = None
                    resp = self._requestAccesstoken()
                if resp.status_code != 200:
                    raise AuthenticationFailure(
                        f"Unable to collect an access token: {resp.text}"
                    )
                self._accessTokenState = (currentDt, resp.text)
                return f"Bearer {self.accessDtAndToken[1]}"
            except requests.Timeout as ex:
                raise AuthenticationFailure(
                    "Unable to collect an access token: "
                    "the API did not respond in time"
                ) from ex

    def close(self):
        """Log out from the API"""
        currentDt = datetime.datetime.now()
        if (
            self.refreshDtAndToken is None
            or (currentDt - self.refreshDtAndToken[0]).total_seconds()
            > 14 * 24 * 60 * 60
        ):  # 14 days
            # The refresh token did already expire, there is no reason to log out
            return
        try:
            resp = retryRequest(
                self.session.post,
                f"{self.authUrl}/auth/logout",
                authorizationHeaderFunction=self.refreshtoken,
                timeout=self.timeoutS,
                maximumRetries=self.maximumRetries,
                initialRetryDelayS=self.initialRetryDelayS,
                maximumRetryDelayS=self.maximumRetryDelayS,
                retryStatusCodes=self.retryStatusCodes,
            )
            if resp.status_code in (204, 401):
                # The refresh token was either succesfully added to the deny list,
                # or it was already invalid
                with self.accessTokenLock, self.refreshTokenLock:
                    self._refreshTokenState = _RefreshTokenState()
                    self._accessTokenState = None
            else:
                raise AuthenticationFailure(f"Unable to logout: {resp.text}")
        except requests.Timeout as ex:
            raise AuthenticationFailure(
                "Unable to logout: the API did not respond in time"
            ) from ex

    def get(self, path: str, params=None, **kwargs) -> requests.Response:
        """API GET call

        Args:
            path (str): Path relative to the apiUrl or a full url
            params (dict, optional): URL parameters. Defaults to None.

        Returns:
            requests.Response: API call response
        """
        path = (
            path
            if path.startswith("http://") or path.startswith("https://")
            else f"{self.apiUrl}{path}"
        )
        return retryRequest(
            self.session.get,
            path,
            params=params,
            **{
                "authorizationHeaderFunction": self.accesstoken,
                "timeout": self.timeoutS,
                "maximumRetries": self.maximumRetries,
                "initialRetryDelayS": self.initialRetryDelayS,
                "maximumRetryDelayS": self.maximumRetryDelayS,
                "retryStatusCodes": self.retryStatusCodes,
                **kwargs,
            },
        )

    def post(
        self, path: str, json=None, params=None, data=None, **kwargs
    ) -> requests.Response:
        """API POST call()

        Args:
            path (str): Path relative to the apiUrl or a full url
            json (dict, optional): JSON body. Defaults to None.
            params (dict, optional): URL parameters. Defaults to None.

        Returns:
            requests.Response: API call response
        """
        path = (
            path
            if path.startswith("http://") or path.startswith("https://")
            else f"{self.apiUrl}{path}"
        )
        return retryRequest(
            self.session.post,
            path,
            json=json,
            params=params,
            data=data,
            **{
                "authorizationHeaderFunction": self.accesstoken,
                "timeout": self.timeoutS,
                "maximumRetries": self.maximumRetries,
                "initialRetryDelayS": self.initialRetryDelayS,
                "maximumRetryDelayS": self.maximumRetryDelayS,
                "retryStatusCodes": self.retryStatusCodes,
                **kwargs,
            },
        )

    def put(
        self, path: str, json=None, params=None, data=None, **kwargs
    ) -> requests.Response:
        """API PUT call

        Args:
            path (str): Path relative to the apiUrl or a full url
            json (dict, optional): JSON body. Defaults to None.
            params (dict, optional): URL parameters. Defaults to None.

        Returns:
            requests.Response: API call response
        """
        path = (
            path
            if path.startswith("http://") or path.startswith("https://")
            else f"{self.apiUrl}{path}"
        )
        return retryRequest(
            self.session.put,
            path,
            json=json,
            params=params,
            data=data,
            **{
                "authorizationHeaderFunction": self.accesstoken,
                "timeout": self.timeoutS,
                "maximumRetries": self.maximumRetries,
                "initialRetryDelayS": self.initialRetryDelayS,
                "maximumRetryDelayS": self.maximumRetryDelayS,
                "retryStatusCodes": self.retryStatusCodes,
                **kwargs,
            },
        )

    def delete(self, path: str, params=None, **kwargs) -> requests.Response:
        """API DELETE call

        Args:
            path (str): Path relative to the apiUrl or a full url
            params (dict, optional): URL parameters. Defaults to None.

        Returns:
            requests.Response: API call response
        """
        path = (
            path
            if path.startswith("http://") or path.startswith("https://")
            else f"{self.apiUrl}{path}"
        )
        return retryRequest(
            self.session.delete,
            path,
            params=params,
            **{
                "authorizationHeaderFunction": self.accesstoken,
                "timeout": self.timeoutS,
                "maximumRetries": self.maximumRetries,
                "initialRetryDelayS": self.initialRetryDelayS,
                "maximumRetryDelayS": self.maximumRetryDelayS,
                "retryStatusCodes": self.retryStatusCodes,
                **kwargs,
            },
        )
