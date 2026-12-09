"""Tests of the authentication of the ApiDriver, against a stand-in for the
authentication server and the API behind it.

Run them from the root of the repository: python -m unittest discover -s tests
"""

import datetime
import json
import threading
import unittest
from typing import Callable, Optional, Union
from unittest import mock

import requests

from eniris import driver as driverModule
from eniris.driver import ApiDriver, AuthenticationFailure, LOGIN_INTERVAL_S

AUTH_URL = "https://authentication.test"
API_URL = "https://api.test"
REJECTED = (
    401,
    json.dumps(
        {"statusCode": 401, "error": "Unauthorized", "message": "INVALID_TOKEN"}
    ),
)


# What a test lets the fake server answer: a status code and a text, or an exception,
# or a function which returns one of those
Answer = Optional[Union["tuple[int, str]", Exception, Callable]]


def response(statusCode: int, text: str) -> requests.Response:
    resp = requests.Response()
    resp.status_code = statusCode
    resp._content = text.encode()  # pylint: disable=protected-access
    return resp


class FakeServer:
    """Takes the place of the requests session of a driver. It answers like the
    authentication server, which knows the refresh tokens it handed out, and like an
    API which only accepts the access tokens of that server"""

    def __init__(self):
        self.password = "secret"
        # An answer (status code, text) or an exception to give instead of the
        # normal one
        self.loginAnswer: Answer = None
        self.accesstokenAnswer: Answer = None
        self.apiAnswer: Answer = None
        self.validRefreshtokens = set()
        self.validAccesstokens = set()
        self.logins = 0
        self.renewals = 0
        self.accesstokenRequests = 0
        self.apiRequests = []
        self._lock = threading.Lock()

    def revokeRefreshtokens(self):
        self.validRefreshtokens.clear()

    def get(self, url, **kwargs):
        return self._request("GET", url, kwargs)

    def post(self, url, **kwargs):
        return self._request("POST", url, kwargs)

    def _request(self, method, url, kwargs):
        with self._lock:
            token = kwargs.get("headers", {}).get("Authorization", "")[7:]
            if url == f"{AUTH_URL}/auth/login":
                self.logins += 1
                return self._answer(self.loginAnswer, self._login, kwargs["json"])
            if url == f"{AUTH_URL}/auth/refreshtoken":
                self.renewals += 1
                return self._handOut(
                    token, f"renewed-{self.renewals}", self.validRefreshtokens
                )
            if url == f"{AUTH_URL}/auth/accesstoken":
                self.accesstokenRequests += 1
                return self._answer(
                    self.accesstokenAnswer,
                    self._handOut,
                    token,
                    f"access-{self.accesstokenRequests}",
                    self.validAccesstokens,
                )
            self.apiRequests.append((method, url))
            if token not in self.validAccesstokens:
                return response(401, "INVALID_TOKEN")
            return self._answer(self.apiAnswer, response, 200, "data")

    @staticmethod
    def _answer(answer: Answer, normalAnswer, *args):
        """The answer a test asked for, or else the normal one. A response with an
        error status counts as False, so it cannot be chosen with `or`"""
        if callable(answer):
            # Lets a test make something happen while the server answers
            answer = answer()
        if answer is None:
            return normalAnswer(*args)
        if isinstance(answer, Exception):
            raise answer
        return response(*answer)

    def _login(self, credentials):
        if credentials != {"username": "user", "password": self.password}:
            return response(401, "INVALID_CREDENTIALS")
        token = f"refresh-{self.logins}"
        self.validRefreshtokens.add(token)
        return response(200, token)

    def _handOut(self, refreshtoken, newToken, validTokens):
        if refreshtoken not in self.validRefreshtokens:
            return response(*REJECTED)
        validTokens.add(newToken)
        return response(200, newToken)


class AuthenticationTest(unittest.TestCase):
    def setUp(self):
        self.server = FakeServer()
        self.driver = self.makeDriver()
        self.nowS = 1000.0

    def makeDriver(
        self,
        username: Optional[str] = "user",
        password: Optional[str] = "secret",
        maximumRetries: int = 0,
    ) -> ApiDriver:
        return ApiDriver(
            username,  # type: ignore
            password,  # type: ignore
            authUrl=AUTH_URL,
            apiUrl=API_URL,
            maximumRetries=maximumRetries,
            session=self.server,  # type: ignore
        )

    def controlTheClock(self):
        """Let self.nowS be the time by which the driver spaces its logins"""
        patcher = mock.patch.object(
            driverModule.time, "monotonic", side_effect=lambda: self.nowS
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def patchSleep(self, sideEffect=None) -> mock.MagicMock:
        """Let the retries of the driver wait without taking time"""
        patcher = mock.patch.object(driverModule.time, "sleep", side_effect=sideEffect)
        sleep = patcher.start()
        self.addCleanup(patcher.stop)
        return sleep

    def ageAccesstoken(self):
        """Make the driver ask for a new access token at its next call"""
        stored = self.driver.accessDtAndToken
        assert stored is not None
        self.driver.accessDtAndToken = (
            stored[0] - datetime.timedelta(minutes=4),
            stored[1],
        )

    def ageRefreshtoken(self, age: datetime.timedelta):
        """Setting the token also makes the driver forget its last login, as if
        that was long ago too"""
        stored = self.driver.refreshDtAndToken
        assert stored is not None
        self.driver.refreshDtAndToken = (stored[0] - age, stored[1])

    def storedRefreshtoken(self) -> str:
        stored = self.driver.refreshDtAndToken
        assert stored is not None
        return stored[1]

    def loggedInDriverWithRevokedRefreshtoken(self):
        """A driver which worked until the server revoked its refresh token, a day
        after handing it out"""
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.server.revokeRefreshtokens()
        self.ageAccesstoken()
        self.ageRefreshtoken(datetime.timedelta(days=1))

    def assertLoginNotRepeated(self):
        with self.assertRaisesRegex(
            AuthenticationFailure, "Unable to login: the previous login "
        ):
            self.driver.accesstoken()

    def assertRejected(self, text="Unable to collect an access token: .*INVALID_TOKEN"):
        with self.assertRaisesRegex(AuthenticationFailure, text):
            self.driver.accesstoken()

    def testTokensAreReused(self):
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 1)
        self.assertEqual(self.server.accesstokenRequests, 1)
        self.assertEqual(len(self.server.apiRequests), 2)

    def testRevokedRefreshtokenIsReplacedByLoggingInAgain(self):
        self.loggedInDriverWithRevokedRefreshtoken()
        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertIn("rejected the refresh token", logs.output[0])
        self.assertEqual(self.server.logins, 2)
        self.assertEqual(self.storedRefreshtoken(), "refresh-2")
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 2)

    def testRequestIsSentOnceWhenTheRefreshtokenWasRevoked(self):
        self.loggedInDriverWithRevokedRefreshtoken()
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self.driver.post("/v1/device", json={}).text, "data")
        self.assertEqual(
            self.server.apiRequests,
            [("GET", f"{API_URL}/v1/device"), ("POST", f"{API_URL}/v1/device")],
        )

    def testFailedLoginAfterARejectedTokenIsNotRepeatedAtOnce(self):
        answers = [
            ((503, "Service Unavailable"), AuthenticationFailure),
            (requests.Timeout(), AuthenticationFailure),
            (requests.ConnectionError(), requests.ConnectionError),
        ]
        for loginAnswer, expectedError in answers:
            with self.subTest(loginAnswer=loginAnswer):
                self.setUp()
                self.controlTheClock()
                self.loggedInDriverWithRevokedRefreshtoken()
                self.server.loginAnswer = loginAnswer
                with self.assertLogs(level="WARNING"), self.assertRaises(expectedError):
                    self.driver.accesstoken()
                self.assertEqual(self.server.logins, 2)
                # The rejected token is gone: the driver is one without a token
                self.assertIsNone(self.driver.refreshDtAndToken)

                # The next calls fail without asking the server anything
                self.nowS += LOGIN_INTERVAL_S - 1
                for _ in range(3):
                    self.assertLoginNotRepeated()
                self.assertEqual(self.server.logins, 2)
                self.assertEqual(self.server.accesstokenRequests, 2)

                # Once the interval has passed, a login is tried again
                self.server.loginAnswer = None
                self.nowS += 2
                self.assertEqual(self.driver.get("/v1/device").text, "data")
                self.assertEqual(self.server.logins, 3)

    def testSlowFailedLoginIsNotFollowedByTheNextAtOnce(self):
        """The interval is counted from the end of the login: when the server does
        not answer the login in time, the calls during the next interval do not
        wait for another login"""
        self.controlTheClock()
        self.loggedInDriverWithRevokedRefreshtoken()

        def unansweredLogin():
            self.nowS += LOGIN_INTERVAL_S + 5
            return requests.Timeout()

        self.server.loginAnswer = unansweredLogin
        with self.assertLogs(level="WARNING"):
            self.assertRejected("Unable to login: the API did not respond in time")
        self.assertEqual(self.server.logins, 2)

        self.assertLoginNotRepeated()
        self.nowS += LOGIN_INTERVAL_S - 1
        self.assertLoginNotRepeated()
        self.assertEqual(self.server.logins, 2)

        self.server.loginAnswer = None
        self.nowS += 2
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 3)

    def testFirstLoginWhichFailsIsNotRepeatedAtOnce(self):
        """The same rule for a driver which never had a refresh token"""
        self.controlTheClock()
        self.server.loginAnswer = (503, "Service Unavailable")
        self.assertRejected("Unable to login: Service Unavailable")
        self.assertLoginNotRepeated()
        self.assertEqual(self.server.logins, 1)

        self.server.loginAnswer = None
        self.nowS += LOGIN_INTERVAL_S + 1
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 2)

    def testSettingTheRefreshtokenForgetsTheFailedLogin(self):
        """As when the caller of the driver wants a login to be tried again"""
        self.server.loginAnswer = (503, "Service Unavailable")
        self.assertRejected("Unable to login: Service Unavailable")
        self.assertLoginNotRepeated()
        self.server.loginAnswer = None
        self.driver.refreshDtAndToken = None
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 2)

    def testSettingTheRefreshtokenForgetsTheAccesstoken(self):
        """The access token came from the refresh token which is replaced"""
        self.driver.get("/v1/device")
        other = self.makeDriver()
        other.get("/v1/device")
        self.driver.refreshDtAndToken = other.refreshDtAndToken
        self.assertIsNone(self.driver.accessDtAndToken)
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.accesstokenRequests, 3)
        self.assertEqual(self.server.logins, 2)

    def testSettingTheCredentialsForgetsTheTokensAndTheFailedLogin(self):
        self.driver.get("/v1/device")
        self.driver.credentials = ("user", "typo")
        self.assertEqual(self.driver.credentials, ("user", "typo"))
        self.assertIsNone(self.driver.refreshDtAndToken)
        self.assertIsNone(self.driver.accessDtAndToken)
        self.assertRejected("Unable to login: INVALID_CREDENTIALS")
        self.assertLoginNotRepeated()

        self.driver.credentials = ("user", "secret")
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 3)

    def testFailedLoginForAnExpiredTokenIsNotRepeatedAtOnce(self):
        self.driver.get("/v1/device")
        self.ageAccesstoken()
        self.ageRefreshtoken(datetime.timedelta(days=14))
        self.server.loginAnswer = (503, "Service Unavailable")
        self.assertRejected("Unable to login: Service Unavailable")
        self.assertLoginNotRepeated()
        self.assertEqual(self.server.logins, 2)
        self.assertEqual(self.server.renewals, 0)

    def testLoginAfterARejectedTokenKeepsTheRetriesOfTheDriver(self):
        self.driver = self.makeDriver(maximumRetries=4)
        self.loggedInDriverWithRevokedRefreshtoken()
        self.server.loginAnswer = (503, "Service Unavailable")

        def serverRecovers(_delayS):
            self.server.loginAnswer = None

        sleep = self.patchSleep(serverRecovers)
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 3)
        sleep.assert_called_once()

    def testFirstLoginKeepsTheRetriesOfTheDriver(self):
        self.driver = self.makeDriver(maximumRetries=4)
        self.server.loginAnswer = (503, "Service Unavailable")

        def serverRecovers(_delayS):
            self.server.loginAnswer = None

        sleep = self.patchSleep(serverRecovers)
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 2)
        sleep.assert_called_once()

    def testRefusedCredentialsAreReportedAndNotTriedAtEveryCall(self):
        self.loggedInDriverWithRevokedRefreshtoken()
        self.server.password = "changed"
        with self.assertLogs(level="WARNING"):
            self.assertRejected("Unable to login: INVALID_CREDENTIALS")
        self.assertRejected("previous login failed .*INVALID_CREDENTIALS")
        self.assertEqual(self.server.logins, 2)

    def testUsernameAndPasswordStillWorkAndAreDeprecated(self):
        self.driver = self.makeDriver(username=None, password=None)
        with self.assertWarnsRegex(DeprecationWarning, "ApiDriver.username") as warned:
            self.assertIsNone(self.driver.username)
        # The warning points at the code which uses the attribute
        self.assertEqual(warned.filename, __file__)
        with self.assertWarnsRegex(DeprecationWarning, "ApiDriver.username"):
            self.driver.username = "user"
        with self.assertWarnsRegex(DeprecationWarning, "ApiDriver.password"):
            self.driver.password = "secret"
        with self.assertWarnsRegex(DeprecationWarning, "ApiDriver.password"):
            self.assertEqual(self.driver.password, "secret")
        self.assertEqual(self.driver.credentials, ("user", "secret"))
        self.assertEqual(self.driver.get("/v1/device").text, "data")

    def testOtherCredentialsAreTriedAtOnce(self):
        """A login which failed does not hold back one with another password, as
        when a user types it again"""
        self.driver = self.makeDriver(password="typo")
        self.assertRejected("Unable to login: INVALID_CREDENTIALS")
        self.assertLoginNotRepeated()
        self.driver.credentials = ("user", "secret")
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 2)

    def assertNewTokenRejectedWithoutLogin(self):
        with self.assertLogs(level="WARNING"), self.assertRaisesRegex(
            AuthenticationFailure,
            "Unable to login: the previous login was less than",
        ):
            self.driver.accesstoken()

    def testNewTokenWhichIsRejectedToo(self):
        """A server which rejects every refresh token it hands out gets one login
        per interval, however often the driver is called"""
        self.controlTheClock()
        self.loggedInDriverWithRevokedRefreshtoken()
        self.server.accesstokenAnswer = REJECTED
        with self.assertLogs(level="WARNING"):
            self.assertRejected()
        self.assertEqual(self.server.logins, 2)
        self.assertEqual(self.server.accesstokenRequests, 3)

        # The next call drops the token of that login, and does not log in
        self.assertNewTokenRejectedWithoutLogin()
        self.assertIsNone(self.driver.refreshDtAndToken)
        self.nowS += LOGIN_INTERVAL_S - 1
        for _ in range(3):
            self.assertLoginNotRepeated()
        self.assertEqual(self.server.logins, 2)
        self.assertEqual(self.server.accesstokenRequests, 4)

        self.nowS += 2
        self.assertNewTokenRejectedWithoutLogin()
        self.assertEqual(self.server.logins, 3)
        self.assertEqual(self.server.accesstokenRequests, 5)

    def testRejectionRightAfterTheFirstLoginCausesNoSecondLogin(self):
        self.server.accesstokenAnswer = REJECTED
        self.assertNewTokenRejectedWithoutLogin()
        self.assertEqual(self.server.logins, 1)
        self.assertEqual(self.server.accesstokenRequests, 1)

    def testRejectionRightAfterTheLoginForAnExpiredTokenCausesNoSecondLogin(self):
        self.driver.get("/v1/device")
        self.ageAccesstoken()
        self.ageRefreshtoken(datetime.timedelta(days=14))
        self.server.accesstokenAnswer = REJECTED
        self.assertNewTokenRejectedWithoutLogin()
        self.assertEqual(self.server.logins, 2)

    def testRejectionRightAfterARenewalCausesOneLogin(self):
        """The renewed token did not come from a login, so it is replaced at once"""
        self.driver.get("/v1/device")
        self.ageAccesstoken()
        self.ageRefreshtoken(datetime.timedelta(days=8))
        self.server.accesstokenAnswer = REJECTED
        with self.assertLogs(level="WARNING"):
            self.assertRejected()
        self.assertEqual(self.server.renewals, 1)
        self.assertEqual(self.storedRefreshtoken(), "refresh-2")
        self.assertEqual(self.server.logins, 2)
        self.assertNewTokenRejectedWithoutLogin()
        self.assertEqual(self.server.logins, 2)

    def testRevokedTokenWhichCouldNotBeRenewedIsReplaced(self):
        self.loggedInDriverWithRevokedRefreshtoken()
        self.ageRefreshtoken(datetime.timedelta(days=8))
        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertIn("Unable to renew the refresh token", logs.output[0])
        self.assertEqual(self.server.renewals, 1)
        self.assertEqual(self.server.logins, 2)

    def testOtherAnswersToTheAccesstokenRequestCauseNoLogin(self):
        self.driver.get("/v1/device")
        answers = [(400, "x"), (403, "ACCESS_DENIED"), (500, "x"), requests.Timeout()]
        for answer in answers:
            with self.subTest(answer=answer):
                self.ageAccesstoken()
                self.server.accesstokenAnswer = answer
                self.assertRejected("Unable to collect an access token")
                self.assertEqual(self.server.logins, 1)
                self.assertEqual(self.storedRefreshtoken(), "refresh-1")

    def testDriverWithoutCredentialsDoesNotLogIn(self):
        """A driver which was only given a refresh token, until it is given a
        username and password"""
        self.driver = self.makeDriver(username=None, password=None)
        yesterday = datetime.datetime.now() - datetime.timedelta(days=1)
        self.driver.refreshDtAndToken = (yesterday, "from-a-file")
        with self.assertLogs(level="WARNING"):
            self.assertRejected("Unable to login: the driver has no username")
        self.assertRejected("Unable to login: the driver has no username")
        self.assertEqual(self.server.logins, 0)
        self.assertEqual(self.server.accesstokenRequests, 1)

        self.driver.credentials = ("user", "secret")
        self.assertEqual(self.driver.get("/v1/device").text, "data")
        self.assertEqual(self.server.logins, 1)

    def testRefusalByTheApiIsReturnedWithoutLogin(self):
        self.driver.get("/v1/device")
        for statusCode in (401, 403):
            with self.subTest(statusCode=statusCode):
                self.server.apiAnswer = (statusCode, "ACCESS_DENIED")
                self.assertEqual(self.driver.get("/v1/device").status_code, statusCode)
                self.assertEqual(self.server.logins, 1)
                self.assertEqual(self.server.accesstokenRequests, 1)

    def testThreadsSharingADriverLogInOnce(self):
        self.loggedInDriverWithRevokedRefreshtoken()
        tokens = []

        def collect():
            tokens.append(self.driver.accesstoken())

        threads = [threading.Thread(target=collect) for _ in range(8)]
        with self.assertLogs(level="WARNING"):
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
        self.assertEqual(tokens, ["Bearer access-3"] * 8)
        self.assertEqual(self.server.logins, 2)


if __name__ == "__main__":
    unittest.main()
