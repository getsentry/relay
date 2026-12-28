import time

import requests
from sentry_sdk.envelope import Envelope, Item, PayloadRef

from sentry_relay.auth import SecretKey

DEFAULT_USER_AGENT = "RelayIntegrationTests/1.0.0 Firefox/42.0"


class SentryLike:

    default_dsn_public_key = "31a5a894b4524f74a9a8d0e27e21ba91"

    def __init__(
        self,
        server_address,
        upstream=None,
        public_key=None,
        internal_server_address=None,
    ):
        self.server_address = server_address
        self.internal_server_address = internal_server_address or server_address
        self.upstream = upstream
        self.public_key = public_key

    def get_dsn_public_key_configs(self, project_id):
        """
        Returns the public keys configuration objects for a project.

        If the current SentryLike object does not have project_config object for the
        requested project_id but has an upstream configured fall back on the upstream

        If no upstream and no project config return None.

        """
        project_config = None
        if hasattr(self, "project_configs"):
            project_config = self.project_configs.get(project_id)

        if project_config is not None:
            return project_config["publicKeys"]

        if self.upstream is not None:
            return self.upstream.get_dsn_public_key_configs(project_id)

        return None

    def get_dsn_public_key(self, project_id, idx=0):
        """
        Returns a dsn key for a project.
        By default, it returns the first configured dsn key, if idx is specified
        it tries to return the key at the specified index.
        If the index is beyond the number of  available dsn_keys for the project it raises

        If no project exists for the requested project_id it falls back on a default_dsn_public_key
        in order not to crash sloppily written tests (maybe we should crash and fix the tests).
        """
        public_keys = self.get_dsn_public_key_configs(project_id)
        if public_keys is None:
            return self.default_dsn_public_key

        if len(public_keys) <= idx:
            raise Exception(
                "Invalid public key index:{} requested for project_id:{}".format(
                    idx, project_id
                )
            )

        key_config = public_keys[idx]

        return key_config["publicKey"]

    def get_dsn(self, project_id, index=0):
        dsn_key = self.get_dsn_public_key(project_id, index)
        host, port = self.server_address
        return f"http://{dsn_key}:@{host}:{port}/{project_id}"

    @property
    def url(self):
        return "http://{}:{}".format(*self.server_address)

    @property
    def internal_url(self):
        return "http://{}:{}".format(*self.internal_server_address)

    def get_auth_header(self, project_id, dsn_key_idx=0, dsn_key=None, version=5):
        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)
        return (
            f"Sentry sentry_version={version}, sentry_timestamp=1535376240291, "
            "sentry_client=raven-node/2.6.3, "
            f"sentry_key={dsn_key}"
        )

    def _wait(self, path, *, is_internal=False):
        backoff = 0.1
        while True:
            try:
                self.get(path, is_internal=is_internal).raise_for_status()
                break
            except Exception:
                time.sleep(backoff)
                if backoff > 10:
                    raise
                backoff *= 2

    def __repr__(self):
        return f"<{self.__class__.__name__}({repr(self.upstream)})>"

    def iter_public_keys(self):
        if self.public_key is not None:
            yield self.public_key

        if self.upstream is not None:
            if isinstance(self.upstream, tuple):
                for upstream in self.upstream:
                    yield from upstream.iter_public_keys()
            else:
                yield from self.upstream.iter_public_keys()

    def send_event(
        self,
        project_id,
        payload=None,
        headers=None,
        legacy=False,
        dsn_key_idx=0,
        dsn_key=None,
    ):
        if payload is None:
            payload = {"message": "Hello, World!"}

        if isinstance(payload, dict):
            kwargs = {"json": payload}
        elif isinstance(payload, bytes):
            kwargs = {"data": payload}
        else:
            raise ValueError(f"Invalid type {type(payload)} for payload.")

        headers = {
            "Content-Type": "application/octet-stream",
            "X-Sentry-Auth": self.get_auth_header(project_id, dsn_key_idx, dsn_key),
            **(headers or {}),
        }

        if legacy:
            url = "/api/store/"
        else:
            url = "/api/%s/store/" % project_id

        response = self.post(url, headers=headers, **kwargs)
        response.raise_for_status()
        return response.json()

    def send_nel_event(
        self,
        project_id,
        payload=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
    ):
        if payload is None:
            payload = [
                {
                    "age": 1200000,
                    "body": {
                        "elapsed_time": 37,
                        "method": "GET",
                        "phase": "application",
                        "protocol": "http/1.1",
                        "referrer": "https://example.com/nel/",
                        "sampling_fraction": 1,
                        "server_ip": "123.123.123.123",
                        "status_code": 500,
                        "type": "http.error",
                    },
                    "type": "network-error",
                    "url": "https://example.com/index.html",
                    "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/111.0.0.0 Safari/537.36",
                }
            ]

        if isinstance(payload, list):
            kwargs = {"json": payload}
        else:
            raise ValueError(f"Invalid type {type(payload)} for payload.")

        headers = {
            "Content-Type": "application/reports+json",
            **(headers or {}),
        }

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/nel/?sentry_key={dsn_key}"

        response = self.post(url, headers=headers, **kwargs)
        response.raise_for_status()

        return

    def send_browser_report(
        self,
        project_id,
        payload,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
        params=None,
    ):
        if isinstance(payload, (list, dict)):
            kwargs = {"json": payload}
        else:
            raise ValueError(f"Invalid type {type(payload)} for payload.")

        headers = {
            "Content-Type": "application/reports+json",
            **(headers or {}),
        }

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/browser/reporting/?sentry_key={dsn_key}"

        response = self.post(url, headers=headers, params=params, **kwargs)
        response.raise_for_status()

        return

    def send_otel_span(
        self,
        project_id,
        json=None,
        bytes=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
        raise_for_status=True,
    ):

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/otlp/v1/traces?sentry_key={dsn_key}"

        if json:
            headers = {
                "Content-Type": "application/json",
                **(headers or {}),
            }

            response = self.post(url, headers=headers, json=json)
        else:
            response = self.post(url, headers=headers, data=bytes)

        if raise_for_status:
            response.raise_for_status()
        return response

    def send_otel_metrics(
        self,
        project_id,
        json=None,
        bytes=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
        raise_for_status=True,
    ):

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/otlp/v1/metrics?sentry_key={dsn_key}"

        if json:
            headers = {
                "Content-Type": "application/json",
                **(headers or {}),
            }

            response = self.post(url, headers=headers, json=json)
        else:
            response = self.post(url, headers=headers, data=bytes)

        if raise_for_status:
            response.raise_for_status()
        return response

    def send_otel_logs(
        self,
        project_id,
        json=None,
        bytes=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
        raise_for_status=True,
    ):

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/otlp/v1/logs?sentry_key={dsn_key}"

        if json:
            headers = {
                "Content-Type": "application/json",
                **(headers or {}),
            }

            response = self.post(url, headers=headers, json=json)
        else:
            response = self.post(url, headers=headers, data=bytes)

        if raise_for_status:
            response.raise_for_status()
        return response

    def send_vercel_logs(
        self,
        project_id,
        data=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
    ):

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/vercel/logs?sentry_key={dsn_key}"

        response = self.post(url, headers=headers, data=data)

        response.raise_for_status()
        return response

    def send_heroku_logs(
        self,
        project_id,
        data=None,
        headers=None,
        dsn_key_idx=0,
        dsn_key=None,
    ):

        if dsn_key is None:
            dsn_key = self.get_dsn_public_key(project_id, dsn_key_idx)

        url = f"/api/{project_id}/integration/heroku/logs?sentry_key={dsn_key}"

        headers = {
            "Content-Type": "application/logplex-1",
            **(headers or {}),
        }

        response = self.post(url, headers=headers, data=data)

        response.raise_for_status()
        return response

    def send_options(self, project_id, headers=None, dsn_key_idx=0):
        headers = {
            "X-Sentry-Auth": self.get_auth_header(project_id, dsn_key_idx),
            **(headers or {}),
        }
        url = f"/api/{project_id}/store/"
        response = self.req_options(url, headers=headers)
        return response

    def send_envelope(
        self, project_id, envelope, headers=None, dsn_key_idx=0, version=5
    ):
        url = "/api/%s/envelope/" % project_id
        headers = {
            "Content-Type": "application/x-sentry-envelope",
            "X-Sentry-Auth": self.get_auth_header(
                project_id, dsn_key_idx, version=version
            ),
            **(headers or {}),
        }
        response = self.post(url, headers=headers, data=envelope.serialize())
        response.raise_for_status()
        return response

    def send_session(self, project_id, payload, item_headers=None, headers=None):
        envelope = Envelope()
        envelope.add_session(payload)
        if item_headers:
            item = envelope.items[0]
            item.headers = {**item.headers, **item_headers}
        self.send_envelope(project_id, envelope, headers=headers)

    def send_transaction(
        self,
        project_id,
        payload,
        item_headers=None,
        trace_info=None,
    ):
        envelope = Envelope()
        envelope.add_transaction(payload)
        if item_headers:
            item = envelope.items[0]
            item.headers = {**item.headers, **item_headers}

        if envelope.headers is None:
            envelope.headers = {}

        if trace_info is None:
            trace_info = {
                "trace_id": payload["contexts"]["trace"]["trace_id"],
                "public_key": self.get_dsn_public_key(project_id),
            }

        envelope.headers["trace"] = trace_info

        self.send_envelope(project_id, envelope)

    def send_replay_event(self, project_id, payload, envelope_headers=None):
        envelope = Envelope(headers=envelope_headers)
        envelope.add_item(Item(payload=PayloadRef(json=payload), type="replay_event"))
        envelope.add_item(
            Item(payload=PayloadRef(bytes=b"{}\n[]"), type="replay_recording")
        )
        self.send_envelope(project_id, envelope)

    def send_session_aggregates(self, project_id, payload, headers=None):
        envelope = Envelope()
        envelope.add_item(Item(payload=PayloadRef(json=payload), type="sessions"))
        self.send_envelope(project_id, envelope, headers=headers)

    def send_client_report(self, project_id, payload):
        envelope = Envelope()
        envelope.add_item(Item(PayloadRef(json=payload), type="client_report"))
        self.send_envelope(project_id, envelope)

    def send_user_feedback(self, project_id, payload):
        envelope = Envelope()
        envelope.add_item(Item(PayloadRef(json=payload), type="feedback"))
        self.send_envelope(project_id, envelope)

    def send_user_report(self, project_id, payload):
        envelope = Envelope()
        envelope.add_item(Item(PayloadRef(json=payload), type="user_report"))
        self.send_envelope(project_id, envelope)

    def send_metrics_buckets(self, project_id, payload, headers=None):
        envelope = Envelope()
        envelope.add_item(Item(payload=PayloadRef(json=payload), type="metric_buckets"))
        return self.send_envelope(project_id, envelope, headers=headers)

    def send_metrics_batch(self, payload):
        packed, signature = SecretKey.parse(self.secret_key).pack(payload)

        response = self.post(
            "/api/0/relays/metrics/",
            data=packed,
            headers={
                "X-Sentry-Relay-Id": self.relay_id,
                "X-Sentry-Relay-Signature": signature,
            },
        )

        response.raise_for_status()

    def send_security_report(
        self,
        project_id,
        content_type,
        payload,
        release,
        environment,
        origin=None,
        dsn_key_idx=0,
    ):
        headers = {
            "Content-Type": content_type,
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/74.0.3729.169 Safari/537.36",
        }

        if origin is not None:
            headers["Origin"] = origin

        response = self.post(
            "/api/{}/security/?sentry_key={}&sentry_release={}&sentry_environment={}".format(
                project_id,
                self.get_dsn_public_key(project_id, dsn_key_idx),
                release,
                environment,
            ),
            headers=headers,
            json=payload,
        )
        response.raise_for_status()
        return response

    def send_minidump(
        self,
        project_id,
        params=None,
        files=None,
        *,
        dsn_key_idx=0,
        raise_for_status=True,
    ):
        """
        :param project_id: the project id
        :param params: a list of tuples (param_name, param_value)
        :param files: a list of triples (param_name, file_name, file_content)
        """

        if files is not None:
            all_files = {
                name: (file_name, file_content)
                for (name, file_name, file_content) in files
            }
        else:
            all_files = {}

        if params is not None:
            for param in params:
                all_files[param[0]] = (None, param[1])

        response = self.post(
            "/api/{}/minidump/?sentry_key={}".format(
                project_id, self.get_dsn_public_key(project_id, dsn_key_idx)
            ),
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/74.0.3729.169 Safari/537.36",
            },
            files=all_files,
        )

        if raise_for_status:
            response.raise_for_status()
        return response

    def send_unreal_request(self, project_id, file_content, dsn_key_idx=0):
        """
        Sends a request to the unreal endpoint
        :param project_id: the project id
        :param file_content: the unreal file content
        """
        response = self.post(
            "/api/{}/unreal/{}/".format(
                project_id, self.get_dsn_public_key(project_id, dsn_key_idx)
            ),
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/74.0.3729.169 Safari/537.36",
            },
            data=file_content,
        )

        response.raise_for_status()
        return response

    def send_playstation_request(
        self,
        project_id,
        crash_file_content,
        crash_video_content=None,
        dsn_key_idx=0,
        raise_for_status=True,
    ):
        """
        Sends a request to the playstation endpoint
        :param project_id: the project id
        :param file_content: the unreal file content
        """
        files = {}
        if crash_video_content:
            files["upload_file_crash_video"] = (
                "crash-video.webm",
                crash_video_content,
                "video/webm",
            )

        files["upload_file_minidump"] = (
            "playstation.prosperodmp",
            crash_file_content,
            "application/octet-stream",
        )

        response = self.post(
            "/api/{}/playstation/?sentry_key={}".format(
                project_id, self.get_dsn_public_key(project_id, dsn_key_idx)
            ),
            files=files,
        )

        if raise_for_status:
            response.raise_for_status()
        return response

    def send_playstation_data_request(
        self,
        project_id,
        dsn_key_idx=0,
    ):
        response = self.post(
            "/api/{}/playstation/?sentry_key={}".format(
                project_id, self.get_dsn_public_key(project_id, dsn_key_idx)
            ),
            json={},
            headers={
                "Content-Type": "application/vnd.sce.crs.datareq-request+json; version=1",
            },
        )

        response.raise_for_status()
        return response

    def send_attachments(
        self, project_id, event_id, files, *, dsn_key_idx=0, raise_for_status=True
    ):
        files = {
            name: (file_name, file_content) for (name, file_name, file_content) in files
        }
        response = self.post(
            f"/api/{project_id}/events/{event_id}/attachments/",
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/74.0.3729.169 Safari/537.36",
                "X-Sentry-Auth": (
                    "Sentry sentry_version=5, sentry_timestamp=1535376240291, "
                    "sentry_client=raven-node/2.6.3, "
                    "sentry_key={}".format(
                        self.get_dsn_public_key(project_id, dsn_key_idx)
                    )
                ),
            },
            files=files,
        )
        if raise_for_status:
            response.raise_for_status()
        return response

    def send_check_in(
        self, project_id, slug: str, *, environment: str | None = None, **kwargs
    ) -> requests.Response:
        # The fast path requires both headers, even when the check-in has no environment.
        headers = {"slug": slug}
        payload = {
            "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
            "monitor_slug": slug,
            "status": "in_progress",
            "duration": 21.0,
        }
        if environment is not None:
            headers["environment"] = environment
            payload["environment"] = environment

        envelope = Envelope()
        envelope.add_item(
            Item(payload=PayloadRef(json=payload), headers=headers, type="check_in")
        )

        return self.send_envelope(project_id, envelope, **kwargs)

    def request(
        self, method, path, timeout=None, is_internal=False, headers=None, **kwargs
    ):
        assert path.startswith("/")

        if timeout is None:
            timeout = 10

        headers = headers or {}
        headers.setdefault("User-Agent", DEFAULT_USER_AGENT)

        url = self.url if not is_internal else self.internal_url
        return requests.request(
            method, url + path, timeout=timeout, headers=headers, **kwargs
        )

    def post(self, path, **kwargs):
        return self.request("post", path, **kwargs)

    def req_options(self, path, **kwargs):
        return self.request("options", path, **kwargs)

    def get(self, path, **kwargs):
        return self.request("get", path, **kwargs)

    def patch(self, path, **kwargs):
        return self.request("patch", path, **kwargs)
