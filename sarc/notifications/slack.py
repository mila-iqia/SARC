from __future__ import annotations

import logging
import re
import ssl
from dataclasses import dataclass
from enum import Enum
from typing import Any

import certifi
from slack_sdk import WebClient
from slack_sdk.http_retry.builtin_handlers import RateLimitErrorRetryHandler

logger = logging.getLogger(__name__)

MENTION_TOKEN = "@USERNAME"
"""Sentinel placeholder templates use for the recipient's name; dm_user
substitutes it for a real Slack mention once it has resolved a user_id."""

BUTTON_ANCHOR = "{ack_buttons}"
"""Standalone-line anchor a button-carrying template (underusage) must carry:
dm_user splits the body at this line and inserts the button blocks between
the two halves, rendering the buttons inside the body. Templates must write
it escaped (``{{ack_buttons}}``) so str.format leaves it intact; it is
stripped from the message before it goes out."""

# slack_sdk uses urllib.request, not requests/httpx, so it doesn't pick up
# certifi's CA bundle automatically. Without an explicit ssl.SSLContext,
# urlopen() falls back to the OS trust store, which can be missing/incomplete
# and cause CERTIFICATE_VERIFY_FAILED.
_SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())


class SendStatus(Enum):
    OK = "ok"
    USER_NOT_FOUND = "user_not_found"
    FAILED = "failed"


@dataclass
class SendResult:
    status: SendStatus
    detail: str = ""
    ts: str | None = None
    slack_user_id: str | None = None
    """Set on DM sends: the Slack user id the email resolved to."""
    channel: str | None = None
    """Set on DM sends: the DM channel id the message was posted to. With ts,
    identifies the message for chat.update (acknowledgement tracking)."""


class SlackClient:
    """Thin wrapper around slack_sdk.WebClient for channel posts and DMs."""

    def __init__(self, token: str) -> None:
        self._client: Any = WebClient(token=token, ssl=_SSL_CONTEXT)
        # Auto-retry HTTP 429s (sleeps for the Retry-After duration); applies to
        # every API call made through this client.
        self._client.retry_handlers.append(
            RateLimitErrorRetryHandler(max_retry_count=3)
        )

    @staticmethod
    def _preformatted_blocks(text: str) -> list[dict]:
        return [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_preformatted",
                        "elements": [{"type": "text", "text": text}],
                    }
                ],
            }
        ]

    @staticmethod
    def _mrkdwn_section(text: str) -> dict:
        return {"type": "section", "text": {"type": "mrkdwn", "text": text}}

    def _message_kwargs(self, channel: str, text: str, *, preformatted: bool) -> dict:
        kwargs: dict = {"channel": channel, "text": text}
        if preformatted:
            kwargs["blocks"] = self._preformatted_blocks(text)
        return kwargs

    def post_channel(
        self,
        channel: str,
        text: str,
        *,
        preformatted: bool = False,
        thread_ts: str | None = None,
    ) -> SendResult:
        """Post a message to a public/private channel.

        Pass thread_ts to reply in a message's thread; the returned
        SendResult carries the posted message's ts for threading follow-ups.
        """
        try:
            kwargs = self._message_kwargs(channel, text, preformatted=preformatted)
            if thread_ts is not None:
                kwargs["thread_ts"] = thread_ts
            resp = self._client.chat_postMessage(**kwargs)
            return SendResult(SendStatus.OK, ts=resp["ts"])
        except Exception as exc:
            logger.error("Slack channel post failed: %s", exc)
            return SendResult(SendStatus.FAILED, str(exc))

    def update_message(
        self, channel: str, ts: str, *, blocks: list[dict], text: str
    ) -> SendResult:
        """chat.update — replace a previously posted message's content.

        Used to turn an ack button into its confirmation state once the click
        has been recorded (SARC-802); a failure means the click is stored but
        the button stays live, which is recoverable (re-clicks are deduped).
        """
        try:
            self._client.chat_update(channel=channel, ts=ts, blocks=blocks, text=text)
            return SendResult(SendStatus.OK)
        except Exception as exc:
            logger.error("Slack message update failed for %s/%s: %s", channel, ts, exc)
            return SendResult(SendStatus.FAILED, str(exc))

    def upload_files(
        self,
        channel: str,
        files: list[tuple[str, str]],
        *,
        initial_comment: str | None = None,
        thread_ts: str | None = None,
    ) -> SendResult:
        """Upload one or more files (filename, content) to a channel.

        Pass thread_ts to upload into a message's thread, same as post_channel.
        """
        try:
            file_uploads = [
                {"filename": filename, "content": content}
                for filename, content in files
            ]
            self._client.files_upload_v2(
                channel=channel,
                file_uploads=file_uploads,
                initial_comment=initial_comment,
                thread_ts=thread_ts,
            )
            return SendResult(SendStatus.OK)
        except Exception as exc:
            logger.error("Slack file upload failed: %s", exc)
            return SendResult(SendStatus.FAILED, str(exc))

    def _button_blocks(
        self, text: str, extra_blocks: list[dict]
    ) -> tuple[str, list[dict]]:
        """(fallback text, blocks) for a button-carrying body that has the
        BUTTON_ANCHOR: the body splits into two mrkdwn sections with the
        action blocks between them — the buttons render inside the body, at
        the anchor. The anchor never appears in the fallback text."""
        before, _, after = text.partition(BUTTON_ANCHOR)
        blocks: list[dict] = []
        if before.strip():
            blocks.append(self._mrkdwn_section(before.strip()))
        blocks.extend(extra_blocks)
        if after.strip():
            blocks.append(self._mrkdwn_section(after.strip()))
        fallback = re.sub(r"\n{3,}", "\n\n", before + after).strip()
        return fallback, blocks

    def dm_user(
        self,
        email: str,
        text: str,
        *,
        preformatted: bool = False,
        extra_blocks: list[dict] | None = None,
    ) -> SendResult:
        """Send a DM to a user identified by their Slack-registered email.

        extra_blocks are Block Kit action blocks (e.g. the acknowledgement
        buttons): when the body carries the BUTTON_ANCHOR line they are
        inserted there, inside the body; otherwise they are appended after
        the body. Passing them renders the whole message as blocks — the
        body split into mrkdwn sections around the buttons, or a single
        mrkdwn section (the preformatted block when preformatted=True) —
        with blocks set, Slack renders only blocks and demotes text to the
        fallback preview.
        """
        try:
            lookup = self._client.users_lookupByEmail(email=email)
        except Exception as exc:
            err = str(exc)
            # Read the response error from SlackApiError.response.data["error"]
            response_error = getattr(getattr(exc, "response", None), "data", {}).get(
                "error", ""
            )
            if "users_not_found" in err or "users_not_found" in response_error:
                logger.warning("Slack user not found for email %s", email)
                send_status = SendStatus.USER_NOT_FOUND
            else:
                send_status = None
            logger.error("Slack users.lookupByEmail failed for %s: %s", email, exc)
            return SendResult(send_status or SendStatus.FAILED, err)

        user_id = lookup["user"]["id"]

        if MENTION_TOKEN in text:
            text = text.replace(MENTION_TOKEN, f"<@{user_id}>")
        else:
            logger.warning(
                "Mention token %r not found in DM text for %s", MENTION_TOKEN, email
            )

        try:
            conv = self._client.conversations_open(users=[user_id])
            channel_id = conv["channel"]["id"]
            anchored = bool(extra_blocks) and BUTTON_ANCHOR in text
            if anchored:
                text, blocks = self._button_blocks(text, list(extra_blocks))
            kwargs = self._message_kwargs(channel_id, text, preformatted=preformatted)
            if extra_blocks:
                if anchored:
                    kwargs["blocks"] = blocks
                else:
                    # No anchor in the body (template predates it): degrade
                    # to the legacy layout — buttons appended after the body.
                    logger.warning(
                        "Button anchor %r missing from message body; appending "
                        "the button blocks after it instead of inside the body",
                        BUTTON_ANCHOR,
                    )
                    body_blocks = list(kwargs.get("blocks") or []) or [
                        self._mrkdwn_section(text)
                    ]
                    kwargs["blocks"] = [*body_blocks, *extra_blocks]
            resp = self._client.chat_postMessage(**kwargs)
            return SendResult(
                SendStatus.OK, ts=resp["ts"], slack_user_id=user_id, channel=channel_id
            )
        except Exception as exc:
            logger.error("Slack DM failed for %s (%s): %s", email, user_id, exc)
            return SendResult(SendStatus.FAILED, str(exc))
