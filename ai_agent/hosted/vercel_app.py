"""Vercel starts the public site's service here. The packager copies this file to app.py.

It starts without any settings: the page still works, and live Ask and Market say they
aren't available. The runbook lists the settings to add.
"""

import logging

from ai_agent.agent_service.provider import AnthropicStructuredLlm
from ai_agent.hosted.gold_store import GoldStore, s3_reader_from_env
from ai_agent.hosted.question_log import question_log_from_env
from ai_agent.hosted.service import create_hosted_app

# Python shows only warnings by default. The cost of each question is logged as info.
logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s %(message)s")
logging.getLogger("ai_agent.hosted").setLevel(logging.INFO)

app = create_hosted_app(
    GoldStore(s3_reader_from_env()),
    AnthropicStructuredLlm.from_env,
    question_log_from_env(),
)
