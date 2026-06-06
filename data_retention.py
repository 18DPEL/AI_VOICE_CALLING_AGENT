import os
import json
import glob
import re
from datetime import datetime, timedelta
from typing import Dict, Any
import logging
from config import TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN
from twilio.rest import Client

logger = logging.getLogger(__name__)

TRANSCRIPTS_DIR = "logs/transcripts"

def purge_twilio_recordings(days_old: int = 30):
    """
    Connects to Twilio and permanently deletes call recordings older than `days_old` days.
    """
    if not TWILIO_ACCOUNT_SID or not TWILIO_AUTH_TOKEN:
        logger.warning("[Retention] Twilio credentials not found. Skipping recording purge.")
        return

    logger.info(f"[Retention] Purging Twilio recordings older than {days_old} days...")
    try:
        client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
        cutoff_date = datetime.utcnow() - timedelta(days=days_old)
        
        # Twilio list filter by date created before
        recordings = client.recordings.list(date_created_before=cutoff_date)
        
        count = 0
        for recording in recordings:
            recording.delete()
            count += 1
            
        logger.info(f"[Retention] Successfully purged {count} old recordings from Twilio.")
    except Exception as e:
        logger.error(f"[Retention] Error purging recordings: {e}")

def anonymize_local_transcripts(days_old: int = 90):
    """
    Scans local JSON transcripts older than `days_old` and redacts PII using Regex.
    """
    if not os.path.exists(TRANSCRIPTS_DIR):
        return

    logger.info(f"[Retention] Anonymizing local transcripts older than {days_old} days...")
    cutoff_time = datetime.now() - timedelta(days=days_old)
    count = 0

    for filepath in glob.glob(f"{TRANSCRIPTS_DIR}/*.json"):
        try:
            # Check file modification time
            file_mtime = datetime.fromtimestamp(os.path.getmtime(filepath))
            if file_mtime > cutoff_time:
                continue # File is too new, skip

            with open(filepath, "r", encoding="utf-8") as f:
                data = json.load(f)

            if data.get("anonymized", False):
                continue # Already anonymized

            # Apply redactions
            _redact_session(data)
            data["anonymized"] = True

            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=4, ensure_ascii=False)
            
            count += 1
            logger.debug(f"[Retention] Anonymized {filepath}")
        except Exception as e:
            logger.error(f"[Retention] Failed to anonymize {filepath}: {e}")

    logger.info(f"[Retention] Successfully anonymized {count} old transcripts.")

def _redact_session(session_data: Dict[str, Any]):
    """Redacts PII from all turns in the session data."""
    # Basic PII Regex patterns
    email_pattern = re.compile(r"[\w\.-]+@[\w\.-]+\.\w+")
    phone_pattern = re.compile(r"\(?\b[0-9]{3}\)?[-.\s]?[0-9]{3}[-.\s]?[0-9]{4}\b")
    # Redact names or simple digit strings
    ssn_card_pattern = re.compile(r"\b\d{3}[-.\s]?\d{2}[-.\s]?\d{4}\b|\b\d{4}[-.\s]?\d{4}[-.\s]?\d{4}[-.\s]?\d{4}\b")

    def mask(text: str) -> str:
        if not text:
            return text
        text = email_pattern.sub("[EMAIL REDACTED]", text)
        text = phone_pattern.sub("[PHONE REDACTED]", text)
        text = ssn_card_pattern.sub("[ID REDACTED]", text)
        # Fallback mask all sequences of 4+ digits just in case
        text = re.sub(r"\b\d{4,}\b", "[NUMBER REDACTED]", text)
        return text

    for turn in session_data.get("turns", []):
        if "user_transcript" in turn:
            turn["user_transcript"] = mask(turn["user_transcript"])
        if "ai_response" in turn:
            turn["ai_response"] = mask(turn["ai_response"])

def enforce_retention_policy(recording_days: int = 30, transcript_days: int = 90):
    """Executes the full data retention pipeline."""
    logger.info("=== Starting Data Retention Enforcement ===")
    purge_twilio_recordings(days_old=recording_days)
    anonymize_local_transcripts(days_old=transcript_days)
    logger.info("=== Data Retention Enforcement Complete ===")
