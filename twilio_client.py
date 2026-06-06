import requests
import os
from config import TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE_NUMBER, PUBLIC_URL, PORT

class TwilioClient:
    """
    Abstraction layer for Twilio Telephony services.
    Handles TwiML generation for WebSocket streaming and outbound call initiation.
    """
    def __init__(self):
        """
        Initializes the client using credentials from config.py.
        The base_url is used for Twilio's callback webhooks.
        """
        self.account_sid = TWILIO_ACCOUNT_SID
        self.auth_token = TWILIO_AUTH_TOKEN
        self.phone_number = TWILIO_PHONE_NUMBER
        self.base_url = PUBLIC_URL or f"http://localhost:{PORT}"

    def generate_twiml(self, host: str, protocol: str = "wss", caller_number: str = "Unknown") -> str:
        """Generate TwiML for connecting a call to the media stream."""
        stream_url = f"{protocol}://{host}/twilio/media-stream"
        return f"""<?xml version="1.0" encoding="UTF-8"?>
        <Response>
            <Say> </Say>
            <Connect>
                <Stream url="{stream_url}">
                    <Parameter name="caller_number" value="{caller_number}" />
                </Stream>
            </Connect>
        </Response>"""

    def generate_consent_twiml(self, callback_url: str) -> str:
        """Generate TwiML for asking consent."""
        return f"""<?xml version="1.0" encoding="UTF-8"?>
        <Response>
            <Gather action="{callback_url}" numDigits="1" input="dtmf speech" timeout="5">
                <Say>This call may be recorded for quality and training purposes. Do you agree? Press 1 or say Yes to continue, or press 2 or say No to decline.</Say>
            </Gather>
            <Say>We did not receive any input. Goodbye.</Say>
            <Hangup/>
        </Response>"""

    def initiate_call(self, to_number: str, request_host: str):
        """Initiate an outbound call via Twilio API."""
        if not all([self.account_sid, self.auth_token, self.phone_number]):
            raise ValueError("Twilio credentials not configured")

        twiml_url = f"{self.base_url}/outbound-twiml"
        status_callback = f"{self.base_url}/twilio/status"

        payload = {
            "To": to_number,
            "From": self.phone_number,
            "Url": twiml_url,
            "StatusCallback": status_callback
        }

        # SIP Trunking Integration
        if to_number.startswith("sip:"):
            try:
                import json
                from pathlib import Path
                settings_file = Path("settings.json")
                if settings_file.exists():
                    with open(settings_file, "r", encoding="utf-8") as f:
                        settings_data = json.load(f)
                        sip_config = settings_data.get("sip_trunking", {})
                        
                        # Add Auth Credentials
                        if sip_config.get("sip_username"):
                            payload["SipAuthUsername"] = sip_config["sip_username"]
                        if sip_config.get("sip_password"):
                            payload["SipAuthPassword"] = sip_config["sip_password"]
                            
                        # Override Caller ID
                        if sip_config.get("caller_id"):
                            payload["From"] = sip_config["caller_id"]
                            
                        # Append Custom Headers as query parameters to To URI
                        custom_headers = sip_config.get("custom_headers")
                        if custom_headers:
                            headers_list = []
                            for item in custom_headers.split(','):
                                if '=' in item:
                                    k, v = item.split('=', 1)
                                    headers_list.append(f"{k.strip()}={v.strip()}")
                            if headers_list:
                                separator = "&" if "?" in to_number else "?"
                                payload["To"] = f"{to_number}{separator}{'&'.join(headers_list)}"
            except Exception as e:
                print(f"[SIP] Error loading SIP credentials: {e}")

        response = requests.post(
            f"https://api.twilio.com/2010-04-01/Accounts/{self.account_sid}/Calls.json",
            auth=(self.account_sid, self.auth_token),
            data=payload
        )
        return response
