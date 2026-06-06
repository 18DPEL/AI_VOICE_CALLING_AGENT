import requests
from requests.auth import HTTPBasicAuth
import config
import logging

logger = logging.getLogger(__name__)

class ExotelClient:
    """
    Abstraction layer for Exotel Telephony services.
    Handles dynamic outbound call connections via the Exotel REST API.
    """
    def __init__(self):
        self.api_key = getattr(config, "EXOTEL_API_KEY", "")
        self.api_token = getattr(config, "EXOTEL_API_TOKEN", "")
        self.account_sid = getattr(config, "EXOTEL_ACCOUNT_SID", "")
        self.subdomain = getattr(config, "EXOTEL_SUBDOMAIN", "api.in.exotel.com")
        self.caller_id = getattr(config, "EXOTEL_CALLER_ID", "")
        self.app_id = getattr(config, "EXOTEL_APP_ID", "")

    def initiate_call(self, to_number: str):
        """
        Initiates an outbound call from the designated virtual number (CallerId)
        and connects the customer to the Flow associated with the app_id.
        """
        self.api_key = getattr(config, "EXOTEL_API_KEY", "")
        self.api_token = getattr(config, "EXOTEL_API_TOKEN", "")
        self.account_sid = getattr(config, "EXOTEL_ACCOUNT_SID", "")
        self.subdomain = getattr(config, "EXOTEL_SUBDOMAIN", "api.in.exotel.com")
        self.caller_id = getattr(config, "EXOTEL_CALLER_ID", "")
        self.app_id = getattr(config, "EXOTEL_APP_ID", "")

        if not all([self.api_key, self.api_token, self.account_sid, self.caller_id, self.app_id]):
            logger.error("[Exotel] Credentials or app_id not fully configured in settings.")
            raise ValueError("Exotel credentials or app_id not fully configured")

        url = f"https://{self.subdomain}/v1/Accounts/{self.account_sid}/Calls/connect.json"
        
        # Build the dynamic start voice flow URL using app_id
        flow_url = f"https://{self.subdomain}/v1/Accounts/{self.account_sid}/exoml/start_voice/{self.app_id}"
        status_callback = f"{getattr(config, 'PUBLIC_URL', '')}/exotel/status"

        payload = {
            "From": to_number,
            "CallerId": self.caller_id,
            "Url": flow_url,
            "CallType": "trans",
            "StatusCallback": status_callback
        }

        logger.info(f"[Exotel] Dispatching outbound call request to {to_number} via Flow {self.app_id}...")
        response = requests.post(
            url,
            data=payload,
            auth=HTTPBasicAuth(self.api_key, self.api_token)
        )
        return response
