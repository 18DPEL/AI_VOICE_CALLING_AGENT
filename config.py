import os
from pathlib import Path

BASE_DIR = Path(__file__).parent
# Load environment variables from .env if python-dotenv is available
try:
    from dotenv import load_dotenv
    load_dotenv(BASE_DIR / ".env")
except Exception:
    # Keep silent if dotenv isn't installed; env vars may be set elsewhere.
    pass

# API Keys from environment
OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")
if not OPENAI_API_KEY:
    print("Warning: OPENAI_API_KEY not set")

# Server Configuration
PORT = int(os.environ.get("PORT", 8080))

# Twilio & Exotel Configuration (Loaded dynamically from provider_config.json if present)
import json
from pathlib import Path

SETTINGS_FILE = Path(__file__).parent / "settings.json"

ACTIVE_PROVIDER = "twilio"
TWILIO_ACCOUNT_SID = os.environ.get("TWILIO_ACCOUNT_SID", "")
TWILIO_AUTH_TOKEN = os.environ.get("TWILIO_AUTH_TOKEN", "")
TWILIO_PHONE_NUMBER = os.environ.get("TWILIO_PHONE_NUMBER", "")

EXOTEL_API_KEY = os.environ.get("EXOTEL_API_KEY", "")
EXOTEL_API_TOKEN = os.environ.get("EXOTEL_API_TOKEN") or os.environ.get("EXOTEL_AUTH_TOKEN_PASSWORD", "")
EXOTEL_SUBDOMAIN = os.environ.get("EXOTEL_SUBDOMAIN", "api.in.exotel.com")
EXOTEL_CALLER_ID = os.environ.get("EXOTEL_CALLER_ID") or os.environ.get("VERTUAL_NUMBER", "")
EXOTEL_ACCOUNT_SID = os.environ.get("EXOTEL_ACCOUNT_SID", "")
EXOTEL_APP_ID = os.environ.get("EXOTEL_APP_ID", "")

AGENT_NUMBER = os.environ.get("AGENT_NUMBER", "+919143697034")
PUBLIC_URL = os.environ.get("PUBLIC_URL")

if SETTINGS_FILE.exists():
    try:
        with open(SETTINGS_FILE, "r") as f:
            settings_data = json.load(f)
            p_data = settings_data.get("calling_providers", {})
            ACTIVE_PROVIDER = p_data.get("active_provider", ACTIVE_PROVIDER)
            AGENT_NUMBER = p_data.get("agent_number", AGENT_NUMBER)
            
            t_data = p_data.get("twilio", {})
            TWILIO_ACCOUNT_SID = t_data.get("account_sid", TWILIO_ACCOUNT_SID)
            TWILIO_AUTH_TOKEN = t_data.get("auth_token", TWILIO_AUTH_TOKEN)
            TWILIO_PHONE_NUMBER = t_data.get("phone_number", TWILIO_PHONE_NUMBER)
            
            e_data = p_data.get("exotel", {})
            EXOTEL_API_KEY = e_data.get("api_key", EXOTEL_API_KEY)
            EXOTEL_API_TOKEN = e_data.get("api_token", EXOTEL_API_TOKEN)
            EXOTEL_SUBDOMAIN = e_data.get("subdomain", EXOTEL_SUBDOMAIN)
            EXOTEL_CALLER_ID = e_data.get("caller_id", EXOTEL_CALLER_ID)
            EXOTEL_ACCOUNT_SID = e_data.get("account_sid", EXOTEL_ACCOUNT_SID)
            EXOTEL_APP_ID = e_data.get("app_id", EXOTEL_APP_ID)
    except Exception as e:
        print(f"Error loading provider config from settings.json: {e}")

# Database Configuration
# Format: postgresql://user:password@localhost:5432/dbname
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/voice_ai_db")

# Solr Configuration
SOLR_URL = os.environ.get("SOLR_URL", "http://localhost:8983/solr")
SOLR_COLLECTION = os.environ.get("SOLR_COLLECTION", "hotel_knowledge")

# Paths
UPLOADS_DIR = BASE_DIR / "uploads"


# Ensure directories exist
for dir_path in [UPLOADS_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)

# OpenAI Realtime API
# REALTIME_MODEL = "gpt-4o-realtime-preview-2024-12-17"
REALTIME_MODEL ="gpt-realtime-mini"
DEFAULT_VOICE = "alloy"
TOPIC_BOUNDARY = os.environ.get("TOPIC_BOUNDARY", "Hotel enquiries, room bookings, pricing, and hotel services only.")
