import os
import sys

# Reconfigure stdout/stderr to UTF-8 to prevent UnicodeEncodeError on Windows
try:
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')
except Exception:
    pass

import uuid
import asyncio
import traceback
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect, File, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.templating import Jinja2Templates
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import requests
import config

from config import PORT, UPLOADS_DIR
from document_processor import DocumentProcessor
from realtime_handler import TwilioCallHandler
from brain import Brain
from twilio_client import TwilioClient
import re
from urllib.parse import unquote, quote
from query import query_tool
def parse_db_url(url: str):
    """Parses a postgresql:// URL into its components."""
    # Pattern: postgresql://user:pass@host:port/dbname
    pattern = r"postgresql://(?P<user>[^:]+):(?P<password>[^@]+)@(?P<host>[^:/]+)(?::(?P<port>\d+))?/(?P<name>.+)"
    match = re.match(pattern, url)
    if match:
        d = match.groupdict()
        return {
            "user": unquote(d['user']),
            "password": unquote(d['password']),
            "host": d['host'],
            "port": d['port'] or "5432",
            "name": d['name']
        }
    return {"user": "", "password": "", "host": "localhost", "port": "5432", "name": ""}

# ==================== GLOBAL STATE ====================
SETTINGS_FILE = Path("settings.json")
PERSONA_FILE = Path("persona_config.json")
SYSTEM_FILE = Path("system_config.json")
CLIENT_DB_FILE = Path("client_db_config.json")

brain = Brain(agent_name="Aria", description="A helpful AI assistant")
twilio_client = TwilioClient()
CURRENT_VOICE = "alloy"

from contextlib import asynccontextmanager

import logging

# Setup Logger
logger = logging.getLogger("uvicorn")

# ==================== STARTUP / LIFESPAN ====================

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Modern startup/shutdown logic for FastAPI"""
    logger.info("🚀 Server starting up...")
    
    # 1. Load Persistent Settings
    load_settings()
    
    # 3. Initialize Solr Schema
    try:
        import solr_client
        solr_client.init_solr_schema()      
        # Note: solr_client also needs to be updated to use logger for its prints
    except Exception as e:
        logger.error(f"⚠️ Solr initialization failed: {e}")
    # 4. Perform Full Sync in Background (to avoid blocking startup)
    print("--- Scheduling Full System Reset and Sync (Background) ---")
    import threading
    threading.Thread(target=query_tool.full_reset_and_sync).start()
    
    # 5. Start Data Retention Scheduler
    async def retention_loop():
        from data_retention import enforce_retention_policy
        while True:
            try:
                # Default settings: 30 days for recordings, 90 days for transcripts
                await asyncio.to_thread(enforce_retention_policy, 30, 90)
            except Exception as e:
                logger.error(f"Retention loop error: {e}")
            await asyncio.sleep(86400) # 24 hours
            
    asyncio.create_task(retention_loop())
    
    logger.info("🦾 Voice AI Agent is ready!")
    yield
    logger.info("🛑 Server shutting down...")

# ==================== APP INITIALIZATION ====================
app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
templates = Jinja2Templates(directory="templates")

def render_template(request: Request, name: str, context: dict = None):
    if context is None:
        context = {}
    try:
        return templates.TemplateResponse(
            request=request,
            name=name,
            context=context
        )
    except TypeError:
        legacy_context = {"request": request}
        legacy_context.update(context)
        return templates.TemplateResponse(
            name=name,
            context=legacy_context
        )

def load_settings():
    global CURRENT_VOICE
    
    # 1. Migrate old config files if settings.json is missing or not yet structured
    needs_migration = True
    if SETTINGS_FILE.exists():
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                current_data = json.load(f)
                if isinstance(current_data, dict) and "persona" in current_data:
                    needs_migration = False
        except Exception:
            pass

    if needs_migration:
        migrated_data = {
            "persona": {},
            "business_hours": {
                "business_hours_start": "09:00 AM",
                "business_hours_end": "06:00 PM",
                "working_days": [0, 1, 2, 3, 4]
            },
            "system_infrastructure": {},
            "client_database": {},
            "calling_providers": {
                "active_provider": "twilio",
                "agent_number": "+919143697034",
                "twilio": {},
                "exotel": {}
            }
        }
        
        if PERSONA_FILE.exists():
            try:
                with open(PERSONA_FILE, "r", encoding="utf-8") as f:
                    p = json.load(f)
                    migrated_data["persona"] = p
                    migrated_data["business_hours"]["business_hours_start"] = p.get("business_hours_start", "09:00")
                    migrated_data["business_hours"]["business_hours_end"] = p.get("business_hours_end", "18:00")
                    migrated_data["business_hours"]["working_days"] = p.get("working_days", [0, 1, 2, 3, 4])
                    # Remove duplicate business hours keys from persona block
                    for k in ["business_hours_start", "business_hours_end", "working_days"]:
                        migrated_data["persona"].pop(k, None)
            except Exception:
                pass
                
        if SYSTEM_FILE.exists():
            try:
                with open(SYSTEM_FILE, "r", encoding="utf-8") as f:
                    migrated_data["system_infrastructure"] = json.load(f)
            except Exception:
                pass
                
        if CLIENT_DB_FILE.exists():
            try:
                with open(CLIENT_DB_FILE, "r", encoding="utf-8") as f:
                    migrated_data["client_database"] = json.load(f)
            except Exception:
                pass
                
        provider_old = Path("provider_config.json")
        if provider_old.exists():
            try:
                with open(provider_old, "r", encoding="utf-8") as f:
                    migrated_data["calling_providers"] = json.load(f)
            except Exception:
                pass
                
        try:
            with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
                json.dump(migrated_data, f, indent=4)
            logger.info("✅ Migrated existing config files to central settings.json")
        except Exception as e:
            logger.error(f"Failed to create settings.json: {e}")

    # 2. Load from settings.json
    if SETTINGS_FILE.exists():
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                settings_data = json.load(f)
                
            # Ensure custom_intents is removed and search_knowledge_base exists
            settings_changed = False
            if "custom_intents" in settings_data:
                del settings_data["custom_intents"]
                settings_changed = True
            if "search_knowledge_base" not in settings_data:
                settings_data["search_knowledge_base"] = "the hotel, rooms, availability, or bookings"
                settings_changed = True
            if settings_changed:
                try:
                    with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
                        json.dump(settings_data, f, indent=4)
                except Exception as e:
                    logger.error(f"Failed to update settings.json on startup: {e}")
                
            # Load Persona
            p_data = settings_data.get("persona", {})
            brain.update_persona(
                agent_name=p_data.get("agent_name", "Aria"),
                description=p_data.get("description", "A helpful AI assistant"),
                greeting=p_data.get("greeting", "Hello! How can I help you today?"),
                style=p_data.get("style", "Professional"),
                tone=p_data.get("tone", "Friendly"),
                topic_boundary=p_data.get("topic_boundary", "hotel enquiries and company enquires only"),
                language=p_data.get("language", "English"),
                languages=p_data.get("languages", [p_data.get("language", "English")])
            )
            CURRENT_VOICE = p_data.get("voice", "alloy")
            
            # Load System Infrastructure
            sys_data = settings_data.get("system_infrastructure", {})
            db_url = sys_data.get("database_url")
            if db_url:
                from connector import update_db_url
                update_db_url(db_url)
                
            solr_url = sys_data.get("solr_url")
            solr_collection = sys_data.get("solr_collection")
            import config
            if solr_url: config.SOLR_URL = solr_url
            if solr_collection: config.SOLR_COLLECTION = solr_collection
            
            # Load Client DB
            from query import query_tool
            query_tool.load_client_config()
            
            # Load Combined KB Knowledge from files
            try:
                combined_text = DocumentProcessor.rebuild_kb_knowledge_txt()
                brain.update_knowledge(combined_text)
            except Exception as kbe:
                logger.error(f"Failed to load combined KB knowledge on startup: {kbe}")
            
            logger.info("✅ Central settings loaded from settings.json")
        except Exception as e:
            logger.error(f"Error loading settings from settings.json: {e}")

# ==================== WEB ROUTES ====================

@app.get('/', response_class=HTMLResponse)

async def index(request: Request):
    """
    Main Landing Dashboard. 
    Shows the current status of the knowledge base and agent settings.
    """
    return render_template(
        request=request,
        name="dashboard.html",
        context={
            "knowledge_active": bool(brain.knowledge),
            "voice": CURRENT_VOICE
        }
    )

@app.get('/analytics', response_class=HTMLResponse)
async def analytics_page(request: Request):
    """
    Analytics Dashboard.
    """
    return render_template(
        request=request,
        name="analytics.html"
    )

@app.get('/history', response_class=HTMLResponse)
async def history_page(request: Request):
    """
    Call Logs History Page.
    """
    return render_template(
        request=request,
        name="history.html"
    )

@app.get('/api/history')
async def get_history(request: Request):
    """
    API to fetch all call logs from PostgreSQL database with filtering.
    """
    from connector import get_db_session
    from sqlalchemy import text
    import call_logger
    
    call_logger.init_db()
    
    start_date = request.query_params.get("start_date")
    end_date = request.query_params.get("end_date")
    layer = request.query_params.get("layer")
    outcome = request.query_params.get("outcome")
    sentiment = request.query_params.get("sentiment")
    search = request.query_params.get("search")
    
    session = get_db_session()
    where_clauses = []
    params = {}
    
    if start_date:
        where_clauses.append("date >= :start_date")
        params["start_date"] = start_date
    if end_date:
        where_clauses.append("date <= :end_date")
        params["end_date"] = end_date
    if layer:
        where_clauses.append("data_sources LIKE :layer")
        params["layer"] = f"%{layer}%"
    if outcome:
        where_clauses.append("outcome = :outcome")
        params["outcome"] = outcome
    if sentiment:
        where_clauses.append("sentiment = :sentiment")
        params["sentiment"] = sentiment
    if search:
        where_clauses.append("(call_sid LIKE :search OR caller_number LIKE :search OR caller_email LIKE :search OR tool_calls LIKE :search)")
        params["search"] = f"%{search}%"
        
    where_sql = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
    
    try:
        query = text(f"""
            SELECT id, call_sid, stream_sid, caller_number, caller_email, date, start_time, end_time, 
                   duration, transcript, tool_calls, data_sources, layer_ids, outcome, 
                   confidence_scores, off_topic_count, sentiment, user_turns, ai_responses 
            FROM calls
            {where_sql}
            ORDER BY id DESC
        """)
        result = session.execute(query, params)
        rows = result.fetchall()
        
        calls = []
        for r in rows:
            calls.append({
                "id": r[0],
                "call_sid": r[1],
                "stream_sid": r[2],
                "caller_number": r[3],
                "caller_email": r[4],
                "date": r[5],
                "start_time": r[6],
                "end_time": r[7],
                "duration": r[8],
                "transcript": r[9],
                "tool_calls": r[10],
                "data_sources": r[11],
                "layer_ids": r[12],
                "outcome": r[13],
                "confidence_scores": r[14],
                "off_topic_count": r[15],
                "sentiment": r[16],
                "user_turns": r[17],
                "ai_responses": r[18]
            })
        return calls
    except Exception as e:
        logger.error(f"PostgreSQL fetch history failed: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})
    finally:
        session.close()

@app.get('/api/stats')
async def get_stats(request: Request):
    """
    API to fetch statistics from PostgreSQL database with filters.
    """
    from connector import get_db_session
    from sqlalchemy import text
    import call_logger
    
    # Ensure tables exist
    call_logger.init_db()
        
    # Get query params
    start_date = request.query_params.get("start_date")
    end_date = request.query_params.get("end_date")
    layer = request.query_params.get("layer")
    confidence_tier = request.query_params.get("confidence")
    
    session = get_db_session()
    
    # Build WHERE clause for basic filters
    where_clauses = []
    params = {}
    
    if start_date:
        where_clauses.append("date >= :start_date")
        params["start_date"] = start_date
    if end_date:
        where_clauses.append("date <= :end_date")
        params["end_date"] = end_date
    if layer:
        where_clauses.append("data_sources LIKE :layer")
        params["layer"] = f"%{layer}%"
        
    where_sql = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
    
    try:
        # Fetch rows
        query = text(f"SELECT tool_calls, confidence_scores, data_sources, outcome, date, off_topic_count, sentiment FROM calls{where_sql}")
        result = session.execute(query, params)
        rows = result.fetchall()
    except Exception as e:
        logger.error(f"PostgreSQL query failed: {e}")
        rows = []
    finally:
        session.close()
    
    # Process data in Python
    total_calls = 0
    escalations = 0
    all_intents = []
    all_scores = []
    trends = {}
    off_topic_calls = 0
    sentiment_counts = {"Positive": 0, "Neutral": 0, "Negative": 0}
    layer_counts = {}
    
    for row in rows:
        tool_calls_str, scores_str, sources_str, outcome, date_val, off_topic_count, sentiment = row
        
        # Calculate avg confidence for this call
        avg_score = 0
        if scores_str:
            scores = [float(s) for s in scores_str.split(",") if s]
            avg_score = sum(scores) / len(scores) if scores else 0
            
        # Apply Confidence Tier filter in Python
        if confidence_tier == "high" and avg_score < 0.7:
            continue
        if confidence_tier == "low" and avg_score >= 0.5:
            continue
            
        total_calls += 1
        
        if outcome == "Escalated":
            escalations += 1
            
        if tool_calls_str:
            all_intents.extend(tool_calls_str.split(","))
            
        if scores_str:
            all_scores.extend([float(s) for s in scores_str.split(",") if s])
            
        date = date_val if date_val else "Unknown"
        trends[date] = trends.get(date, 0) + 1
        
        if off_topic_count and off_topic_count > 0:
            off_topic_calls += 1
            
        if sentiment and sentiment in sentiment_counts:
            sentiment_counts[sentiment] += 1
            
        if sources_str:
            for s in sources_str.split(","):
                if s:
                    layer_counts[s] = layer_counts.get(s, 0) + 1
                    
    # Calculations
    escalation_rate = (escalations / total_calls * 100) if total_calls > 0 else 0
    off_topic_rate = (off_topic_calls / total_calls * 100) if total_calls > 0 else 0
    avg_confidence = (sum(all_scores) / len(all_scores)) if all_scores else 0
    
    from collections import Counter
    top_intents = Counter(all_intents).most_common(5)
    
    return {
        "total_calls": total_calls,
        "escalation_rate": round(escalation_rate, 2),
        "off_topic_rate": round(off_topic_rate, 2),
        "avg_confidence": round(avg_confidence, 2),
        "top_intents": [{"intent": k, "tool_call": k, "count": v} for k, v in top_intents],
        "trends": [{"date": k, "count": v} for k, v in sorted(trends.items())],
        "sentiment": sentiment_counts,
        "layers": [{"layer": k, "count": v} for k, v in layer_counts.items()]
    }

@app.get('/settings', response_class=HTMLResponse)
async def settings_page(request: Request):
    """
    Agent Configuration UI.
    Now loads data from the unified settings.json file.
    """
    settings_data = {}
    if SETTINGS_FILE.exists():
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                settings_data = json.load(f)
        except Exception as e:
            logger.error(f"Error loading settings.json in settings_page: {e}")
            
    api_connectors_raw = ""
    try:
        with open("api_connectors.json", "r", encoding="utf-8") as f:
            api_connectors_raw = f.read()
    except Exception as e:
        logger.error(f"Error loading api_connectors.json in settings_page: {e}")
            
    persona = settings_data.get("persona", {})
    business_hours = settings_data.get("business_hours", {})
    system_infra = settings_data.get("system_infrastructure", {})
    client_db = settings_data.get("client_database", {})
    provider_config = settings_data.get("calling_providers", {})
    
    from config import SOLR_URL, SOLR_COLLECTION
    from connector import _current_db_url
    import config
    search_knowledge_base = settings_data.get("search_knowledge_base", "the hotel, rooms, availability, or bookings")
    
    sip_config = settings_data.get("sip_trunking", {
        "enabled": False,
        "sip_uri": "",
        "sip_username": "",
        "sip_password": "",
        "caller_id": "",
        "custom_headers": ""
    })
    
    return render_template(
        request=request,
        name="settings.html",
        context={
            "api_connectors_raw": api_connectors_raw,
            "sip_config": sip_config,
            "search_knowledge_base": search_knowledge_base,
            "agent_name": persona.get("agent_name", brain.agent_name),
            "description": persona.get("description", brain.description),
            "greeting": persona.get("greeting", brain.greeting),
            "style": persona.get("style", brain.style),
            "tone": persona.get("tone", brain.tone),
            "language": persona.get("language", brain.language),
            "languages": persona.get("languages", getattr(brain, "languages", [brain.language])),
            "voice": persona.get("voice", CURRENT_VOICE),
            "topic_boundary": persona.get("topic_boundary", brain.topic_boundary),
            "off_topic_limit": persona.get("off_topic_limit", 2),
            
            "business_hours_start": business_hours.get("business_hours_start", "09:00 AM"),
            "business_hours_end": business_hours.get("business_hours_end", "06:00 PM"),
            "working_days": business_hours.get("working_days", [0, 1, 2, 3, 4]),
            
            "system_db_url": system_infra.get("database_url", _current_db_url),
            "solr_url": system_infra.get("solr_url", SOLR_URL),
            "solr_collection": system_infra.get("solr_collection", SOLR_COLLECTION),
            
            "client_db": client_db,
            
            "provider_config": {
                "active_provider": provider_config.get("active_provider", getattr(config, "ACTIVE_PROVIDER", "twilio")),
                "agent_number": provider_config.get("agent_number", getattr(config, "AGENT_NUMBER", "")),
                "twilio": {
                    "account_sid": provider_config.get("twilio", {}).get("account_sid", getattr(config, "TWILIO_ACCOUNT_SID", "")),
                    "auth_token": provider_config.get("twilio", {}).get("auth_token", getattr(config, "TWILIO_AUTH_TOKEN", "")),
                    "phone_number": provider_config.get("twilio", {}).get("phone_number", getattr(config, "TWILIO_PHONE_NUMBER", ""))
                },
                "exotel": {
                    "api_key": provider_config.get("exotel", {}).get("api_key", getattr(config, "EXOTEL_API_KEY", "")),
                    "api_token": provider_config.get("exotel", {}).get("api_token", getattr(config, "EXOTEL_API_TOKEN", "")),
                    "subdomain": provider_config.get("exotel", {}).get("subdomain", getattr(config, "EXOTEL_SUBDOMAIN", "api.in.exotel.com")),
                    "caller_id": provider_config.get("exotel", {}).get("caller_id", getattr(config, "EXOTEL_CALLER_ID", "")),
                    "account_sid": provider_config.get("exotel", {}).get("account_sid", getattr(config, "EXOTEL_ACCOUNT_SID", "")),
                    "app_id": provider_config.get("exotel", {}).get("app_id", getattr(config, "EXOTEL_APP_ID", ""))
                }
            }
        }
    )

@app.post('/api/settings')
async def update_settings(request: Request):
    """Update settings API - section-by-section saving to settings.json"""
    global CURRENT_VOICE
    try:
        data = await request.json()
        section = data.get("section")
        section_data = data.get("data", {})
        
        if not section:
            return JSONResponse(status_code=400, content={"error": "Missing section key in request payload"})
            
        settings_data = {}
        if SETTINGS_FILE.exists():
            try:
                with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                    settings_data = json.load(f)
            except Exception:
                pass
                
        if section == "persona":
            # Update the in-memory brain persona
            selected_languages = section_data.get("languages", [section_data.get("language", "English")])
            primary_language = selected_languages[0] if selected_languages else "English"
            brain.update_persona(
                agent_name=section_data.get("agent_name", brain.agent_name),
                description=section_data.get("description", brain.description),
                greeting=section_data.get("greeting", brain.greeting),
                style=section_data.get("style", brain.style),
                tone=section_data.get("tone", brain.tone),
                topic_boundary=section_data.get("topic_boundary", brain.topic_boundary),
                language=primary_language,
                languages=selected_languages
            )
            CURRENT_VOICE = section_data.get("voice", CURRENT_VOICE)
            
            # Merge with existing persona to preserve topic boundaries etc.
            existing_p = settings_data.get("persona", {})
            existing_p.update(section_data)
            settings_data["persona"] = existing_p
            
            # Save search knowledge base to root
            settings_data["search_knowledge_base"] = section_data.get("search_knowledge_base", "the hotel, rooms, availability, or bookings")
            
        elif section == "business_hours":
            settings_data["business_hours"] = section_data
            
        elif section == "system_infrastructure":
            system_db_url = section_data.get("system_db_url")
            solr_url = section_data.get("solr_url")
            solr_collection = section_data.get("solr_collection")
            
            if system_db_url:
                from connector import update_db_url
                update_db_url(system_db_url)
                
            import config
            if solr_url: config.SOLR_URL = solr_url
            if solr_collection: config.SOLR_COLLECTION = solr_collection
            
            settings_data["system_infrastructure"] = {
                "database_url": system_db_url,
                "solr_url": solr_url,
                "solr_collection": solr_collection
            }
            
        elif section == "client_database":
            settings_data["client_database"] = section_data
            # reload client DB config in query_tool
            from query import query_tool
            query_tool.load_client_config()
            
        elif section == "sync_questions":
            if "client_database" not in settings_data:
                settings_data["client_database"] = {}
            settings_data["client_database"]["questions"] = section_data.get("questions", [])
            # reload client DB config in query_tool
            from query import query_tool
            query_tool.load_client_config()
            
        elif section == "calling_providers":
            settings_data["calling_providers"] = section_data
            
            import config
            config.ACTIVE_PROVIDER = section_data.get("active_provider", config.ACTIVE_PROVIDER)
            config.AGENT_NUMBER = section_data.get("agent_number", config.AGENT_NUMBER)
            t_data = section_data.get("twilio", {})
            config.TWILIO_ACCOUNT_SID = t_data.get("account_sid", config.TWILIO_ACCOUNT_SID)
            config.TWILIO_AUTH_TOKEN = t_data.get("auth_token", config.TWILIO_AUTH_TOKEN)
            config.TWILIO_PHONE_NUMBER = t_data.get("phone_number", config.TWILIO_PHONE_NUMBER)
            
            e_data = section_data.get("exotel", {})
            config.EXOTEL_API_KEY = e_data.get("api_key", config.EXOTEL_API_KEY)
            config.EXOTEL_API_TOKEN = e_data.get("api_token", config.EXOTEL_API_TOKEN)
            config.EXOTEL_SUBDOMAIN = e_data.get("subdomain", config.EXOTEL_SUBDOMAIN)
            config.EXOTEL_CALLER_ID = e_data.get("caller_id", config.EXOTEL_CALLER_ID)
            config.EXOTEL_ACCOUNT_SID = e_data.get("account_sid", config.EXOTEL_ACCOUNT_SID)
            config.EXOTEL_APP_ID = e_data.get("app_id", config.EXOTEL_APP_ID)
            
        elif section == "sip_trunking":
            settings_data["sip_trunking"] = section_data
            

            
        elif section == "api_connectors":
            # Save raw json content back to api_connectors.json
            raw_json = section_data.get("raw_json", "{}")
            # Parse it first to validate
            try:
                json.loads(raw_json)
            except Exception as pe:
                raise Exception(f"Invalid JSON format: {pe}")
                
            with open("api_connectors.json", "w", encoding="utf-8") as f:
                f.write(raw_json)
            
            # Since this is saved in api_connectors.json, we don't need to write to settings_data.
            # We return early to avoid rewriting settings_data to settings.json
            return {"status": "success", "message": "API Connectors configuration saved successfully."}
            
        # Write to settings.json
        with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(settings_data, f, indent=4)
            
        display_name = section.replace("_", " ").title()
        return {"status": "success", "message": f"{display_name} saved successfully."}
    except Exception as e:
        logger.error(f"Settings Update Failed: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})

@app.post('/api/upload')
async def upload_pdf(pdf: UploadFile = File(...)):
    """Upload a PDF and update the global knowledge base"""
    if not pdf or not pdf.filename:
        return JSONResponse({"error": "No file selected"}, status_code=400)
    
    try:
        # Save temp file
        temp_path = Path("uploads") / pdf.filename
        temp_path.parent.mkdir(exist_ok=True)
        with open(temp_path, "wb") as f:
            f.write(await pdf.read())
        
        # 4. Extract text
        text = DocumentProcessor.extract_text(temp_path)
        if not text:
            return JSONResponse({"error": "Could not extract text from file"}, status_code=400)
        
        # 5. Rebuild the combined KB text file and load it into brain memory
        combined_text = DocumentProcessor.rebuild_kb_knowledge_txt()
        brain.update_knowledge(combined_text)
        
        return {
            "message": "Knowledge processed successfully",
            "filename": pdf.filename,
            "length": len(text)
        }
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

@app.get('/api/documents')
async def list_documents():
    """List all uploaded/indexed documents"""
    if not UPLOADS_DIR.exists():
        return []
    
    files = []
    for f in UPLOADS_DIR.iterdir():
        if f.is_file():
            files.append({
                "name": f.name,
                "size": f.stat().st_size,
                "modified": f.stat().st_mtime
            })
    return files

@app.delete('/api/knowledge/{filename}')
async def delete_knowledge(filename: str):
    """Delete a document's knowledge from all databases"""
    try:
        from vector_store import clear_knowledge
        
        # 1. Clear from Databases (Solr & PG)
        clear_knowledge(filename)
        
        # 2. Delete physical file
        file_path = UPLOADS_DIR / filename
        if file_path.exists():
            file_path.unlink()
            
        # 3. Rebuild combined knowledge text
        combined_text = DocumentProcessor.rebuild_kb_knowledge_txt()
        brain.update_knowledge(combined_text)
            
        return {"message": f"Successfully deleted {filename}"}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

@app.post('/api/admin/purge')
async def trigger_manual_purge(request: Request):
    """Admin endpoint to manually trigger data retention policies"""
    try:
        data = await request.json()
        recording_days = data.get("recording_days", 30)
        transcript_days = data.get("transcript_days", 90)
        
        from data_retention import enforce_retention_policy
        import asyncio
        await asyncio.to_thread(enforce_retention_policy, recording_days, transcript_days)
        return {
            "status": "success", 
            "message": f"Retention enforced: purged recordings older than {recording_days} days and anonymized transcripts older than {transcript_days} days."
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})

# ==================== TWILIO WEBSOCKET ====================

_active_call_handlers: dict[str, TwilioCallHandler] = {}

@app.websocket('/twilio/media-stream')
async def twilio_media_stream(websocket: WebSocket):
    """
    Primary WebSocket Bridge.
    This endpoint is called by Twilio to start the audio stream.
    It initializes a TwilioCallHandler which bridges the audio to OpenAI.
    """
    await websocket.accept()
    logger.info("🔌 Twilio WebSocket connected")

    call_id = str(uuid.uuid4())[:12]
    handler = TwilioCallHandler(
        system_prompt=brain.get_system_prompt(),
        greeting=brain.greeting,
        voice=CURRENT_VOICE,
        provider="twilio",
        brain=brain
    )
    _active_call_handlers[call_id] = handler

    try:
        await handler.run(websocket)
    except WebSocketDisconnect:
        logger.info(f"🔌 WebSocket disconnected normally for {call_id}")
    except Exception as e:
        logger.error(f"❌ Handler error for call {call_id}: {e}")
        logger.error(traceback.format_exc())
    finally:
        _active_call_handlers.pop(call_id, None)
        logger.info(f"✅ WebSocket closed for {call_id}")
@app.websocket('/exotel/media-stream')
async def exotel_media_stream(websocket: WebSocket):
    """
    WebSocket Bridge for Exotel.
    This endpoint is called by Exotel's Voicebot/Stream applet.
    It initializes a TwilioCallHandler configured with provider="exotel"
    which bridges raw 16-bit Linear PCM audio to OpenAI.
    """
    await websocket.accept()
    print("\n🔌 Exotel WebSocket connected")

    call_id = str(uuid.uuid4())[:12]
    handler = TwilioCallHandler(
        system_prompt=brain.get_system_prompt(),
        greeting=brain.greeting,
        voice=CURRENT_VOICE,
        provider="exotel",
        brain=brain
    )
    _active_call_handlers[call_id] = handler

    try:
        await handler.run(websocket)
    except WebSocketDisconnect:
        print(f"🔌 Exotel WebSocket disconnected normally for {call_id}")
    except Exception as e:
        print(f"❌ Exotel Handler error for call {call_id}: {e}")
        traceback.print_exc()
    finally:
        _active_call_handlers.pop(call_id, None)
        print(f"✅ Exotel WebSocket closed for {call_id}")

# ==================== TELEPHONY ROUTES ====================

@app.api_route('/incoming-call', methods=['GET', 'POST'])
async def incoming_call(request: Request):
    """Twilio TwiML for incoming calls"""
    form_data = await request.form()
    caller_number = form_data.get("From", "Unknown")
    call_sid = form_data.get("CallSid")

    if call_sid:
        import call_logger
        call_logger.log_call_event(call_sid, "twilio", "incoming", f"Incoming call from {caller_number}")
        
    host = request.url.hostname
    if request.url.port:
        host += f":{request.url.port}"
    
    protocol = os.environ.get('WEBSOCKET_PROTOCOL', 'wss')
    callback_url = f"{request.url.scheme}://{host}/twilio/consent?caller_number={quote(caller_number)}"
    twiml = twilio_client.generate_consent_twiml(callback_url)
    return Response(content=twiml, media_type='text/xml')

@app.api_route('/outbound-twiml', methods=['GET', 'POST'])
async def outbound_twiml(request: Request):
    """TwiML for outbound calls - simple bridge"""
    print(f"DEBUG: /outbound-twiml hit! Method: {request.method}")
    form_data = await request.form()
    caller_number = form_data.get("To", "Unknown") # For outbound, the user is the 'To' number
    
    host = request.url.hostname
    if request.url.port:
        host += f":{request.url.port}"
    
    protocol = os.environ.get('WEBSOCKET_PROTOCOL', 'wss')
    callback_url = f"{request.url.scheme}://{host}/twilio/consent?caller_number={quote(caller_number)}"
    twiml = twilio_client.generate_consent_twiml(callback_url)
    return Response(content=twiml, media_type='text/xml')

@app.post('/twilio/consent')
async def twilio_consent(request: Request):
    """Handle consent response from Twilio"""
    form_data = await request.form()
    digits = form_data.get("Digits")
    speech_result = form_data.get("SpeechResult", "").lower()
    caller_number = request.query_params.get("caller_number", "Unknown")
    
    host = request.url.hostname
    if request.url.port:
        host += f":{request.url.port}"
    protocol = os.environ.get('WEBSOCKET_PROTOCOL', 'wss')
    
    # Check for "Yes" or "1"
    consented = False
    if digits == "1" or "yes" in speech_result:
        consented = True
    
    # Log consent
    log_file = Path("logs/consent.log")
    log_file.parent.mkdir(exist_ok=True)
    with open(log_file, "a") as f:
        status = "Granted" if consented else "Denied"
        f.write(f"{datetime.now(timezone.utc).isoformat()} | {caller_number} | Consent: {status}\n")
    
    if consented:
        # Proceed to stream
        twiml = twilio_client.generate_twiml(host, protocol, caller_number)
        return Response(content=twiml, media_type='text/xml')
    else:
        # Decline
        twiml = """<?xml version="1.0" encoding="UTF-8"?>
        <Response>
            <Say>You have declined recording. Goodbye.</Say>
            <Hangup/>
        </Response>"""
        return Response(content=twiml, media_type='text/xml')

@app.post('/api/call')
async def initiate_call(request: Request):
    """Initiate an outbound call via the active provider (Twilio or Exotel)"""
    try:
        import config
        data = await request.json()
        to_number = data.get('to')
        print(f"DEBUG: Initiating call to: {to_number} using active provider: {config.ACTIVE_PROVIDER}")
        
        if not to_number:
            return JSONResponse(status_code=400, content={"error": "Phone number required"})

        if config.ACTIVE_PROVIDER == "exotel":
            from exotel_client import ExotelClient
            client = ExotelClient()
            response = client.initiate_call(to_number)
            print(f"DEBUG: Exotel API Response Status: {response.status_code}")
            if response.status_code >= 400:
                return JSONResponse(status_code=response.status_code, content={"error": response.text})
            try:
                return response.json()
            except Exception:
                return {"status": "success", "message": "Call initiated", "response": response.text}
        else:
            from twilio_client import TwilioClient
            client = TwilioClient()
            response = client.initiate_call(to_number, request.url.hostname)
            print(f"DEBUG: Twilio API Response Status: {response.status_code}")
            if response.status_code >= 400:
                # Extract Twilio's API error message if available
                error_msg = response.text
                try:
                    twilio_err = response.json()
                    error_msg = twilio_err.get("message", error_msg)
                except Exception:
                    pass
                return JSONResponse(status_code=response.status_code, content={"error": error_msg})
            try:
                return response.json()
            except Exception:
                return {"status": "success", "message": "Call initiated", "response": response.text}
    except Exception as e:
        print(f"DEBUG: Call Error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})

@app.api_route('/twilio/status', methods=['GET', 'POST'])
async def twilio_status(request: Request):
    """Status callback for Twilio events"""
    form_data = await request.form()
    call_sid = form_data.get("CallSid")
    status = form_data.get("CallStatus")
    from_num = form_data.get("From")
    to_num = form_data.get("To")
    duration = form_data.get("CallDuration")
    
    if call_sid:
        import call_logger
        details = f"Status: {status} | From: {from_num} | To: {to_num}"
        if duration:
            details += f" | Duration: {duration}s"
        
        event_type = "incoming"
        if status == "in-progress":
            event_type = "answered"
        elif status in ["completed", "failed", "busy", "no-answer", "canceled"]:
            event_type = "ended"
            
        call_logger.log_call_event(call_sid, "twilio", event_type, details)
    return Response(status_code=200)

@app.api_route('/exotel/incoming-call', methods=['GET', 'POST'])
async def exotel_incoming_call(request: Request):
    """Inbound webhook for Exotel calls. Logs the incoming event and answers."""
    params = dict(request.query_params)
    if request.method == "POST":
        try:
            form_data = await request.form()
            params.update(dict(form_data))
        except Exception:
            pass
            
    call_sid = params.get("CallSid") or params.get("CallSid")
    from_num = params.get("From") or params.get("caller_id") or "Unknown"
    to_num = params.get("To") or "Unknown"
    
    if call_sid:
        import call_logger
        call_logger.log_call_event(call_sid, "exotel", "incoming", f"Incoming call from {from_num} to {to_num}")
        
    exoml = """<?xml version="1.0" encoding="UTF-8"?>
    <Response>
        <Answer/>
    </Response>"""
    return Response(content=exoml, media_type='text/xml')

@app.api_route('/exotel/status', methods=['GET', 'POST'])
async def exotel_status(request: Request):
    """Status callback for Exotel events"""
    params = dict(request.query_params)
    if request.method == "POST":
        try:
            form_data = await request.form()
            params.update(dict(form_data))
        except Exception:
            pass
            
    call_sid = params.get("CallSid") or params.get("CallSid")
    event_type = params.get("EventType")
    status = params.get("Status")
    from_num = params.get("From")
    to_num = params.get("To")
    duration = params.get("ConversationDuration")
    
    if call_sid:
        import call_logger
        details = f"Status: {status} | EventType: {event_type} | From: {from_num} | To: {to_num}"
        if duration:
            details += f" | Duration: {duration}s"
            
        log_event = "incoming"
        if event_type == "answered":
            log_event = "answered"
        elif event_type == "terminal" or status in ["completed", "failed", "busy", "no-answer"]:
            log_event = "ended"
            
        call_logger.log_call_event(call_sid, "exotel", log_event, details)
    return Response(status_code=200)

@app.get('/test')
def test():
    return {
        "status": "ok",
        "knowledge_loaded": bool(brain.knowledge),
        "prompt_length": len(brain.get_system_prompt())
    }

if __name__ == '__main__':
    uvicorn.run("run:app", host='0.0.0.0', port=PORT)
