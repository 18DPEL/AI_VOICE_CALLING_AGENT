import inspect
import asyncio
import os
import base64
import json
import time
import re
import traceback
import sys
import builtins
from contextlib import suppress
from datetime import datetime, timezone
from typing import List, Optional

import websockets

from config import OPENAI_API_KEY, REALTIME_MODEL, TOPIC_BOUNDARY
import config
import httpx
from api_connection import ExternalAPIConnector
from file_lock_util import safe_read_json, safe_write_json
import call_logger
from filler_manager import run_with_filler

# Reconfigure stdout/stderr to UTF-8 to prevent UnicodeEncodeError on Windows
try:
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')
except Exception:
    pass

def print(*args, **kwargs):
    try:
        builtins.print(*args, **kwargs)
    except UnicodeEncodeError:
        # Fallback: replace characters that cannot be encoded with '?'
        encoding = getattr(sys.stdout, 'encoding', None) or 'utf-8'
        new_args = []
        for arg in args:
            if isinstance(arg, str):
                new_args.append(arg.encode(encoding, errors='replace').decode(encoding))
            else:
                new_args.append(arg)
        builtins.print(*new_args, **kwargs)
    try:
        sys.stdout.flush()
    except Exception:
        pass

from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional


REDIRECT_TRANSLATIONS = {
    "English": "Is there something specific I can assist with? Or you want me to transfer the call to support team? Or You want me to set a call back time?",
    "Hindi": "क्या मैं आपकी किसी विशेष चीज़ में सहायता कर सकता हूँ? या क्या आप चाहते हैं कि मैं कॉल को सहायता टीम को स्थानांतरित करूँ? या आप चाहते हैं कि मैं वापस कॉल करने का समय निर्धारित करूँ?",
    "Bengali": "আমি কি আপনাকে নির্দিষ্ট কোনো বিষয়ে সাহায্য করতে পারি? অথবা আপনি কি চান যে আমি কলটি সাপোর্ট টিমের কাছে ট্রান্সফার করি? নাকি আপনি চান যে আমি একটি কল ব্যাক করার সময় নির্ধারণ করি?"
}

TRANSFER_TRANSLATIONS = {
    "English": "It seems I may not be the best help for this. Let me connect you to our support team.",
    "Hindi": "ऐसा लगता है कि मैं इस बारे में आपकी सबसे अच्छी मदद नहीं कर पाऊंगा। मुझे आपको हमारी सहायता टीम से जोड़ने दें।",
    "Bengali": "মনে হচ্ছে আমি আপনাকে এ বিষয়ে সবচেয়ে ভালো সাহায্য করতে পারবো না। আমি আপনাকে আমাদের সাপোর্ট টিমের সাথে সংযুক্ত করে দিচ্ছি।"
}


# ==================== SESSION CONTEXT ====================

@dataclass
class TurnRecord:
    """Captures everything that happened in a single conversation turn."""
    turn: int
    timestamp: str                        # HH:MM:SS when turn started
    user_transcript: str = ""            # What the user said (from OpenAI transcription)
    ai_response: str = ""                # What the AI said (from OpenAI transcript)
    data_source: str = "Knowledge Base"  # Which source answered the query
    layer_id: Optional[int] = None       # Layer ID (1=Solr, 2=API)
    ai_timestamp: Optional[str] = None    # HH:MM:SS when AI started responding
    user_stop_timestamp: Optional[str] = None # HH:MM:SS:fff when user stopped speaking

    def to_dict(self):
        return {
            "turn": self.turn,
            "timestamp": self.timestamp,
            "user_transcript": self.user_transcript,
            "ai_response": self.ai_response,
            "data_source": self.data_source,
            "layer_id": self.layer_id,
            "ai_timestamp": self.ai_timestamp,
            "user_stop_timestamp": self.user_stop_timestamp
        }




@dataclass
class SessionContext:
    """Full stateful session for one call — persists across all turns."""
    call_sid: str = ""
    stream_sid: str = ""
    caller_number: str = "Unknown"
    caller_email: str = "Unknown"
    started_at: str = ""
    turns: List[TurnRecord] = field(default_factory=list)
    language: str = "English"

    def add_turn(self, record: TurnRecord):
        self.turns.append(record)

    def to_dict(self):
        return {
            "call_sid": self.call_sid,
            "stream_sid": self.stream_sid,
            "caller_number": self.caller_number,
            "caller_email": self.caller_email,
            "started_at": self.started_at,
            "language": self.language,
            "turns": [t.to_dict() for t in self.turns]
        }

    def summary(self) -> str:
        t_set = {"header": "Session Summary", "turn": "Turn", "user": "User", "ai": "AI", "lang": "Lang"}
            
        lines = [f"📋 {t_set['header']} | SID={self.call_sid} | {t_set['lang']}={self.language}"]
        for t in self.turns:
            u = (t.user_transcript[:2000] + "...") if len(t.user_transcript) > 2000 else t.user_transcript
            a = (t.ai_response[:2000] + "...") if len(t.ai_response) > 2000 else t.ai_response
            layer_info = f" [Layer {t.layer_id}]" if t.layer_id else ""
            lines.append(
                f"  {t_set['turn']} {t.turn} [{t.timestamp}]{layer_info} | "
                f"{t_set['user']}: '{u}' | {t_set['ai']}: '{a}'"
            )
        return "\n".join(lines)

# ==================== HANDLER ====================

class TwilioCallHandler:
    """
    Bridges a Twilio Voice WebSocket to the OpenAI Realtime API.
    """

    def __init__(self, system_prompt: str, greeting: str = "Hello! How can I help you today?", voice: str = "alloy", temperature: float = 0.6, provider: str = "twilio", brain=None):
        self.brain = brain
        self.system_prompt = system_prompt
        self.greeting = greeting
        self.voice = voice
        self.temperature = temperature
        self.provider = provider

        self.openai_ws = None

        # Twilio stream identifiers
        self.stream_sid: str | None = None
        self.call_sid: str | None = None

        # Conversation state
        self.turn = 1
        self.end_call_requested = False

        # Interruption tracking
        self.last_assistant_item: str | None = None
        
        # Guard: ensures goodbye/end-call detection fires exactly once
        self._goodbye_fired: bool = False

        self.greeting_done: bool = False      # True after initial AI greeting completes

        # Buffer for greeting audio that arrives before stream_sid is set by Twilio
        self._greeting_audio_buffer: list = []

        # Flags for logging timestamps once per turn
        self.user_timestamp_logged = False
        self.ai_timestamp_logged = False
        
        # ── Call Lifecycle & Timing ──
        self.max_duration: int = 1800        # 30 minute hard limit
        self.silence_timeout: int = 60       # 60 second silence limit
        self._last_activity_time: float = time.time()
        self.start_time: float = time.time() # Track call start time
        self.detected_tool_calls: List[str] = [] # Track triggered tool calls
        self.detected_confidences: List[float] = [] # Track confidence scores
        self.off_topic_count: int = 0 # Track off-topic turns
        if self.brain and getattr(self.brain, 'languages', None):
            self.languages = self.brain.languages
        else:
            self.languages = ["English"]
            try:
                with open('settings.json', 'r', encoding='utf-8') as f:
                    settings_data = json.load(f)
                    persona = settings_data.get('persona', {})
                    self.languages = persona.get('languages', [persona.get('language', 'English')])
                    if not self.languages:
                        self.languages = ['English']
            except Exception as e:
                print(f"[Init] Could not load languages from settings.json: {e}")

        self.language_locked = len(self.languages) <= 1
        self.current_language = self.languages[0]
        # ── Session Context (Requirement 3) ──
        self.session_context = SessionContext()
        self.session_context.language = self.current_language
        self._current_user_transcript: str = ""   # Buffer: user text for current turn
        self._current_ai_transcript: str = ""     # Buffer: AI text for current turn
        self._turn_start_timestamp: str = ""       # When current turn started
        self._current_ai_timestamp: Optional[str] = None # When AI started responding in current turn
        self._current_user_stop_timestamp: Optional[str] = None # When user stopped speaking in current turn
        self._current_layer_id: Optional[int] = None # Buffer: Layer ID for current turn
        self._current_source: str = "N/A"         # Buffer: Source name for current turn
        self.consecutive_off_topic_count: int = 0 # Track consecutive off-topic turns
        self._filler_sent: bool = False  
        self.pending_escalation: bool = False # Flag to trigger transfer after response
        self.is_escalated: bool = False # Flag to skip call termination on escalation
        
        # Initialize the API Connector Framework
        self.api_connector = ExternalAPIConnector("api_connectors.json")
        
    
        self.topic_boundary = TOPIC_BOUNDARY
        self.redirect_message = "Is there something specific I can assist with? Or you want me to transfer the call to support team? Or You want me to set a call back time?"
        
        try:
            with open('settings.json', 'r', encoding='utf-8') as f:
                settings_data = json.load(f)
                persona = settings_data.get('persona', {})
                
                self.topic_boundary = persona.get('topic_boundary', TOPIC_BOUNDARY)
                self.redirect_message = persona.get('redirect_message', self.redirect_message)
                self.off_topic_limit = persona.get('off_topic_limit', 2)
                self.transfer_message = persona.get('transfer_message', "It seems I may not be the best help for this. Let me connect you to our support team.")
                self.search_knowledge_base = settings_data.get("search_knowledge_base", "company name,location,EIN number")
        except Exception as e:
            print(f"[Init] Could not load persona settings from settings.json: {e}")
            self.search_knowledge_base = "the hotel, rooms, availability, or bookings"
       

    def get_redirect_message(self) -> str:
        lang = self.current_language or "English"
        if isinstance(self.redirect_message, dict):
            return self.redirect_message.get(lang) or self.redirect_message.get("English", "")
        return REDIRECT_TRANSLATIONS.get(lang, self.redirect_message)

    def get_transfer_message(self) -> str:
        lang = self.current_language or "English"
        if isinstance(self.transfer_message, dict):
            return self.transfer_message.get(lang) or self.transfer_message.get("English", "")
        return TRANSFER_TRANSLATIONS.get(lang, self.transfer_message)

    # ---- OpenAI connection ----

    async def connect_openai(self):
        """Connect to OpenAI Realtime API and configure the session."""
        url = f"wss://api.openai.com/v1/realtime?model={REALTIME_MODEL}"
        headers = {
            "Authorization": f"Bearer {OPENAI_API_KEY}"
        }

        import ssl
        ssl_context = ssl.create_default_context()
        try:
            import certifi
            ssl_context.load_verify_locations(certifi.where())
        except ImportError:
            pass

        try:
            # Try connecting with certificate validation first
            self.openai_ws = await websockets.connect(url, ssl=ssl_context, additional_headers=headers, ping_interval=20, ping_timeout=10)
        except Exception as e:
            err_str = str(e).lower()
            if "certificate verify failed" in err_str or "verify failed" in err_str or "ssl" in err_str:
                print(f"[Warning] SSL Certificate verification failed ({e}). Retrying with certificate verification disabled...")
                insecure_context = ssl.create_default_context()
                insecure_context.check_hostname = False
                insecure_context.verify_mode = ssl.CERT_NONE
                try:
                    self.openai_ws = await websockets.connect(url, ssl=insecure_context, additional_headers=headers, ping_interval=20, ping_timeout=10)
                except TypeError:
                    self.openai_ws = await websockets.connect(url, ssl=insecure_context, extra_headers=headers)
            elif isinstance(e, TypeError):
                # Handle potential older websockets parameter signature
                try:
                    self.openai_ws = await websockets.connect(url, ssl=ssl_context, extra_headers=headers)
                except Exception as e2:
                    err_str2 = str(e2).lower()
                    if "certificate verify failed" in err_str2 or "verify failed" in err_str2 or "ssl" in err_str2:
                        print(f"[Warning] SSL Certificate verification failed (old signature) ({e2}). Retrying with certificate verification disabled...")
                        insecure_context = ssl.create_default_context()
                        insecure_context.check_hostname = False
                        insecure_context.verify_mode = ssl.CERT_NONE
                        self.openai_ws = await websockets.connect(url, ssl=insecure_context, extra_headers=headers)
                    else:
                        raise e2
            else:
                raise e

 
        
        audio_type = "audio/pcm" if self.provider == "exotel" else "audio/pcmu"
        # ── Phase 1: Greeting session (NO language tool yet) ──
        session_update = {
            "type": "session.update",
            "session": {
                "type": "realtime",
                "output_modalities": ["audio"],
                "instructions": self.system_prompt + f"\n\nAlways start the conversation with this exact greeting: {self.greeting}",
                "max_output_tokens": 100,
                "tools": [],          # No tools during greeting phase
                "tool_choice": "none",
                "audio": {
                    "input": {
                        "format": {
                            "type": audio_type
                        },
                        "transcription": {
                            "model": "gpt-realtime-whisper"
                        },
                        "noise_reduction": {
                            "type": "near_field"
                        },
                        "turn_detection": {
                            "type": "server_vad",
                            "threshold": 0.9,
                            "prefix_padding_ms": 300,
                            "silence_duration_ms":300,
                            "create_response": True,
                            "interrupt_response": True
                        }
                    },
                    "output": {
                        "format": {
                            "type": audio_type
                        },
                        "voice": self.voice
                    }
                }
            }
        }

        await self.openai_ws.send(json.dumps(session_update))
        print(f"[OpenAI] Session configured with voice '{self.voice}'")
        # Trigger the initial greeting now that we have stream_sid
        greeting_msg = {
            "type": "response.create",
            "response": {
                "instructions": f"Greet the caller. Say exactly: {self.greeting}"
            }
        }
        await self.openai_ws.send(json.dumps(greeting_msg))
        print("[OpenAI] Initial greeting triggered")

    # ---- OpenAI -> Twilio message handler ----

    async def handle_openai_messages(self, twilio_ws):
        """Listen to OpenAI Realtime API, forward audio to Twilio."""
        try:
            async for message in self.openai_ws:
                if self.end_call_requested:
                    break

                try:
                    data = json.loads(message)
                except json.JSONDecodeError:
                    continue

                msg_type = data.get("type")
                
                if msg_type == "session.created":
                    print("[OpenAI] Session created")

                elif msg_type == "response.output_audio.delta":
                    # Audio coming FROM OpenAI to be sent TO the caller's phone
                    audio_b64 = data.get("delta", "")
                    # print(f"[Audio Delta] Length: {len(audio_b64)} bytes")
                    if audio_b64 and not self.stream_sid:
                        # stream_sid not yet set (Twilio 'start' event hasn't arrived)
                        # buffer the audio so it can be sent once stream_sid is known
                        self._greeting_audio_buffer.append(audio_b64)
                    elif audio_b64 and self.stream_sid:
                        if not self.ai_timestamp_logged:
                            now = datetime.now()
                            timestamp = f"{now.hour:02d}:{now.minute:02d}:{now.second:02d}:{now.microsecond//1000:03d}"
                            print(f"AI Timestamp: {timestamp}")
                            self._current_ai_timestamp = timestamp
                            self.ai_timestamp_logged = True

                        try:
                            if self.provider == "exotel":
                                provider_msg = json.dumps({
                                    "event": "media",
                                    "stream_sid": self.stream_sid,
                                    "media": {
                                        "payload": audio_b64,
                                        "timestamp": int(time.time() * 1000)
                                    }
                                })
                            else:
                                provider_msg = json.dumps({
                                    "event": "media",
                                    "streamSid": self.stream_sid,
                                    "media": {
                                        "payload": audio_b64
                                    }
                                })
                            await self._twilio_send(twilio_ws, provider_msg)
                            self.last_assistant_item = data.get("item_id")
                        except Exception as e:
                            print(f"[OpenAI] Error sending audio: {e}")

                elif msg_type == "conversation.item.input_audio_transcription.completed":
                    # ── User transcript available ──
                    transcript = data.get("transcript", "").strip()
                    self._current_user_transcript = transcript
                    print(f"[Transcript] User said: '{transcript}'")

                elif msg_type == "response.output_audio_transcript.done":
                    # ── AI response transcript available ──
                    transcript = data.get("transcript", "").strip()
                    if transcript:
                        self._current_ai_transcript = transcript
                        print(f"[Transcript] AI said: '{transcript}'")
                        
                        # Wrap-up intent check
                        wrap_up_pattern = r'\b(goodbye|have a great day|have a good day)\b'
                        if re.search(wrap_up_pattern, transcript.lower()) and self.turn >= 1:
                            self._goodbye_fired = True
                            print("[Session] Wrap-up phrase detected in AI response.")

                elif msg_type == "input_audio_buffer.speech_started":
                    # Interruption logic: if the user starts talking, we stop the AI immediately
                    if self.end_call_requested:
                        print("End call requested---------------------------")
                        continue
                                        # Reset inactivity timer
                    self._last_activity_time = time.time()

                    # Record the previous turn before resetting buffers
                    if self._current_user_transcript or self._current_ai_transcript:
                        self._record_turn()

                    # Reset buffers for new turn
                    self._current_user_transcript = ""
                    self._current_ai_transcript = ""
                    self._current_layer_id = None
                    self._current_source = "N/A"
                    self._current_ai_timestamp = None
                    self._current_user_stop_timestamp = None
                    self._filler_sent = False
                    now = datetime.now()
                    self._turn_start_timestamp = f"{now.hour:02d}:{now.minute:02d}:{now.second:02d}"

                    self.user_timestamp_logged = False
                    self.ai_timestamp_logged = False
                    

                    if self.last_assistant_item:
                        # Tell OpenAI to stop generating/speaking
                        truncate_msg = {
                            "type": "conversation.item.truncate",
                            "item_id": self.last_assistant_item,
                            "content_index": 0,
                            "audio_end_ms": 0
                        }
                        with suppress(Exception):
                            await self.openai_ws.send(json.dumps(truncate_msg))

                        # Tell Twilio to clear its current audio buffer
                        with suppress(Exception):
                            await self._twilio_send(twilio_ws, json.dumps({
                                "event": "clear",
                                "streamSid": self.stream_sid
                            }))

                        self.last_assistant_item = None
                        self.turn += 1

                elif msg_type == "input_audio_buffer.speech_stopped":
                    now = datetime.now()
                    timestamp = f"{now.hour:02d}:{now.minute:02d}:{now.second:02d}:{now.microsecond//1000:03d}"
                    print(f"User Stopped Timestamp: {timestamp}")
                    self._current_user_stop_timestamp = timestamp
                
                elif msg_type == "response.done":
                    if self._goodbye_fired:
                        # Schedule delayed disconnect so audio finishes playing
                        asyncio.create_task(self._delayed_disconnect(1.5))

                    if self.pending_escalation:
                        print("[Session] Pending escalation detected in response.done. Triggering...")
                        asyncio.create_task(self._trigger_escalation())
                        self.pending_escalation = False

                    if not self.greeting_done:
                        # ── Greeting just finished — now enable tools ──
                        self.greeting_done = True
                        self._last_activity_time = time.time() 
                        print("[Session] Greeting done. Enabling tools for user turns.")

                        tools_list = [
                            {
                                "type": "function",
                                "name": "search_knowledge_base",
                                "description": f"CRITICAL: Use this for ANY factual question about {self.search_knowledge_base}. It is your ONLY source of truth. Never say you don't know without calling this tool first.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {"query": {"type": "string"}},
                                    "required": ["query"]
                                }
                            },
                            {
                                "type": "function",
                                "name": "transfer_to_support",
                                "description": "Transfers the call to a human support agent or team when requested by the user.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {},
                                    "required": []
                                }
                            },
                            {
                                "type": "function",
                                "name": "goodbye_detected",
                                "description": "Call this tool when the user says goodbye or wants to end the conversation.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {},
                                    "required": []
                                }
                            },
                            {
                                "type": "function",
                                "name": "off_topic_detected",
                                "description": f"MANDATORY: Call this tool immediately when the user asks or talks about any off-topic subjects (e.g. weather, news, general chit-chat, math, coding) that are completely unrelated to {self.topic_boundary}. DO NOT answer off-topic questions directly.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "off_topic_query": {
                                            "type": "string",
                                            "description": "The exact user query or topic that was identified as off-topic."
                                        }
                                    },
                                    "required": ["off_topic_query"]
                                }
                            },
                            {
                                "type": "function",
                                "name": "record_callback_request",
                                "description": "Saves a callback request when human agents are unavailable after business hours.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "callback_time": {
                                            "type": "string",
                                            "description": "The preferred time for the callback (e.g., 'tomorrow at 10 AM')."
                                        },
                                        "callback_number": {
                                            "type": "string",
                                            "description": "The phone number the user wants to be called at."
                                        }
                                    },
                                    "required": ["callback_time", "callback_number"]
                                }
                            }
                        ]

                        instructions = self.system_prompt
                        if not self.language_locked:
                            langs_str = ", ".join([f"'{l}'" for l in self.languages])
                            tools_list.append({
                                "type": "function",
                                "name": "detect_language",
                                "description": f"Call this tool on the first turn to detect and lock the user's language. Supported languages: {langs_str}.",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "language": {
                                            "type": "string",
                                            "enum": self.languages,
                                            "description": "The language detected from the user's speech."
                                        }
                                    },
                                    "required": ["language"]
                                }
                            })
                            instructions += f"\n\nCRITICAL PROTOCOL: On the very first user response, you MUST first detect whether the user is speaking in {', '.join(self.languages)}. You MUST immediately call the 'detect_language' tool to lock that language BEFORE responding to the user. Do not attempt to reply to the query or perform other tasks until you have locked the language."

                        # Dynamic Topic Boundary from Persona
                        detect_update = json.dumps({
                            "type": "session.update",
                            "session": {
                                "type": "realtime",
                                "output_modalities": ["audio"],
                                "instructions": instructions,
                                "tools": tools_list,
                                "tool_choice": "auto",
                            }
                        })
                        with suppress(Exception):
                            await self.openai_ws.send(detect_update)

                    elif True:
                        # ── User-turn response done ──
                        pass

                elif msg_type == "response.function_call_arguments.done":
                    call_id = data.get("call_id")
                    name = data.get("name")
                    args_str = data.get("arguments", "{}")
                    
                    self.detected_tool_calls.append(name)

                    if name == "search_knowledge_base":
                        try:
                            args = json.loads(args_str)
                            query = args.get("query")
                            self.consecutive_off_topic_count = 0  # Reset off-topic count on valid search
                            print(f"[Search] Searching Solr Database for: {query}")
                            
                            from vector_store import search_knowledge
                            
                            async def do_search():
                                t1 = asyncio.to_thread(search_knowledge, query, limit=4, min_score=0.8)
                                t2 = asyncio.to_thread(self.api_connector.search_external, query)
                                return await asyncio.gather(t1, t2)
                                

                            solr_results, api_result = await run_with_filler(self.openai_ws, do_search(), timeout=1.5)
                            
                         
                            
                            # Parse or check if the API result is empty/null/error
                            api_is_empty = False
                            if api_result:
                                stripped = api_result.strip()
                                if stripped in ["{}", "[]", "null", "", "None"]:
                                    api_is_empty = True
                                elif "not found" in stripped.lower():
                                    api_is_empty = True
                            else:
                                api_is_empty = True
                                
                            if api_result and not api_result.startswith("API Error:") and not api_is_empty:
                                # Layer 1: Real-time API
                                confidence = 1.0
                                self._current_layer_id = 1
                                self._current_source = "Real-time API"
                                
                                context = f"[Instruction: your response must be helpful and accurate in the same Langage of user query]\n[Layer: 1 | Source: Real-time API | Confidence: {confidence}]\n{api_result}"
                                print(f"[OK] Resolved to: API (Layer 1)")
                                
                            elif solr_results:
                                # Layer 2: Solr Knowledge
                                top_match = solr_results[0]
                                confidence = round(top_match['score'], 2)
                                self._current_layer_id = 2
                                self._current_source = "Solr Knowledge"
                                
                                context = f"[Instruction: your response must be helpful and accurate in the same Langage of user query]\n[Layer: 2 | Source: Solr Knowledge | Confidence: {confidence}]\n" + "\n".join([r['content'] for r in solr_results])
                                print(f"[OK] Resolved to: Solr (Layer 2)")
                                
                            else:
                                # Fallback (No specific Layer)
                                self._current_layer_id = None
                                self._current_source = "N/A"
                                context = "No specific information found. Please apologize and offer general help."
                                print(f"[WARN] No source found for query.")
                            
                            # 1. Send the tool result back to OpenAI
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": context
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # 2. Trigger a new response now that the AI has the context
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {"tool_choice": "auto"}
                            }))
                            
                        except Exception as e:
                            print(f"[Error] Search Error: {e}")
                            traceback.print_exc()

                    elif name == "record_callback_request":
                        try:
                            args = json.loads(args_str)
                            callback_time = args.get("callback_time")
                            callback_number = args.get("callback_number")
                            
                            print(f"[Callback] Recording callback request: {callback_time} for {callback_number}")
                            
                            # Save to file
                            os.makedirs("logs", exist_ok=True)
                            filepath = "logs/callbacks.json"
                            
                            # Save to file
                            filepath = "logs/callbacks.json"
                            callbacks_data = await safe_read_json(filepath, default_value=[])
                                    
                            callbacks_data.append({
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                                "call_sid": self.call_sid,
                                "callback_time": callback_time,
                                "callback_number": callback_number,
                                "summary": self.session_context.summary()
                            })
                            
                            await safe_write_json(filepath, callbacks_data)
                                
                            print(f"[Callback] Saved to {filepath}")
                            
                            # Notify AI that it's done
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": "Callback request recorded successfully. Please tell the user that we will call them back."
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # Trigger response
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {"tool_choice": "auto"}
                            }))
                            
                        except Exception as e:
                            print(f"[Error] Callback Error: {e}")
                            traceback.print_exc()

                    elif name == "transfer_to_support":
                        try:
                            print(f"[Transfer] User requested call transfer to support.")
                            self.pending_escalation = True
                            
                            # 1. Send the tool result back to OpenAI
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": "Transfer request acknowledged. Initiating transfer to support team. Please inform the user they are being transferred now and then STOP."
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # 2. Trigger final response explaining transfer
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {
                                    "instructions": f"You MUST speak this exact transfer sentence word-for-word and then STOP: {self.get_transfer_message()}",
                                    "tool_choice": "none"
                                }
                            }))
                        except Exception as e:
                            print(f"[Error] Transfer Error: {e}")
                            traceback.print_exc()

                    elif name == "detect_language":
                        try:
                            args = json.loads(args_str)
                            detected_lang = args.get("language", "English")
                            print(f"[Language] Detected language: {detected_lang}")
                            
                            self.language_locked = True
                            self.current_language = detected_lang
                            self.session_context.language = detected_lang
                            
                            if self.brain:
                                self.system_prompt = self.brain.get_system_prompt(language=self.current_language)
                                print(f"[Language] Updated system prompt for locked language: {self.current_language}")
                            else:
                                print("[Language] Warning: self.brain is None, system prompt not updated.")
                                
                            # 1. Send the tool result back to OpenAI
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": f"Language successfully locked to {self.current_language}. You MUST now answer the user's query and continue the conversation ONLY in {self.current_language}."
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # 2. Update session to remove detect_language tool and switch instructions
                            tools_list = [
                                {
                                    "type": "function",
                                    "name": "search_knowledge_base",
                                    "description": f"CRITICAL: Use this for ANY factual question about {self.search_knowledge_base}. It is your ONLY source of truth. Never say you don't know without calling this tool first.",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {"query": {"type": "string"}},
                                        "required": ["query"]
                                    }
                                },
                                {
                                    "type": "function",
                                    "name": "transfer_to_support",
                                    "description": "Transfers the call to a human support agent or team when requested by the user.",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {},
                                        "required": []
                                    }
                                },
                                {
                                    "type": "function",
                                    "name": "goodbye_detected",
                                    "description": "Call this tool when the user says goodbye or wants to end the conversation.",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {},
                                        "required": []
                                    }
                                },
                                {
                                    "type": "function",
                                    "name": "off_topic_detected",
                                    "description": f"MANDATORY: Call this tool immediately when the user asks or talks about any off-topic subjects (e.g. weather, news, general chit-chat, math, coding) that are completely unrelated to {self.topic_boundary}. DO NOT answer off-topic questions directly.",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {
                                            "off_topic_query": {
                                                "type": "string",
                                                "description": "The exact user query or topic that was identified as off-topic."
                                            }
                                        },
                                        "required": ["off_topic_query"]
                                    }
                                },
                                {
                                    "type": "function",
                                    "name": "record_callback_request",
                                    "description": "Saves a callback request when human agents are unavailable after business hours.",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {
                                            "callback_time": {
                                                "type": "string",
                                                "description": "The preferred time for the callback (e.g., 'tomorrow at 10 AM')."
                                            },
                                            "callback_number": {
                                                "type": "string",
                                                "description": "The phone number the user wants to be called at."
                                            }
                                        },
                                        "required": ["callback_time", "callback_number"]
                                    }
                                }
                            ]
                            
                            session_update = json.dumps({
                                "type": "session.update",
                                "session": {
                                    "type": "realtime",
                                    "output_modalities": ["audio"],
                                    "instructions": self.system_prompt,
                                    "tools": tools_list,
                                    "tool_choice": "auto"
                                }
                            })
                            await self.openai_ws.send(session_update)
                            print(f"[Language] Session updated. Remaining tools enabled, detect_language tool removed.")
                            
                            # 3. Trigger new response in the locked language
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {"tool_choice": "auto"}
                            }))
                            
                        except Exception as e:
                            print(f"[Error] Language detection error: {e}")
                            traceback.print_exc()

                    elif name == "goodbye_detected":
                        try:
                            print("[Session] User goodbye detected. Forcing wrap-up.")
                            self._goodbye_fired = True
                            
                            # 1. Send tool result back to OpenAI
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": "Goodbye acknowledged. Say a brief, friendly goodbye (e.g. 'Thank you for calling. Goodbye!') and then STOP."
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # 2. Trigger final response
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {
                                    "instructions": "The user wants to end the call. Say a brief, friendly goodbye (e.g. 'Thank you for calling. Goodbye!') and then STOP.",
                                    "tool_choice": "none"
                                }
                            }))
                        except Exception as e:
                            print(f"[Error] Goodbye Error: {e}")
                            traceback.print_exc()

                    elif name == "off_topic_detected":
                        try:
                            args = json.loads(args_str) if args_str else {}
                            query = args.get("off_topic_query", "Unknown")
                            self.consecutive_off_topic_count += 1
                            print(f"[Guardrail] Off-topic query detected: '{query}'. Consecutive count: {self.consecutive_off_topic_count}/{self.off_topic_limit}")
                            
                            if self.consecutive_off_topic_count >= self.off_topic_limit:
                                print(f"[Guardrail] Off-topic limit reached. Triggering escalation.")
                                self.pending_escalation = True
                                response_instruction = f"The off-topic limit has been reached. You MUST speak this exact transfer sentence word-for-word and then STOP: {self.get_transfer_message()}"
                            else:
                                response_instruction = f"The user's query is off-topic. You MUST speak this exact redirection sentence word-for-word and then STOP: {self.get_redirect_message()}"
                                
                            # 1. Send tool result back to OpenAI
                            tool_result = json.dumps({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": f"Off-topic handling active. Response instruction: {response_instruction}"
                                }
                            })
                            await self.openai_ws.send(tool_result)
                            
                            # 2. Trigger response
                            await self.openai_ws.send(json.dumps({
                                "type": "response.create",
                                "response": {
                                    "instructions": response_instruction,
                                    "tool_choice": "none"
                                }
                            }))
                        except Exception as e:
                            print(f"[Error] Off-topic Error: {e}")
                            traceback.print_exc()

                elif msg_type == "error":
                    error = data.get("error", {})
                    print(f"[OpenAI] Error: {error.get('code')}: {error.get('message')}")

        except websockets.exceptions.ConnectionClosed:
            print("[OpenAI] Connection closed")
        except Exception as e:
            print(f"[OpenAI] Handler error: {e}")
            traceback.print_exc()

    # ---- Twilio -> OpenAI message handler ----

    async def handle_twilio_messages(self, twilio_ws):
        """Receive Twilio WebSocket events, forward to OpenAI."""
        try:
            while not self.end_call_requested:
                message = await self._twilio_receive(twilio_ws, timeout=0.1)
                if message is None:
                    continue

                try:
                    data = json.loads(message)
                except json.JSONDecodeError as e:
                    print(f"[Twilio] JSON parse error: {e}")
                    continue

                evt = data.get("event")

                if evt == "connected":
                    print("[Twilio] Connected event received")

                elif evt == "start":
                    start_data = data.get("start", {})
                    self.stream_sid = start_data.get("streamSid") or start_data.get("stream_sid") or data.get("stream_sid")
                    self.call_sid = start_data.get("callSid") or start_data.get("call_sid") or data.get("call_sid") or data.get("callSid")
                    
                    self.session_context.stream_sid = self.stream_sid
                    self.session_context.call_sid = self.call_sid or ""
                    
                    custom_params = start_data.get("customParameters", {})
                    self.session_context.caller_number = (
                        custom_params.get("caller_number") or 
                        start_data.get("from") or 
                        start_data.get("caller_id") or 
                        data.get("from") or 
                        "Unknown"
                    )
                    
                    print(f"[{self.provider.upper()}] Stream started with Stream SID: {self.stream_sid}, Caller: {self.session_context.caller_number}")
                    self._turn_start_timestamp = datetime.now().strftime("%H:%M:%S")
                    
                    self.turn = 1
                    self.user_timestamp_logged = False
                    self.ai_timestamp_logged = False

            
                    # Flush any greeting audio that was buffered before stream_sid arrived
                    if self._greeting_audio_buffer:
                        print(f"[Greeting] Flushing {len(self._greeting_audio_buffer)} buffered greeting audio chunks...")
                        for buffered_audio in self._greeting_audio_buffer:
                            try:
                                if self.provider == "exotel":
                                    msg = json.dumps({"event": "media", "stream_sid": self.stream_sid, "media": {"payload": buffered_audio, "timestamp": int(time.time() * 1000)}})
                                else:
                                    msg = json.dumps({"event": "media", "streamSid": self.stream_sid, "media": {"payload": buffered_audio}})
                                await self._twilio_send(twilio_ws, msg)
                            except Exception as e:
                                print(f"[Greeting] Error flushing buffered audio: {e}")
                        self._greeting_audio_buffer.clear()
                        print("[Greeting] Buffered greeting audio flushed successfully.")

                elif evt == "media":
                    # Update last activity time to reset silence timer
                    self._last_activity_time = time.time()
                    
                    media_data = data.get("media", {})
                    payload = media_data.get("payload")

                    if payload:
                        if not self.user_timestamp_logged:
                            now = datetime.now()
                            timestamp = f"{now.hour:02d}:{now.minute:02d}:{now.second:02d}:{now.microsecond//1000:03d}"
                            self.user_timestamp_logged = True

                        try:
                            # Send base64 u-law directly to OpenAI
                            audio_msg = json.dumps({
                                "type": "input_audio_buffer.append",
                                "audio": payload
                            })
                            await self.openai_ws.send(audio_msg)
                        except Exception as e:
                            print(f"[Twilio] Audio error: {e}")

                elif evt == "mark":
                    mark_name = data.get("mark", {}).get("name")

                elif evt == "stop":
                    print(f"[Twilio] Stream stopped")
                    self.end_call_requested = True
                    break

        except Exception as e:
            print(f"[Twilio] Handler error: {e}")
            traceback.print_exc()
            raise


    # ---- WebSocket send/receive helpers ----

    async def _twilio_send(self, twilio_ws, payload: str):
        if hasattr(twilio_ws, "send_text"):
            await twilio_ws.send_text(payload)
            return
        result = twilio_ws.send(payload)
        if inspect.isawaitable(result):
            await result

    async def _twilio_receive(self, twilio_ws, timeout: float):
        if hasattr(twilio_ws, "receive_text"):
            try:
                return await asyncio.wait_for(twilio_ws.receive_text(), timeout=timeout)
            except asyncio.TimeoutError:
                return None
            except Exception as e:
                if "disconnect" in type(e).__name__.lower() or "1000" in str(e) or "1001" in str(e):
                    self.end_call_requested = True
                    return None
                raise
        if hasattr(twilio_ws, "receive"):
            return await asyncio.to_thread(twilio_ws.receive, timeout)
        if hasattr(twilio_ws, "recv"):
            try:
                return await asyncio.wait_for(twilio_ws.recv(), timeout=timeout)
            except asyncio.TimeoutError:
                return None
        raise RuntimeError("Unsupported WebSocket interface")

    # ---- Language lock ----

    
    async def _monitor_timeouts(self):
        """Monitors silence and overall call duration."""
        start_time = time.time()
        try:
            while not self.end_call_requested:
                now = time.time()
                # Check absolute max duration
                if now - start_time > self.max_duration:
                    print(f"[Call] Max call duration ({self.max_duration}s) reached. Terminating.")
                    self.end_call_requested = True
                    break
                
                # Check silence (only enforce after the greeting completes)
                if self.greeting_done and now - self._last_activity_time > self.silence_timeout:
                    print(f"[Call] User silence timeout ({self.silence_timeout}s) reached. Terminating.")
                    self.end_call_requested = True
                    break
                    
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[Call] Monitor error: {e}")

    # ---- Task management ----

    async def _cancel_task(self, task):
        if task and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def _delayed_disconnect(self, delay: float):
        """Wait for a few seconds before ending the call to allow audio to finish."""
        await asyncio.sleep(delay)
        self.end_call_requested = True

    def resolve_data_source(self, data_source: str) -> str:
        """Returns 'System Context' if the data source is not set (i.e. 'N/A'), indicating no knowledge tool was hit."""
        if not data_source or data_source == "N/A":
            return "System Context"
        return data_source

    def _record_turn(self):
        """Captures the current turn and adds it to the session context."""
        if not self._current_user_transcript and not self._current_ai_transcript:
            return
            
        record = TurnRecord(
            turn=self.turn,
            timestamp=self._turn_start_timestamp or datetime.now().strftime("%H:%M:%S"),
            user_transcript=self._current_user_transcript,
            ai_response=self._current_ai_transcript,
            layer_id=self._current_layer_id,
            data_source=self.resolve_data_source(self._current_source),
            ai_timestamp=self._current_ai_timestamp or self._turn_start_timestamp or datetime.now().strftime("%H:%M:%S"),
            user_stop_timestamp=self._current_user_stop_timestamp
        )
        self.session_context.add_turn(record)
        print(f"[Session] Turn {self.turn} recorded.")

    def is_business_hours(self) -> bool:
        """Checks if the current time is within business hours configured in settings."""
        now = datetime.now()
        
        try:
            with open('settings.json', 'r', encoding='utf-8') as f:
                settings_data = json.load(f)
                business_hours = settings_data.get('business_hours', {})
                start_str = business_hours.get('business_hours_start', "09:00 AM")
                end_str = business_hours.get('business_hours_end', "06:00 PM")
                working_days = business_hours.get('working_days', [0, 1, 2, 3, 4])
        except Exception as e:
            print(f"[BusinessHours] Error loading config, using defaults: {e}")
            start_str = "09:00 AM"
            end_str = "06:00 PM"
            working_days = [0, 1, 2, 3, 4]
            
        # Check if today is a configured working day
        if now.weekday() not in working_days:
            return False
            
        def parse_time(time_str: str):
            time_str = time_str.strip()
            # Try 12-hour AM/PM formats first, then fallback to 24-hour format
            for fmt in ("%I:%M %p", "%I:%M%p", "%H:%M"):
                try:
                    return datetime.strptime(time_str, fmt).time()
                except ValueError:
                    continue
            raise ValueError(f"Time format not recognized: {time_str}")

        try:
            start_t = parse_time(start_str)
            end_t = parse_time(end_str)
            start_time = now.replace(hour=start_t.hour, minute=start_t.minute, second=0, microsecond=0)
            end_time = now.replace(hour=end_t.hour, minute=end_t.minute, second=0, microsecond=0)
        except Exception as e:
            print(f"[BusinessHours] Error parsing hours '{start_str}' / '{end_str}': {e}")
            start_time = now.replace(hour=9, minute=0, second=0, microsecond=0)
            end_time = now.replace(hour=18, minute=0, second=0, microsecond=0)
            
        return start_time <= now <= end_time
      

    async def _handle_after_hours_callback(self):
        """Offers callback scheduling when triggered after business hours."""
        print("[Escalation] Handling after-hours callback offer.")
        
        # Cancel any active response to avoid "conversation_already_has_active_response" error
        await self.openai_ws.send(json.dumps({
            "type": "response.cancel"
        }))
        
        # Instruct the AI to offer callback and capture details
        await self.openai_ws.send(json.dumps({
            "type": "response.create",
            "response": {
                "instructions": (
                    "Our team is currently unavailable as it is after business hours. "
                    "You MUST ask the user if they want to schedule a callback: 'Our team is currently unavailable. Can I schedule a callback for you?' "
                    "If they say yes, capture their preferred callback time and the phone number they want to be called at. "
                    "Once you have both, call the `record_callback_request` tool to save the details."
                ),
                "tool_choice": "auto"
            }
        }))

    async def _trigger_escalation(self):
        """Generates a summary, logs it to a file, and transfers the call to a human agent."""
        print(f"[Escalation] Triggering escalation for call {self.call_sid}")
        await asyncio.sleep(5.0) 
        
        # Check if it is business hours
        if not self.is_business_hours():
            await self._handle_after_hours_callback()
            return
            
        # 1. Generate Summary for file (Clean pure text)
        summary_text = ""
        for t in self.session_context.turns:
            u = t.user_transcript.replace('"', '').replace("'", '').strip()
            a = t.ai_response.replace('"', '').replace("'", '').strip()
            if u:
                summary_text += f"User: {u}. "
            if a:
                summary_text += f"AI: {a}. "
        
        # Generate clean spoken summary for the agent
        spoken_summary = "Conversation summary. "
        recent_turns = self.session_context.turns[-2:] # Last 2 turns
        for t in recent_turns:
            u = t.user_transcript.replace('"', '').replace("'", '').strip()
            a = t.ai_response.replace('"', '').replace("'", '').strip()
            if u:
                spoken_summary += f"User said: {u}. "
            if a:
                spoken_summary += f"AI said: {a}. "
        
        # Escape XML special characters
        spoken_summary = spoken_summary.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        
        # 2. Save Summary to JSON File
        os.makedirs("logs", exist_ok=True)
        filepath = "logs/escalations.json"
        
        # 2. Save Summary to JSON File
        filepath = "logs/escalations.json"
        escalation_data = await safe_read_json(filepath, default_value={})
        
        escalation_data[self.call_sid or "unknown"] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "caller_number": self.session_context.caller_number,
            "summary": summary_text
        }
        
        try:
            await safe_write_json(filepath, escalation_data)
            print(f"[Escalation] Summary saved to {filepath}")
        except Exception as e:
            print(f"[Escalation] Error saving summary: {e}")
            
        # Log escalation event to PostgreSQL database
        if self.call_sid:
            try:
                call_logger.log_call_event(self.call_sid, self.provider, "escalation", f"Call escalated to human agent. Spoken Summary: {spoken_summary}")
            except Exception as e:
                print(f"[Escalation] Error logging escalation event: {e}")
                
        # 3. Transfer Call (Warm Transfer using Twilio Conferences)
        if self.call_sid:
            try:
                from config import TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE_NUMBER
                from twilio.rest import Client
                
                if TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN:
                    print(f"[Escalation] Initiating transfer flow...")
                    client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
                    
                    conference_name = f"Escalation_{self.call_sid}"
                    
                    # Move current caller to conference
                    await asyncio.to_thread(
                        client.calls(self.call_sid).update,
                        twiml=f'<Response><Dial><Conference>{conference_name}</Conference></Dial></Response>'
                    )
                    
                    # Load SIP configuration dynamically
                    sip_enabled = False
                    sip_uri = None
                    sip_username = None
                    sip_password = None
                    sip_caller_id = None
                    sip_custom_headers = None
                    
                    try:
                        import json
                        with open('settings.json', 'r', encoding='utf-8') as sf:
                            sdata = json.load(sf)
                            sip_config = sdata.get('sip_trunking', {})
                            sip_enabled = sip_config.get('enabled', False)
                            sip_uri = sip_config.get('sip_uri')
                            sip_username = sip_config.get('sip_username')
                            sip_password = sip_config.get('sip_password')
                            sip_caller_id = sip_config.get('caller_id')
                            sip_custom_headers = sip_config.get('custom_headers')
                    except Exception as se:
                        print(f"[Escalation] Error loading SIP configuration: {se}")
                    
                    if sip_enabled and sip_uri:
                        target_number = sip_uri
                        if not target_number.startswith("sip:"):
                            target_number = f"sip:{target_number}"
                        if sip_custom_headers:
                            headers_list = []
                            for item in sip_custom_headers.split(','):
                                if '=' in item:
                                    k, v = item.split('=', 1)
                                    headers_list.append(f"{k.strip()}={v.strip()}")
                            if headers_list:
                                separator = "&" if "?" in target_number else "?"
                                target_number = f"{target_number}{separator}{'&'.join(headers_list)}"
                        from_number = sip_caller_id or TWILIO_PHONE_NUMBER
                        print(f"[Escalation] Routing call to SIP URI: {target_number}")
                    else:
                        target_number = config.AGENT_NUMBER
                        from_number = TWILIO_PHONE_NUMBER
                        print(f"[Escalation] Routing call to standard number: {target_number}")
                    
                    # Call the agent and join to conference
                    agent_twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
                    <Response>
                    <Say>{spoken_summary}</Say>
                    
                        <Dial>
                            <Conference>{conference_name}</Conference>
                        </Dial>
                    </Response>"""
                    
                    call_kwargs = {
                        "to": target_number,
                        "from_": from_number,
                        "twiml": agent_twiml
                    }
                    if sip_enabled and sip_uri:
                        if sip_username:
                            call_kwargs["sip_auth_username"] = sip_username
                        if sip_password:
                            call_kwargs["sip_auth_password"] = sip_password
                    
                    await asyncio.to_thread(
                        client.calls.create,
                        **call_kwargs
                    )
                    
                    print(f"[Escalation] Both parties moved to conference: {conference_name}")
                    self.is_escalated = True
                    self.end_call_requested = True
            except Exception as e:
                print(f"[Escalation] Error during transfer: {e}")
                traceback.print_exc()

    # ---- Cleanup ----

    # ---- Cleanup ----

    async def cleanup(self):
        # Record final turn if anything was buffered
        if self._current_user_transcript or self._current_ai_transcript:
            self._record_turn()
        # Print full session summary
        if self.session_context.turns:
            print(self.session_context.summary())
            
            # Save Transcript to file
            import os
            import json
            os.makedirs("logs/transcripts", exist_ok=True)
            safe_sid = self.call_sid or f"unknown_{int(time.time())}"
            filepath = f"logs/transcripts/{safe_sid}.json"
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(self.session_context.to_dict(), f, indent=4, ensure_ascii=False)
            print(f"[Session] Transcript saved to {filepath}")
            
            # --- Call Logger (Requirement) ---
            try:
                duration = int(time.time() - self.start_time)
                from datetime import datetime, timedelta
                now_dt = datetime.now()
                date_str = now_dt.strftime("%Y-%m-%d")
                end_time_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
                start_dt = now_dt - timedelta(seconds=duration)
                start_time_str = start_dt.strftime("%Y-%m-%d %H:%M:%S")

                transcript_json = json.dumps(self.session_context.to_dict(), ensure_ascii=False)
                tool_calls_str = ",".join(set(self.detected_tool_calls))
                confidences_str = ",".join(map(str, self.detected_confidences))
                
                sources = [t.data_source for t in self.session_context.turns if t.data_source != "N/A"]
                sources_str = ",".join(set(sources))
                
                outcome = "Escalated" if getattr(self, 'is_escalated', False) else "Completed"
                caller_number = self.session_context.caller_number
                caller_email = getattr(self.session_context, 'caller_email', 'Unknown')
                stream_sid = self.stream_sid
                
                sentiment = "Neutral"
                if outcome == "Escalated":
                    sentiment = "Negative"
                elif outcome == "Completed" and getattr(self, 'off_topic_count', 0) == 0:
                    sentiment = "Positive"
                
                # Construct User Turns and AI Responses JSON representations
                user_turns_dict = {
                    "started_at": self.session_context.started_at,
                    "turns": [
                        {
                            "turn": t.turn,
                            "timestamp": t.timestamp,
                            "user_stop_timestamp": t.user_stop_timestamp,
                            "user_transcript": t.user_transcript
                        }
                        for t in self.session_context.turns
                    ]
                }
                user_turns_json = json.dumps(user_turns_dict, ensure_ascii=False)

                ai_responses_dict = {
                    "started_at": self.session_context.started_at,
                    "turns": [
                        {
                            "turn": t.turn,
                            "timestamp": t.ai_timestamp or t.timestamp,
                            "ai_response": t.ai_response
                        }
                        for t in self.session_context.turns
                    ]
                }
                ai_responses_json = json.dumps(ai_responses_dict, ensure_ascii=False)
                
                layer_ids_list = [str(t.layer_id) for t in self.session_context.turns if t.layer_id is not None]
                layer_ids_str = ",".join(layer_ids_list)
                
                call_logger.log_call(
                    call_sid=self.call_sid,
                    caller_number=caller_number,
                    date=date_str,
                    start_time=start_time_str,
                    end_time=end_time_str,
                    duration=duration,
                    transcript=transcript_json,
                    tool_calls=tool_calls_str,
                    data_sources=sources_str,
                    outcome=outcome,
                    confidence_scores=confidences_str,
                    off_topic_count=getattr(self, 'off_topic_count', 0),
                    sentiment=sentiment,
                    stream_sid=stream_sid,
                    caller_email=caller_email,
                    user_turns=user_turns_json,
                    ai_responses=ai_responses_json,
                    layer_ids=layer_ids_str
                )
            except Exception as e:
                print(f"[Logger] Error logging call: {e}")
                traceback.print_exc()
            
        print("[Call] Handler cleanup complete")
        
        # Immediately disconnect the Twilio call via REST API to ensure no lag
        if self.call_sid and not getattr(self, 'is_escalated', False):
            try:
                from config import TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN
                from twilio.rest import Client
                if TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN:
                    print(f"[Call] Terminating Twilio call {self.call_sid} via API...")
                    client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
                    await asyncio.to_thread(
                        client.calls(self.call_sid).update,
                        status="completed"
                    )
                    print(f"[Call] Successfully sent completed status for {self.call_sid}.")
            except Exception as e:
                print(f"[Call] Failed to terminate Twilio call via API: {e}")

    async def run(self, twilio_ws):
        openai_task = None
        twilio_task = None
        timeout_task = None

        try:
            await self.connect_openai()

                        # Initialise session context with call identifiers
            self.session_context.started_at = datetime.now().strftime("%H:%M:%S")
            openai_task = asyncio.create_task(self.handle_openai_messages(twilio_ws))
            twilio_task = asyncio.create_task(self.handle_twilio_messages(twilio_ws))
            timeout_task = asyncio.create_task(self._monitor_timeouts())

            done, pending = await asyncio.wait(
                {openai_task, twilio_task},
                return_when=asyncio.FIRST_COMPLETED
            )

            for task in done:
                exc = task.exception()
                if exc:
                    raise exc

            self.end_call_requested = True
            for task in pending:
                await self._cancel_task(task)

        except Exception:
            raise
        finally:
            self.end_call_requested = True
            if self.openai_ws:
                with suppress(Exception):
                    await self.openai_ws.close()
            await self._cancel_task(openai_task)
            await self._cancel_task(twilio_task)
            await self._cancel_task(timeout_task)
            await self.cleanup()