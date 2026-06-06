# QUICK REFERENCE: Key Data Structures & Variables

## 🗂️ CORE DATA STRUCTURES

### 1. TurnRecord [Line 68]
Represents a single conversation turn with all metadata:
```python
@dataclass
class TurnRecord:
    turn: int                           # Turn number (1, 2, 3...)
    timestamp: str                      # HH:MM:SS when turn started
    user_transcript: str = ""           # What user said
    ai_response: str = ""               # What AI responded
    data_source: str = "Knowledge Base" # "Real-time API", "Solr", "System", "N/A"
    layer_id: Optional[int] = None      # 1 = API, 2 = Solr, None = No source
    ai_timestamp: Optional[str] = None  # HH:MM:SS when AI started responding
```

### 2. SessionContext [Line 101]
Accumulates all turns for one call:
```python
@dataclass
class SessionContext:
    call_sid: str = ""                  # Unique call identifier
    stream_sid: str = ""                # Twilio stream ID
    caller_number: str = "Unknown"      # Phone number
    caller_email: str = "Unknown"       # Email
    started_at: str = ""                # HH:MM:SS call started
    turns: List[TurnRecord] = []        # All turns in conversation
```

**Saved as JSON to:** `logs/transcripts/{call_sid}.json`

---

## 🔧 HANDLER STATE VARIABLES

### Twilio & Call Management [Lines 154-165]
```python
self.stream_sid: Optional[str]         # Twilio stream identifier
self.call_sid: Optional[str]           # Twilio call identifier
self.turn: int = 1                     # Current turn counter
self.end_call_requested: bool = False  # Signal to exit
self.greeting_done: bool = False       # Flag: greeting complete → enable tools
self._last_activity_time: float        # For inactivity timeout monitoring
self.max_duration: int = 1800          # 30-minute hard limit
self.silence_timeout: int = 60         # 60-second silence limit
```

### Current Turn Buffers [Lines 178-188]
```python
self._current_user_transcript: str = ""    # User's latest statement
self._current_ai_transcript: str = ""      # AI's latest response
self._turn_start_timestamp: str = ""       # HH:MM:SS when turn began
self._current_ai_timestamp: Optional[str]  # HH:MM:SS when AI responded
self._current_layer_id: Optional[int]      # 1 = API, 2 = Solr
self._current_source: str = "N/A"          # Name of answering source
self._filler_sent: bool = False            # Were filler words sent?
```

### Intent & Topic Tracking [Lines 167-177]
```python
self.detected_intents: List[str] = []           # All intents detected
self.detected_confidences: List[float] = []     # Confidence for each
self.off_topic_count: int = 0                   # Lifetime off-topic count
self.consecutive_off_topic_count: int = 0       # Consecutive off-topic limit
self.off_topic_limit: int = 3                   # Max consecutive before escalate
self.topic_boundary: str                        # Allowed topics (from settings)
```

### Escalation & Call Control [Lines 190-195]
```python
self.pending_escalation: bool = False   # Flag: transfer after response
self.is_escalated: bool = False         # Flag: skip termination if escalated
self._goodbye_fired: bool = False       # Flag: end-call once
self.api_connector: ExternalAPIConnector # API search handler
```

### Persona Settings [Lines 197-212]
```python
self.verbal_cue: str = "As of now..."           # Standard opening phrase
self.redirect_message: str = "..."              # What to say if off-topic
self.transfer_message: str = "..."              # What to say before transfer
self.search_query_topics: str = "..."           # Topics requiring search (CSV)
self.search_knowledge_base: str = "..."         # Knowledge topics (CSV)
```

---

## 📊 FUNCTION-LEVEL VARIABLES (When Processing Intent)

### In `response.function_call_arguments.done` [Lines 572-630]

**From OpenAI Tool Call:**
```python
call_id: str                    # Unique call identifier for this tool invocation
name: str                       # Tool name: analyze_user_input | search_knowledge_base | ...
args_str: str                   # JSON string of arguments
args: dict                      # Parsed arguments JSON

# For analyze_user_input:
intent: str                     # "room_inquiry", "pricing_inquiry", "off_topic", etc.
confidence: float               # 0.0 to 1.0 confidence in intent
is_on_topic: bool              # True if within topic_boundary
search_query: str              # Optional search terms to use
clarification_msg: str         # If ambiguous, what to ask clarification about

# Check results:
is_allowed: bool               # Passes guardrail (on-topic, not escalated)
guardrail_msg: str            # Message if guardrail triggered
```

### In `search_knowledge_base` Tool [Lines 621-665]

**Parallel Search Results:**
```python
solr_results: List[dict]       # List of matching docs from Solr
    ├─ [0]: {"content": "...", "score": 0.95}
    ├─ [1]: {"content": "...", "score": 0.82}
    └─ [2]: {"content": "...", "score": 0.71}

api_result: str or dict        # Response from external API
    ├─ If success: JSON response text
    ├─ If empty: "{}", "[]", "null", ""
    └─ If error: "API Error: ..."

# Layer Selection Logic:
if api_result:
    selected_layer = 1         # Use Real-time API
    confidence = 1.0
elif solr_results:
    selected_layer = 2         # Use Solr
    confidence = solr_results[0]['score']
else:
    selected_layer = None      # No source found
    confidence = 0.0
```

---

## 🔄 SESSION LIFECYCLE

### 1. **Initialization** [Line 1322: `async def run()`]
```python
self.session_context = SessionContext()
self.session_context.started_at = datetime.now().strftime("%H:%M:%S")
```

### 2. **First Event** → Greeting Sent [Line 225]
```python
# No tools enabled during greeting phase
max_output_tokens: 50
tools: []
tool_choice: "none"
```

### 3. **Greeting Completes** → Tools Enabled [Line 402: `response.done`]
```python
if not self.greeting_done:
    self.greeting_done = True
    # Re-send session config with tools enabled:
    tools: [analyze_user_input, search_knowledge_base, record_callback_request]
    tool_choice: "required"
```

### 4. **Every User Turn** → Pipeline [Line 341-550]
```
1. capture user transcript
2. detect intent (analyze_user_input tool)
3. check guardrails
4. decide routing (knowledge/inquiry/support/goodbye)
5. if inquiry → search
6. generate response
7. capture AI response
```

### 5. **Interruption** → Turn Record [Line 367-395]
```python
# When user starts speaking again:
if self._current_user_transcript or self._current_ai_transcript:
    self._record_turn()
self.turn += 1
# Reset buffers, wait for next turn
```

### 6. **Call Ends** → Save Session [Line 1204: `async def cleanup()`]
```python
summary = self.session_context.summary()  # Print session
filepath = f"logs/transcripts/{self.call_sid}.json"
# Save complete transcript with all turns
```

---

## 📍 KEY DECISION POINTS

### Greeting Phase? [Line 399-401]
```
if not self.greeting_done:
    → Send greeting, no tools
else:
    → User turn, enable tools
```

### Intent Type? [Line 593-607]
```
if intent ends with "_knowledge":
    → Answer from system prompt (no search)
elif intent ends with "_inquiry":
    → Call search_knowledge_base tool
elif "support" or "transfer" in intent:
    → Set pending_escalation = True
elif intent == "goodbye":
    → Set _goodbye_fired = True
else:
    → Continue with auto tool choice
```

### On-Topic Check? [Line 613-627]
```
if not is_on_topic:
    consecutive_off_topic_count++
    if consecutive_off_topic_count >= off_topic_limit:
        → pending_escalation = True
    else:
        → Send redirect message
elif clarification_msg:
    → Send clarification question
else:
    → Proceed to routing
```

### Layer Selection? [Line 628-646]
```
if api_result exists and is valid:
    → Layer 1 (Real-time API) - Confidence: 1.0
elif solr_results exist:
    → Layer 2 (Solr) - Confidence: top_match.score
else:
    → No source - Generic fallback
```

---

## 📝 LOGGING MAP

For debugging, here's where to find logs:

| Action | Log Pattern | Line | File |
|--------|------------|------|------|
| User speaks | `[Transcript] User said (EN): '...'` | 351 | console |
| AI responds | `[Transcript] AI said: '...'` | 358 | console |
| Intent detected | `[Intent] Detected: room_inquiry (0.95)` | 604 | console |
| Search started | `[Search] Searching Solr Database for: ...` | 622 | console |
| API found result | `[OK] Resolved to: API (Layer 1)` | 633 | console |
| Solr found result | `[OK] Resolved to: Solr (Layer 2)` | 638 | console |
| No source found | `[WARN] No source found for query.` | 645 | console |
| Off-topic detected | `[GUARDRAIL] Off-topic query detected.` | 617 | console |
| Escalation triggered | `[Session] Pending escalation detected.` | 407 | console |
| Turn saved | `[Session] Turn 2 recorded.` | 982 | console |
| Call ended | `[Session] Wrap-up phrase detected.` | 362 | console |
| Session saved | `[Session] Transcript saved to logs/transcripts/` | 1215 | console + file |

---

## 🎯 FROM USER TO RESPONSE: VARIABLE JOURNEY

```
┌─────────────────────────────────────────────────────┐
│ User: "How many rooms are available?"               │
└──────────────────────────┬──────────────────────────┘
                           ↓
    ┌─────────────────────────────────────────────────┐
    │ Captured into: _current_user_transcript          │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ analyze_user_input() tool executes               │
    │ ├─ intent = "room_inquiry"                       │
    │ ├─ confidence = 0.95                             │
    │ └─ is_on_topic = true                            │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ Route: INQUIRY → search_knowledge_base() needed   │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ Parallel search:                                 │
    │ ├─ Solr query → []                               │
    │ └─ API query → {available_rooms: 5}              │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ Layer 1 selected (API has answer)                │
    │ ├─ _current_layer_id = 1                         │
    │ ├─ _current_source = "Real-time API"             │
    │ └─ Confidence = 1.0                              │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ Context sent to OpenAI:                          │
    │ "[Layer: 1 | Source: Real-time API]"            │
    │ "{available_rooms: 5}"                           │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ OpenAI generates + speaks:                       │
    │ "As of now, there are 5 rooms available."        │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ Captured into: _current_ai_transcript            │
    │ "As of now, there are 5 rooms available."        │
    └──────────────────────────┬──────────────────────┘
                               ↓
    ┌─────────────────────────────────────────────────┐
    │ User interrupts → turn recorded:                 │
    │ {                                                │
    │   "turn": 2,                                     │
    │   "user_transcript": "How many rooms...?",       │
    │   "ai_response": "As of now, there are 5...",    │
    │   "layer_id": 1,                                 │
    │   "data_source": "Real-time API"                 │
    │ }                                                │
    └─────────────────────────────────────────────────┘
```

---

## 🔗 IMPORTANT: Connecting Events to Variables

| OpenAI Event | Handler Code | Buffers Affected |
|-------------|------------|-----------------|
| `input_audio_transcription.completed` | Line 341 | `_current_user_transcript` |
| `response.output_audio_transcript.done` | Line 353 | `_current_ai_transcript` |
| `response.function_call_arguments.done` | Line 572 | `_current_layer_id`, `_current_source` |
| `input_audio_buffer.speech_started` | Line 367 | All buffers cleared → turn recorded |
| `response.done` | Line 399 | `greeting_done` flag set |

---

## ⚠️ CRITICAL ISSUE RECAP

**Why transcripts are truncated:**
- Line 367: User interrupts (`input_audio_buffer.speech_started`) 
- Line 375: Immediately records turn
- **BUG**: Line 353's `response.output_audio_transcript.done` might arrive AFTER turn already recorded
- Result: Incomplete `_current_ai_transcript` saved to transcript

**Solution**: Add delay at Line 375 to wait for final transcript before recording.
