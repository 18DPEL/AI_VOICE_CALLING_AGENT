# USER QUERY FLOW - DETAILED BREAKDOWN

## 📌 Overview
The system handles user queries through a **multi-stage pipeline** combining OpenAI's Realtime API with Twilio voice integration. Here's how a user query flows from start to finish.

---

## 🔄 STAGE 1: AUDIO CAPTURE & TRANSCRIPTION

### Entry Point: `handle_twilio_messages()` [Line 776]
```
User speaks → Twilio receives audio → WebSocket sends to OpenAI
```

**Process:**
1. Twilio captures voice input through WebSocket (TwiML streaming)
2. Audio forwarded to OpenAI Realtime API as PCM/PCMU format
3. OpenAI transcribes using Whisper model

**Key Event:** `conversation.item.input_audio_transcription.completed` [Line 341]
- OpenAI sends transcript of what user said
- Code captures: `self._current_user_transcript`
- Logs: `[Transcript] User said (EN): '{transcript}'`

```python
elif msg_type == "conversation.item.input_audio_transcription.completed":
    transcript = data.get("transcript", "").strip()
    if transcript:
        self._current_user_transcript = transcript  # ← Store user query
        print(f"[Transcript] User said (EN): '{transcript}'")
```

---

## 🎯 STAGE 2: INTENT ANALYSIS & VALIDATION

### When Does This Trigger?
After greeting phase completes. Session update sent with tools enabled [Line 402-465]

### Tool 1: `analyze_user_input()` - Intent Detection

**Function Call Event:** `response.function_call_arguments.done` [Line 572] with `name == "analyze_user_input"`

**Analyzes:**
```
1. Intent Classification
   - room_inquiry, booking_inquiry, pricing_inquiry, etc.

2. Confidence Score
   - 0.0 to 1.0 (how sure the AI is)

3. On-Topic Check
   - Verified against `topic_boundary` from settings.json
   - Example boundary: "hotel rooms, pricing, bookings"

4. Search Query Detection
   - For knowledge/inquiry intents, determines if search needed
```

**Code Flow:**
```python
args = json.loads(args_str)  # Parse function arguments from OpenAI
is_on_topic = args.get("is_on_topic", True)
search_query = args.get("search_query", "").strip()
intent = args.get("intent", "other")
confidence = float(args.get("intent_confidence", 1.0))

print(f"[Intent] Detected: {intent} (On-topic: {is_on_topic}, Confidence: {confidence})")
```

---

## 🚦 STAGE 3: GUARDRAIL & BOUNDARY CHECKS

### Decision Point: Is Query On-Topic?

**If OFF-TOPIC:**
```
OFF-TOPIC COUNTER LOGIC [Line 613]:
├─ Increment: consecutive_off_topic_count++
├─ Check: Is count >= off_topic_limit (default: 3)?
│   ├─ YES → ESCALATION TRIGGERED (transfer to support)
│   └─ NO → Redirect message sent, ask to stay on-topic
```

**Code:**
```python
is_allowed, guardrail_msg, self.consecutive_off_topic_count = check_topic_boundary(
    intent=intent,
    is_on_topic=is_on_topic,
    current_off_topic_count=self.consecutive_off_topic_count,
    off_topic_limit=self.off_topic_limit,
    redirect_message=self.redirect_message,
    transfer_message=self.transfer_message
)

if not is_allowed:
    if self.consecutive_off_topic_count >= self.off_topic_limit:
        self.pending_escalation = True  # ← Flag for escalation
```

**If AMBIGUOUS (Confidence < 0.70):**
```
Request clarification from user asking specific question
```

**If ON-TOPIC:**
```
Proceed to next stage based on intent type
```

---

## 🔍 STAGE 4: SMART ROUTING BY INTENT TYPE

### Route 1: Knowledge Intent (FAQ)
**Examples:** `hotel_knowledge`, `company_knowledge`, `policies_knowledge`

```python
if (intent.endswith("_knowledge") or "knowledge" in intent):
    print(f"[FAQ] FAQ intent detected: {intent}. Skipping Solr database.")
    self._current_layer_id = None
    self._current_source = "System Context"
    # Answer from system prompt - no search needed
```

### Route 2: Inquiry Intent - SEARCH TRIGGERED
**Examples:** `room_inquiry`, `pricing_inquiry`, `booking_inquiry`

**Tool 2 Called:** `search_knowledge_base()` [Line 621]

```python
elif intent.endswith("_inquiry") or "inquiry" in intent:
    output_data["search_results"] = "COMMAND: This is an inquiry. Please call search_knowledge_base tool."
```

### Route 3: Support/Transfer Intent
```python
elif "support" in intent or "transfer" in intent or "human" in intent:
    self.pending_escalation = True
    # Queue for escalation to human agent
```

### Route 4: Goodbye Intent
```python
if intent == "goodbye":
    self._goodbye_fired = True
    # Send goodbye message and end call
```

---

## 🔎 STAGE 5: KNOWLEDGE BASE SEARCH (DUAL-LAYER)

### Tool Execution: `search_knowledge_base()` [Line 621]

**Parallel Search Pattern:**
```python
async def do_search():
    t1 = asyncio.to_thread(search_knowledge, query, limit=4, min_score=0.8)  # Solr DB
    t2 = asyncio.to_thread(self.api_connector.search_external, query)         # External API
    return await asyncio.gather(t1, t2)

solr_results, api_result = await run_with_filler(self.openai_ws, do_search(), timeout=1.5)
```

**Two Search Layers:**

| Layer | Source | Used When | Confidence | Code |
|-------|--------|-----------|------------|------|
| **Layer 1** | External API (Real-Time) | API has fresh result | 1.0 (highest priority) | Line 628-633 |
| **Layer 2** | Solr Vector Database | API empty, Solr has match | Match score (0-1) | Line 634-641 |
| **Fallback** | N/A | Both empty | N/A | Line 642-646 |

**Selection Logic:**
```python
if api_result and not api_result.startswith("API Error:") and not api_is_empty:
    # Use Layer 1 (Real-time API)
    self._current_layer_id = 1
    self._current_source = "Real-time API"
    context = f"[Layer: 1 | Source: Real-time API | Confidence: 1.0]\n{api_result}"
    
elif solr_results:
    # Use Layer 2 (Solr)
    self._current_layer_id = 2
    self._current_source = "Solr Knowledge"
    confidence = round(top_match['score'], 2)
    context = f"[Layer: 2 | Source: Solr Knowledge | Confidence: {confidence}]\n{formatted_results}"
    
else:
    # Neither source has answer
    self._current_layer_id = None
    self._current_source = "N/A"
    context = "No specific information found. Please apologize and offer general help."
```

**Result Recording:**
- Stores `_current_layer_id` and `_current_source` for session transcript
- These appear in final transcript JSON as metadata

---

## 💬 STAGE 6: RESPONSE GENERATION (OpenAI)

### Step 1: Send Tool Result to OpenAI
```python
tool_result = json.dumps({
    "type": "conversation.item.create",
    "item": {
        "type": "function_call_output",
        "call_id": call_id,
        "output": context  # ← Search results + layer info
    }
})
await self.openai_ws.send(tool_result)
```

### Step 2: Trigger Response Generation
```python
await self.openai_ws.send(json.dumps({
    "type": "response.create",
    "response": {"tool_choice": "auto"}
}))
```

### Step 3: OpenAI Generates & Speaks
- OpenAI uses the context (search results) + system prompt
- Generates natural language response
- Encodes as audio and streams to Twilio

### Step 4: Capture AI Response Transcript
**Event:** `response.output_audio_transcript.done` [Line 353]

```python
elif msg_type == "response.output_audio_transcript.done":
    transcript = data.get("transcript", "").strip()
    if transcript:
        self._current_ai_transcript = transcript  # ← Store AI response
        print(f"[Transcript] AI said: '{transcript}'")
```

---

## 📤 STAGE 7: AUDIO OUTPUT TO USER

**Process:**
1. OpenAI Realtime API sends audio chunk via `response.audio.delta` [Line 327]
2. Decode base64 audio
3. Send to Twilio WebSocket as media event
4. Twilio plays audio to caller

```python
elif msg_type == "response.audio.delta":
    audio_b64 = data.get("delta")
    if audio_b64 and self.stream_sid:
        # Send audio to Twilio
        provider_msg = json.dumps({
            "event": "media",
            "streamSid": self.stream_sid,
            "media": {"payload": audio_b64}
        })
        await self._twilio_send(twilio_ws, provider_msg)
```

---

## ⏹️ STAGE 8: TURN RECORDING & STATE MANAGEMENT

### Turn Recording Happens At:
1. **User interrupts AI** → `input_audio_buffer.speech_started` [Line 367]
2. **Call ends** → Cleanup phase [Line 1204]

### Recording Function: `_record_turn()` [Line 965]
```python
def _record_turn(self):
    """Captures the current turn and adds it to the session context."""
    if not self._current_user_transcript and not self._current_ai_transcript:
        return
    
    record = TurnRecord(
        turn=self.turn,
        timestamp=self._turn_start_timestamp,
        user_transcript=self._current_user_transcript,
        ai_response=self._current_ai_transcript,        # ← AI response text
        layer_id=self._current_layer_id,                # ← Layer 1 or 2
        data_source=self._current_source,               # ← API or Solr
        ai_timestamp=self._current_ai_timestamp
    )
    self.session_context.add_turn(record)
    print(f"[Session] Turn {self.turn} recorded.")
```

### What Goes Into Session Context:
```json
{
    "turn": 2,
    "timestamp": "11:50:15",
    "user_transcript": "Can you please tell me how many rooms are available?",
    "ai_response": "As of now, there are 5 rooms available.",
    "data_source": "Real-time API",
    "layer_id": 1,
    "ai_timestamp": "11:50:30"
}
```

---

## 💾 STAGE 9: SESSION PERSISTENCE

### Final Save: When Call Ends [Line 1215]
```python
filepath = f"logs/transcripts/{self.call_sid}.json"
session_data = self.session_context.to_dict()
# Saved as JSON for analytics, debugging, compliance
```

**Session Summary Display:**
```
📋 Session Summary | SID=CA61966028... | Lang=English
  Turn 1 [11:50:10] | User: '' | AI: 'Hello! How can I help you today?'
  Turn 2 [11:50:15] [Layer 1] | User: 'how many rooms?' | AI: 'As of now, there are 5 rooms available.'
```

---

## 🔁 INTERRUPTION HANDLING

### When User Interrupts AI:
```
AI is speaking → User starts talking
         ↓
input_audio_buffer.speech_started fires [Line 367]
         ↓
Current turn recorded with whatever transcript exists
         ↓
Buffers cleared: _current_user_transcript = ""
         ↓
Turn counter incremented: self.turn += 1
         ↓
Wait for next user transcript
```

**⚠️ THIS IS THE BUG:** Incomplete transcripts recorded because interrupt happens BEFORE final transcript arrives!

---

## 🎯 KEY BUFFERS TO TRACK

| Buffer | Purpose | Cleared When |
|--------|---------|--------------|
| `_current_user_transcript` | Stores what user just said | User starts speaking again |
| `_current_ai_transcript` | Stores what AI just said | User starts speaking again |
| `_current_layer_id` | Which data source answered (1/2/None) | Turn ends |
| `_current_source` | Name of source (API/Solr/System) | Turn ends |
| `_turn_start_timestamp` | HH:MM:SS when turn started | Turn ends |

---

## 📊 DECISION TREE SUMMARY

```
User Query
    ↓
Transcribed
    ↓
├─ Check: Greeting phase? 
│   ├─ YES → Send greeting (no tools)
│   └─ NO → Continue
├─ Intent Analysis (analyze_user_input)
│   ├─ OFF-TOPIC → Redirect or Escalate
│   ├─ AMBIGUOUS → Ask clarification
│   └─ ON-TOPIC → Route by type
│       ├─ KNOWLEDGE → Answer from system prompt
│       ├─ INQUIRY → search_knowledge_base()
│       │   ├─ Check API (Layer 1)
│       │   ├─ Check Solr (Layer 2)
│       │   └─ Fallback (no source)
│       ├─ SUPPORT → Escalate
│       └─ GOODBYE → End call
└─ Generate response
    ↓
Response sent to user
    ↓
Turn recorded
    ↓
Wait for next query
```

---

## 🔧 DEBUG LOGGING POINTS

To trace any query, look for these logs:

| Log Prefix | What's Happening | File:Line |
|-----------|-----------------|-----------|
| `[Transcript]` | User/AI speech captured | 347, 358 |
| `[Intent]` | Intent detection results | 604 |
| `[Search]` | Knowledge base lookup | 622 |
| `[OK]` | Search found answer in Layer | 633, 638 |
| `[WARN]` | No source found | 645 |
| `[Session]` | Turn recorded | 982 |
| `[GUARDRAIL]` | Off-topic detected | 617 |

---

## Example: Complete Query Flow

```
11:50:15 - User: "Can you please tell me how many rooms are available?"

[Step 1] Audio captured & transcribed
    └─ _current_user_transcript = "Can you please tell me how many rooms are available?"

[Step 2] Intent Analysis triggered
    ├─ Intent = "room_inquiry"
    ├─ is_on_topic = true
    ├─ confidence = 0.95

[Step 3] On-Topic Decision
    └─ PASS → Route to INQUIRY handler

[Step 4] search_knowledge_base() called
    ├─ Query Solr → [No results]
    ├─ Query API → {"available_rooms": 5}
    └─ Layer 1 Selected (API found answer)

[Step 5] Send search result to OpenAI
    └─ context = "[Layer: 1 | Source: Real-time API | Confidence: 1.0]\n{available_rooms: 5}"

[Step 6] OpenAI generates response
    └─ "As of now, there are 5 rooms available."

[Step 7] Response sent to user via audio

[Step 8] Capture AI response
    └─ _current_ai_transcript = "As of now, there are 5 rooms available."

[Step 9] User hears response, waits for next query

[Step 10] User starts speaking OR timeout
    └─ Turn recorded:
       {
         "turn": 2,
         "user_transcript": "Can you please tell me how many rooms are available?",
         "ai_response": "As of now, there are 5 rooms available.",
         "layer_id": 1,
         "data_source": "Real-time API"
       }
```
