import asyncio
import json
import logging
import random

logger = logging.getLogger(__name__)

FILLER_MESSAGES = [
    "Let me check that for you...",
    "One moment please...",
    "Looking that up now...",
    "I'm checking the details right now...",
    "Please give me a second while I pull that up..."
]

async def run_with_filler(openai_ws, retrieval_coro, timeout: float = 1.5):
    """
    Runs a retrieval coroutine. If it takes longer than `timeout` seconds,
    sends a filler message via the OpenAI WebSocket to prevent awkward silence.
    """
    task = asyncio.create_task(retrieval_coro)
    timer_task = asyncio.create_task(asyncio.sleep(timeout))
    
    done, pending = await asyncio.wait(
        [task, timer_task],
        return_when=asyncio.FIRST_COMPLETED
    )
    
    if timer_task in done and task in pending:
        # Timeout reached before retrieval finished. Play filler!
        filler_message = random.choice(FILLER_MESSAGES)
        logger.info(f"[Filler] Retrieval taking > {timeout}s. Playing filler: '{filler_message}'")
        try:
            await openai_ws.send(json.dumps({
                "type": "response.create",
                "response": {
                    "instructions": f"The system is currently fetching data and the user is waiting. You MUST say this exact filler phrase word-for-word and then STOP: '{filler_message}'",
                    "tool_choice": "none"
                }
            }))
        except Exception as e:
            logger.error(f"[Filler] Error sending filler: {e}")
            
        # Now wait for the actual retrieval to finish
        result = await task
    else:
        # Retrieval finished before timeout
        timer_task.cancel()
        result = task.result()
        
    return result
