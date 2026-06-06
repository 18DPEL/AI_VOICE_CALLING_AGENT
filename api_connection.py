import os
import httpx
import logging
import json
import re
from typing import Any, Dict, Optional, List, Tuple
from datetime import datetime
from pathlib import Path

# Setup logging
logger = logging.getLogger("api_connection")

class APIConnectionError(Exception):
    """Custom exception for API-related failures."""
    def __init__(self, message: str, status_code: Optional[int] = None, response: Optional[str] = None):
        super().__init__(message)
        self.status_code = status_code
        self.response = response

class ExternalAPIConnector:
    """
    Pluggable API Connector Framework.
    Matches user query to intents defined in api_connectors.json.
    """
    def __init__(self, config_path: str):
        self.config_path = Path(config_path)
        self.connectors = {}
        self.intents = []
        self.load_config()

    def load_config(self):
        """Loads and parses the api_connectors.json, substituting environment variables."""
        if not self.config_path.exists():
            logger.warning(f"Config file not found: {self.config_path}")
            return

        try:
            raw_content = self.config_path.read_text(encoding="utf-8")
            # Substitute environment variables ${VAR_NAME}
            def replace_env(match):
                var_name = match.group(1)
                return os.environ.get(var_name, match.group(0))
            
            content = re.sub(r"\$\{([^}]+)\}", replace_env, raw_content)
            data = json.loads(content)
            
            self.connectors = {c['id']: c for c in data.get('connectors', [])}
            self.intents = data.get('intents', [])
            logger.info(f"[OK] Loaded {len(self.connectors)} connectors and {len(self.intents)} intents.")
        except Exception as e:
            logger.error(f"[ERROR] Failed to load API config: {e}")

    def match_intent(self, user_query: str) -> Optional[Dict[str, Any]]:
        """Finds the best matching intent based on regex patterns."""
        best_match = None
        highest_priority = -1

        for intent in self.intents:
            for pattern in intent.get('patterns', []):
                try:
                    if re.search(pattern, user_query, re.IGNORECASE):
                        if intent.get('priority', 0) > highest_priority:
                            highest_priority = intent.get('priority', 0)
                            best_match = intent
                        break
                except Exception as e:
                    logger.error(f"Invalid regex pattern {pattern}: {e}")
                    continue
        return best_match

    def extract_params(self, intent: Dict[str, Any], user_query: str) -> Dict[str, Any]:
        """Extracts parameters from the user query using the intent's regex."""
        params = intent.get('default_params', {}).copy()
        regex = intent.get('param_extract_regex')
        
        if regex:
            try:
                match = re.search(regex, user_query, re.IGNORECASE)
                if match:
                    extracted = match.groupdict()
                    # Merge extracted groups into params, removing None values
                    params.update({k: v for k, v in extracted.items() if v is not None})
                    if 'room_type' in params and isinstance(params['room_type'], str):
                        params['room_type'] = params['room_type'].capitalize()
            except Exception as e:
                logger.error(f"Regex extraction failed: {e}")
        
        return params

    def call_operation(self, operation_str: str, params: Dict[str, Any]) -> str:
        """Executes the mapped API operation (hotel_api.available_count -> call_rest_api)."""
        try:
            if '.' not in operation_str:
                return f"Error: Invalid operation format {operation_str}"
                
            conn_id, op_id = operation_str.split('.', 1)
            connector = self.connectors.get(conn_id)
            if not connector:
                return f"Error: Connector {conn_id} not found."

            operation = next((op for op in connector.get('operations', []) if op['id'] == op_id), None)
            if not operation:
                return f"Error: Operation {op_id} not found in connector {conn_id}."

            # Build URL path with params (e.g., /api/rooms/{room_id})
            path = operation['path']
            # We copy params to avoid mutating original
            current_params = params.copy()
            
            # Substitute path parameters
            for key in list(current_params.keys()):
                placeholder = "{" + key + "}"
                if placeholder in path:
                    val = current_params.pop(key)
                    if val is not None and str(val).strip() != "":
                        path = path.replace(placeholder, str(val))

            # Senior Check: If path still has placeholders, we are missing required data
            if "{" in path and "}" in path:
                remaining = re.findall(r"\{([^}]+)\}", path)
                logger.warning(f"Aborting API call: Missing required path parameters: {remaining}")
                return f"Error: I need the {', '.join(remaining)} to look that up. Could you please provide it?"

            # Perform call
            if operation.get('type') == 'rest':
                result = call_rest_api(
                    path=path,
                    method=operation.get('method', 'GET'),
                    params=current_params if operation.get('method') == 'GET' else None,
                    json_data=current_params if operation.get('method') != 'GET' else None,
                    headers=connector.get('default_headers'),
                    base_url_override=connector.get('base_url')
                )
            else:
                # GraphQL Logic
                result = call_graphql_api(
                    query=operation.get('graphql_query', ''), 
                    variables=current_params,
                    base_url_override=connector.get('base_url')
                )

            # Filter response if response_select is present
            if 'response_select' in operation and isinstance(result, dict):
                # Dot-notation support could be added here if needed
                filtered = {}
                for key in operation['response_select']:
                    if key in result:
                        filtered[key] = result[key]
                result = filtered if filtered else result

            return json.dumps(result, indent=2)

        except Exception as e:
            logger.error(f"❌ API Execution failed: {e}")
            return f"API Error: {str(e)}"

    def search_external(self, user_query: str) -> Optional[str]:
        """High-level method to match and execute an API call."""
        intent = self.match_intent(user_query)
        if not intent:
            return None
        
        logger.info(f"[TARGET] Matched Intent: {intent['id']}")
        params = self.extract_params(intent, user_query)
        return self.call_operation(intent['operation'], params)

# --- BASE API CLIENTS ---

def get_deployment_config() -> Dict[str, str]:
    return {
        "rest_base_url": os.environ.get("HOTEL_API_BASE_URL", "https://api.example.com/v1"),
        "graphql_base_url": os.environ.get("GRAPHQL_API_BASE_URL", "https://api.example.com/graphql"),
        "api_key": os.environ.get("DEPLOYMENT_API_KEY", ""),
        "timeout": float(os.environ.get("API_TIMEOUT", "15.0"))
    }

def call_rest_api(path: str, method: str = "GET", params: Optional[Dict[str, Any]] = None, 
                  json_data: Optional[Dict[str, Any]] = None, headers: Optional[Dict[str, str]] = None,
                  base_url_override: Optional[str] = None) -> Dict[str, Any]:
    config = get_deployment_config()
    base_url = base_url_override or config['rest_base_url']
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    
    # Senior Cleanup: Remove empty params to avoid 422 errors from strict APIs
    if params:
        params = {k: v for k, v in params.items() if v is not None and str(v).strip() != ""}
    
    with httpx.Client(timeout=config['timeout']) as client:
        logger.info(f"[REST] {method} {url}")
        response = client.request(method, url, params=params, json=json_data, headers=headers)
        response.raise_for_status()
        return response.json()

def call_graphql_api(query: str, variables: Optional[Dict[str, Any]] = None,
                      base_url_override: Optional[str] = None) -> Dict[str, Any]:
    config = get_deployment_config()
    url = base_url_override or config['graphql_base_url']
    
    with httpx.Client(timeout=config['timeout']) as client:
        logger.info(f"[GQL] {url}")
        response = client.post(url, json={"query": query, "variables": variables})
        response.raise_for_status()
        return response.json().get("data", {})
