import os
import time
import sys
import io
import logging
import json
from pathlib import Path
import platform
from functools import wraps
from urllib.parse import quote_plus

# Set stdout encoding to UTF-8 to support currency symbols (like ₹)
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
from langchain_openai import ChatOpenAI
from langchain_groq import ChatGroq
from dotenv import load_dotenv
load_dotenv()

from langchain_community.utilities import SQLDatabase
from langchain_community.agent_toolkits import SQLDatabaseToolkit
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from langchain.agents import create_agent
from config import DATABASE_URL

os.environ["GROQ_API_KEY"] = os.getenv("GROQ_API_KEY")

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CLIENT_CONFIG_FILE = Path("settings.json")

def retry_with_backoff(max_retries=5, base_delay=1):
    """Decorator to retry functions with exponential backoff for rate limiting."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    error_str = str(e)
                    if ("429" in error_str or "Too Many Requests" in error_str) and attempt < max_retries - 1:
                        delay = base_delay * (2 ** attempt) + (attempt * 0.5)
                        logger.warning(f"Rate limited (429). Retry {attempt + 1}/{max_retries} in {delay:.2f} seconds...")
                        time.sleep(delay)
                    else:
                        raise
        return wrapper
    return decorator

class DatabaseQueryTool:
    """
    A specialized tool for executing structured SQL queries against the client database.
    Now SMART and Dynamic via settings.json.
    """
    def __init__(self):
        self.config = {}
        self.engine = None
        self.Session = None
        self.cols = []
        self.questions = []
        self.mapping = {}
        
        self.db = None
        self.model = None
        self.toolkit = None
        self.tools = None
        self.agent = None
        
        self.load_client_config()

    def load_client_config(self):
        """Loads client database connection and mapping details from JSON."""
        db_url_to_use = DATABASE_URL
        
        if CLIENT_CONFIG_FILE.exists():
            try:
                with open(CLIENT_CONFIG_FILE, "r") as f:
                    settings_data = json.load(f)
                self.config = settings_data.get("client_database", {})
                
                # Build connection string from JSON parts
                user = self.config.get("user", "postgres")
                password = self.config.get("password", "")
                host = self.config.get("host", "localhost")
                port = self.config.get("port", "5432")
                dbname = self.config.get("dbname", "hotel_booking_system")
                
                safe_password = quote_plus(password)
                
                db_url_to_use = f"postgresql://{user}:{safe_password}@{host}:{port}/{dbname}"
                
                self.engine = create_engine(
                    db_url_to_use,
                    pool_pre_ping=True,
                    pool_size=5,
                    max_overflow=10
                )
                self.Session = sessionmaker(bind=self.engine)
                
                # Setup Dynamic Mappings
                self.cols = self.config.get("columns", [])
                self.questions = self.config.get("questions") or self.config.get("sync_questions") or []
                self.mapping = self._detect_columns(self.cols)
                
                logger.info(f"✅ Smart Dynamic Client DB Initialized. Mapping: {self.mapping}")
            except Exception as e:
                logger.error(f"❌ Failed to load client config or connect: {e}")
                self.engine = create_engine(DATABASE_URL)
                self.Session = sessionmaker(bind=self.engine)
                db_url_to_use = DATABASE_URL
                self.questions = []
        else:
            logger.warning("⚠️ settings.json not found. Using defaults.")
            self.engine = create_engine(DATABASE_URL)
            self.Session = sessionmaker(bind=self.engine)
            db_url_to_use = DATABASE_URL
            self.questions = []
            
        self.init_sql_agent(db_url_to_use)

    def init_sql_agent(self, db_url: str):
        """Initializes SQLDatabase, LangChain SQLDatabaseToolkit and the agent executor."""
        try:
            self.db = SQLDatabase.from_uri(db_url)
            # Using Groq with a model that has good SQL capabilities
            self.model = ChatGroq(
                model="qwen/qwen3-32b",
                temperature=0,  # Lower temperature for more consistent responses
                max_retries=3,  # Built-in retries
                request_timeout=60
            )
            self.toolkit = SQLDatabaseToolkit(db=self.db, llm=self.model)
            self.tools = self.toolkit.get_tools()
            
            table_name = self.config.get("table_name", "rooms")
            columns_str = ", ".join(self.cols) if self.cols else "all columns"
            
            # Enhanced system prompt with currency and formatting rules
            system_prompt = f"""You are a precise SQL agent for a hotel booking system. Use this database schema to query directly:

            Table: {table_name}
            Columns: {columns_str}

            CRITICAL RULES:
            1. Directly query the `{table_name}` table. Do NOT call tools to list tables or check the schema.
            
            2. For text columns, always use case-insensitive SQL matching (e.g., `LOWER(column) = LOWER('value')`). 
               If a value might be misspelled, use wildcards (like `LIKE '%value%'`).
            
            3. You MUST run the `sql_db_query` tool to get real results. Never guess or hallucinate data.
            
            4. **CURRENCY FORMAT**: All prices in the database are in INDIAN RUPEES (₹). 
               Always display prices with the ₹ symbol. NEVER use $, USD, dollars, or any other currency.
               Examples: ₹1200.00, ₹2000.00, ₹3500.00
            
            5. **RESPONSE FORMAT**: Provide direct, natural responses. Do NOT mention SQL queries, table names, 
               column names, or database details in your final answer. Just give the answer naturally.
            
            6. **NUMBERS**: Format numbers appropriately. For currency, always use 2 decimal places.
            
            7. **AVAILABILITY**: When counting available rooms, only count rooms with status = 'available' or similar 
               active status (check the status column values).
            
            8. **CONSISTENCY**: Be consistent in your responses. If you provided data in a certain format for one query,
               use the same format for similar queries and Answer should be point to point according question do not include anything extra.
        
            
            Remember: ₹ for Indian Rupees, not $."""

            self.agent = create_agent(
                self.model,
                self.tools,
                system_prompt=system_prompt,
            )
            logger.info(f"✅ SQL Agent initialized for table: {table_name}")
        except Exception as e:
            logger.error(f"❌ Failed to initialize SQL Agent: {e}")
            self.db = None
            self.agent = None

    def _detect_columns(self, cols):
        """Intelligently detects which column does what based on keywords."""
        m = {
            "type": next((c for c in cols if "type" in c.lower()), "room_type"),
            "price": next((c for c in cols if "price" in c.lower()), "price_per_night"),
            "status": next((c for c in cols if "status" in c.lower()), "status"),
            "capacity": next((c for c in cols if "cap" in c.lower()), "capacity"),
            "number": next((c for c in cols if "num" in c.lower()), "room_number")
        }
        return m

    def clean_response(self, answer: str) -> str:
        """Post-process the agent's answer to fix common hallucinations and formatting issues."""
        if not answer:
            return answer
        
        # Fix currency symbol hallucination
        # Replace $, USD, dollars with ₹
        import re
        
        # Pattern to find currency amounts with wrong symbols
        # This handles $1200, $1200.00, USD 1200, etc.
        wrong_currency_patterns = [
            (r'\$(\d+(?:\.\d{2})?)', r'₹\1'),  # $1200 -> ₹1200
            (r'USD\s*(\d+(?:\.\d{2})?)', r'₹\1'),  # USD 1200 -> ₹1200
            (r'dollars?\s*(\d+(?:\.\d{2})?)', r'₹\1'),  # dollars 1200 -> ₹1200
            (r'\b(\d+(?:\.\d{2})?)\s*dollars?\b', r'₹\1'),  # 1200 dollars -> ₹1200
        ]
        
        for pattern, replacement in wrong_currency_patterns:
            answer = re.sub(pattern, replacement, answer, flags=re.IGNORECASE)
        
        # Ensure ₹ symbol is properly placed (no space after it in most cases)
        answer = re.sub(r'₹\s+', '₹', answer)
        
        # Fix common formatting issues
        answer = answer.replace('₹.', '₹')  # Remove dot after ₹ if present
        
        return answer

    @retry_with_backoff(max_retries=5, base_delay=2)
    def invoke_agent_with_retry(self, query: str):
        """Invoke agent with automatic retry logic for rate limiting."""
        return self.agent.invoke({"messages": [{"role": "user", "content": query}]})

    def generate_dynamic_questions(self) -> list[str]:
        """Returns the user configured questions from settings.json."""
        if not self.questions:
            logger.warning("⚠️ No sync questions configured in settings.json.")
            # Return default questions if none configured
            return [
                "what is the price of a single room and how many single rooms are available",
                "what is the price of a double room and how many double rooms are available",
                "what is the price of a deluxe room and how many deluxe rooms are available",
                "how many single rooms, double rooms and deluxe rooms are available",
                "are there any rooms available for tonight and their capacity?"
            ]
        return self.questions

    def perform_bulk_sync(self):
        """Runs dynamic questions through the LLM agent and pushes responses into Solr."""
        if not self.agent:
            logger.error("❌ SQL Agent not initialized. Cannot perform bulk sync.")
            return False
            
        try:
            from vector_store import store_document_knowledge
        except ImportError:
            logger.error("❌ Cannot import vector_store. Make sure it exists.")
            return False
        
        # Get questions
        questions = self.generate_dynamic_questions()
        
        if not questions:
            logger.warning("⚠️ No questions to process.")
            return False
        
        qa_results = []
        successful_queries = 0
        
        # Add delay between requests to avoid rate limiting
        request_delay = float(os.getenv("REQUEST_DELAY", "2"))  # 2 seconds default
        
        # 2. Query each question against the agent with rate limiting
        for idx, q in enumerate(questions):
            logger.info(f"Processing question {idx + 1}/{len(questions)}: '{q}'")
            
            try:
                # Add delay between requests (except for first)
                if idx > 0:
                    time.sleep(request_delay)
                
                # Invoke agent with retry logic
                res = self.invoke_agent_with_retry(q)
                
                # Extract answer
                if "messages" in res and res["messages"]:
                    answer = res["messages"][-1].content
                else:
                    answer = str(res)
                
                # Clean the response to fix any hallucinations
                answer = self.clean_response(answer)
                
                logger.info(f"✅ Agent Answer: {answer}...")  # Log first 200 chars
                qa_results.append((q, answer))
                successful_queries += 1
                
            except Exception as e:
                logger.error(f"❌ Error running agent query for '{q}': {e}")
                error_msg = f"Unable to retrieve answer from database due to: {str(e)}"
                qa_results.append((q, error_msg))
        
        if not qa_results:
            logger.warning("⚠️ No QA results to sync.")
            return False
        
        # Log summary
        logger.info(f"📊 Sync Summary: {successful_queries}/{len(questions)} queries successful")
        
        # 3. Format combined QA text with metadata
        from datetime import datetime
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        knowledge_text = f"""--- DATABASE QA KNOWLEDGE BASE ---
Generated: {timestamp}
Total Queries: {len(qa_results)}
Successful: {successful_queries}

"""
        for q, a in qa_results:
            knowledge_text += f"Question: {q}\nAnswer: {a}\n{'-' * 50}\n\n"
        
        # 4. Store combined QA text to Solr
        try:
            store_document_knowledge(knowledge_text, "db_rooms_sync.txt")
            logger.info("✅ Database QA Sync completed successfully.")
            return True
        except Exception as e:
            logger.error(f"❌ Failed to store knowledge in Solr: {e}")
            return False

    def full_reset_and_sync(self):
        """Clear existing knowledge and perform fresh sync."""
        try:
            from vector_store import clear_synced_knowledge
            clear_synced_knowledge()
            logger.info("✅ Cleared existing synced knowledge")
            time.sleep(1)  # Small delay before sync
            return self.perform_bulk_sync()
        except Exception as e:
            logger.error(f"Failed to perform full reset and sync: {e}")
            return False
    
    def test_connection(self):
        """Test database connection and return sample data."""
        try:
            with self.engine.connect() as conn:
                table_name = self.config.get("table_name", "rooms")
                result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                count = result.scalar()
                logger.info(f"✅ Database connection successful. Found {count} rows in {table_name}")
                return True
        except Exception as e:
            logger.error(f"❌ Database connection failed: {e}")
            return False

# Initialize global query tool
query_tool = DatabaseQueryTool()

if __name__ == "__main__":
    print("=" * 60)
    print("Database Query Tool with Currency Fix and Rate Limiting")
    print("=" * 60)
    
    # Test database connection
    print("\n📊 Testing database connection...")
    if query_tool.test_connection():
        print("✅ Database connection successful")
    else:
        print("❌ Database connection failed")
        sys.exit(1)
    
    # Perform bulk sync
    print("\n🔄 Starting bulk sync...")
    result = query_tool.perform_bulk_sync()
    
    if result:
        print("\n✅ Bulk sync completed successfully!")
    else:
        print("\n❌ Bulk sync failed!")
    
    # Optional: Test a single query
    print("\n" + "=" * 60)
    print("Testing single query with fixed currency...")
    if query_tool.agent:
        test_query = "what is the price of a single room"
        try:
            res = query_tool.invoke_agent_with_retry(test_query)
            if "messages" in res and res["messages"]:
                answer = res["messages"][-1].content
                cleaned = query_tool.clean_response(answer)
                print(f"Query: {test_query}")
                print(f"Raw answer: {answer}")
                print(f"Cleaned answer: {cleaned}")
        except Exception as e:
            print(f"Error: {e}")
    
    print("\n" + "=" * 60)