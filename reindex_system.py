import sys
from pathlib import Path
sys.path.append(str(Path.cwd()))

from vector_store import clear_all_knowledge, store_document_knowledge
from query import query_tool
from document_processor import DocumentProcessor
import logging

# Force UTF-8 for printing to avoid Windows terminal errors
try:
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')
except Exception:
    pass

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("reindex_script")

def perform_full_reindex():
    print("--- 1. Wiping All Old Embeddings ---")
    clear_all_knowledge()
    
    print("--- 2. Re-building Combined KB Text File ---")
    try:
        combined_text = DocumentProcessor.rebuild_kb_knowledge_txt()
        print(f"   [DONE] Combined text file built ({len(combined_text)} characters).")
    except Exception as e:
        print(f"   [ERROR] Failed to build combined text file: {e}")
    
    print("--- 3. Re-syncing Dynamic Database Knowledge ---")
    try:
        query_tool.full_reset_and_sync()
        print("   [DONE] Database sync complete.")
    except Exception as e:
        print(f"   [ERROR] Database sync failed: {e}")

    print("\n[SUCCESS] System Re-indexed Successfully with Multilingual-E5!")

if __name__ == "__main__":
    perform_full_reindex()
