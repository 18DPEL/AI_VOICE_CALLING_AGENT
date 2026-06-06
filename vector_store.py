from typing import List
import logging
from sentence_transformers import SentenceTransformer
from pathlib import Path
import solr_client

# Set up logging
logger = logging.getLogger(__name__)

# Initialize Local Embedding Model
MODEL_NAME = "intfloat/multilingual-e5-small"
MODEL_PATH = Path("models")

if MODEL_PATH.exists() and (MODEL_PATH / "config.json").exists():
    logger.info(f"Loading embedding model from {MODEL_PATH}")
    model = SentenceTransformer(str(MODEL_PATH))
else:
    logger.info(f"Downloading {MODEL_NAME}...")
    model = SentenceTransformer(MODEL_NAME)

# Constants for RAG logic
CHUNK_SIZE = 500  # Characters
CHUNK_OVERLAP = 100

def chunk_text(text: str) -> List[str]:
    """
    Splits long text into smaller chunks with overlap.
    """
    if not text:
        return []
    
    chunks = []
    start = 0
    while start < len(text):
        end = start + CHUNK_SIZE
        chunk = text[start:end]
        chunks.append(chunk)
        start += (CHUNK_SIZE - CHUNK_OVERLAP)
    
    logger.info(f"Generated {len(chunks)} chunks from document.")
    return chunks

def get_embedding(text: str, is_query: bool = True) -> List[float]:
    """
    Converts a single string into a vector using the local Multilingual-E5 model.
    E5 requires 'query: ' prefix for searches and 'passage: ' for indexing.
    """
    prefix = "query: " if is_query else "passage: "
    if not text.startswith(prefix):
        text = f"{prefix}{text}"
    
    embedding = model.encode(text, normalize_embeddings=True)
    return embedding.tolist()

def store_document_knowledge(cleaned_text: str, filename: str = None):
    """
    Complete Pipeline: Clean Text -> Chunks -> Embeddings -> Solr
    """
    # Safeguard: do not index non-database documents in Solr
    if filename and not (filename.startswith("db_") or "sync" in filename or "pricing" in filename or "availability" in filename or "booked" in filename):
        logger.info(f"Skipping Solr storage for non-database document: {filename}")
        return

    # 1. Chunk the text
    chunks = chunk_text(cleaned_text)
    if not chunks:
        return

    # 2. Process each chunk
    try:
        # Handle Incremental Update (Clean old data if exists)
        if filename:
            solr_client.delete_by_filename(filename)

        for chunk in chunks:
            # Generate vector for indexing (use passage prefix)
            vector = get_embedding(chunk, is_query=False)
            
            # Store in Solr
            solr_client.index_chunk(chunk, vector, filename=filename)
            
        logger.info(f"Successfully processed {len(chunks)} chunks for {filename or 'unknown document'}.")
    except Exception as e:
        logger.error(f"Failed to process document knowledge: {e}")
        raise

def clear_knowledge(filename: str):
    """
    Unified function to completely remove a document's data from Solr.
    """
    try:
        # Clear from Solr
        solr_client.delete_by_filename(filename)
        
        logger.info(f"Completely removed knowledge for document: {filename}")
        return True
    except Exception as e:
        logger.error(f"Failed to clear knowledge for {filename}: {e}")
        return False

def clear_all_knowledge():
    """
    CRITICAL: Completely wipes all knowledge from Solr.
    Use this for a fresh system reset.
    """
    try:
        # Wipe Solr
        solr_client.delete_by_filename("*")  # Deletes everything
        
        logger.warning("!!! ALL KNOWLEDGE WIPED FROM Solr !!!")
        return True
    except Exception as e:
        logger.error(f"System-wide knowledge wipe failed: {e}")
        return False

def clear_synced_knowledge():
    """
    Clears only the knowledge chunks that were synced from the database from Solr.
    """
    synced_files = ["db_rooms_pricing.txt", "db_rooms_availability.txt", "db_rooms_booked.txt", "db_rooms_sync.txt"]
    try:
        for filename in synced_files:
            # Clear from Solr
            solr_client.delete_by_filename(filename)
            
        logger.info("Successfully cleared all database-synced knowledge chunks from Solr.")
        return True
    except Exception as e:
        logger.error(f"Failed to clear synced knowledge: {e}")
        return False

def search_knowledge(query: str, limit: int = 3, min_score: float = 0.75) -> List[str]:
    """
    Performs a semantic search with a relevance threshold.
    """
    try:
        # Generate query vector
        query_vector = get_embedding(query)
        
        # Search Solr with the tuned threshold
        return solr_client.search_chunks(query_vector, limit, min_score=min_score)
            
    except Exception as e:
        logger.error(f"Search failed: {e}")
        return []
