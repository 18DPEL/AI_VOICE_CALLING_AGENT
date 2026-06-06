import requests
import json
import logging
from config import SOLR_URL, SOLR_COLLECTION

# Setup Logger
logger = logging.getLogger("uvicorn")

def get_full_solr_url():
    """Constructs the full URL for the Solr core/collection."""
    return f"{SOLR_URL.rstrip('/')}/{SOLR_COLLECTION}"

def check_connection():
    """Verifies if Solr is reachable."""
    try:
        # Check if Solr is running
        response = requests.get(f"{SOLR_URL}/admin/info/system", timeout=3)
        if response.status_code == 200:
            logger.info(f"✅ Solr Server is UP at: {SOLR_URL}")
            return True
        return False
    except Exception as e:
        logger.error(f"❌ Solr Connection Failed: {e}")
        return False

def init_solr_schema():
    """
    Automatically configures the Solr schema for Vector Search.
    Handles type conflicts by recreating fields if necessary.
    """
    if not check_connection():
        return
    
    try:
        full_url = get_full_solr_url()
        logger.info(f"🛠️  Configuring Solr Schema for {SOLR_COLLECTION}...")
        
        # 1. COMPLETELY WIPE DATA + COMMIT
        logger.info(f"🧹 Phase 1: Wiping all data from {SOLR_COLLECTION}...")
        requests.post(f"{full_url}/update?commit=true", 
                      headers={"Content-Type": "application/json"},
                      data=json.dumps({"delete": {"query": "*:*"}}))

        # 2. DELETE OLD SCHEMA ELEMENTS (Sequential to avoid duplicate dict keys in Python)
        logger.info(f"🧹 Phase 2: Purging old schema definitions...")
        requests.post(f"{full_url}/schema", json={"delete-field": {"name": "embedding_v"}})
        requests.post(f"{full_url}/schema", json={"delete-field": {"name": "filename_s"}})
        requests.post(f"{full_url}/schema", json={"delete-field-type": {"name": "knn_vector"}})
        
        # 3. HARD RELOAD (Force Solr to forget old types)
        admin_url = f"{SOLR_URL.rstrip('/')}/admin/collections"
        requests.get(f"{admin_url}?action=RELOAD&name={SOLR_COLLECTION}")

        # 4. CREATE NEW SCHEMA (384 Dimensions)
        logger.info(f"🏗️ Phase 3: Creating 384-dimension vector schema...")
        schema_payload = {
            "add-field-type": {
                "name": "knn_vector",
                "class": "solr.DenseVectorField",
                "vectorDimension": 384,
                "similarityFunction": "cosine",
                "knnAlgorithm": "hnsw"
            },
            "add-field": [
                {"name": "embedding_v", "type": "knn_vector", "indexed": "true", "stored": "true"},
                {"name": "filename_s", "type": "string", "indexed": "true", "stored": "true"}
            ]
        }
        requests.post(f"{full_url}/schema", json=schema_payload)

        # 5. FINAL RELOAD
        requests.get(f"{admin_url}?action=RELOAD&name={SOLR_COLLECTION}")
        
        logger.info(f"✅ Solr Schema force-synchronized (384 dimensions) and {SOLR_COLLECTION} reloaded.")
    except Exception as e:
        logger.error(f"⚠️ Solr Auto-Schema cleanup/reload: {e}")

def index_chunk(content: str, embedding: list, filename: str = None):
    """
    Indexes a chunk and its embedding into Apache Solr.
    """
    try:
        full_url = get_full_solr_url()
        
        solr_doc = {
            "id": f"chunk_{hash(content)}_{filename}" if filename else f"chunk_{hash(content)}",
            "filename_s": filename,
            "content": content,
            "embedding_v": embedding
        }
        
        response = requests.post(
            f"{full_url}/update?commit=true",
            headers={"Content-Type": "application/json"},
            data=json.dumps([solr_doc]),
            timeout=5
        )
        
        if response.status_code == 200:
            logger.info(f"Successfully indexed chunk in Solr collection: {SOLR_COLLECTION}")
            return True
        else:
            logger.error(f"Solr indexing failed: {response.text}")
            return False
            
    except Exception as e:
        logger.error(f"Error connecting to Solr for indexing: {e}")
        return False

def delete_by_filename(filename: str):
    """
    Deletes all documents for a specific filename in the current Solr collection.
    """
    try:
        full_url = get_full_solr_url()
        delete_query = {"delete": {"query": f"filename_s:\"{filename}\""}}
        
        response = requests.post(
            f"{full_url}/update?commit=true",
            headers={"Content-Type": "application/json"},
            data=json.dumps(delete_query),
            timeout=5
        )
        if response.status_code == 200:
            logger.info(f"Successfully cleared Solr docs for: {filename}")
        else:
            logger.error(f"Solr delete failed: {response.text}")
    except Exception as e:
        logger.error(f"Error connecting to Solr for deletion: {e}")

def search_chunks(query_vector: list, limit: int = 3, min_score: float = 0.75):
    """
    Performs a KNN search in the current Solr collection using a POST request
    to avoid URI length limits with large vectors.
    """
    try:
        full_url = get_full_solr_url()
        
        # We use the 'data' parameter to send the query in the body (application/x-www-form-urlencoded)
        # as Solr's /select endpoint accepts both GET and POST.
        payload = {
            "q": f"{{!knn f=embedding_v topK={limit}}}{query_vector}",
            "fl": "content,score",
            "wt": "json"
        }
        
        response = requests.post(
            f"{full_url}/select", 
            data=payload,
            timeout=5
        )
        
        if response.status_code == 200:
            data = response.json()
            docs = data.get("response", {}).get("docs", [])
            
            # Flatten multi-valued content fields into strings
            results = []
            for doc in docs:
                score = doc.get("score", 0.0)
                # Only keep results that meet the minimum relevance threshold
                if score >= min_score:
                    content = doc.get("content", "")
                    if isinstance(content, list):
                        content = " ".join(map(str, content))
                    results.append({"content": str(content), "score": float(score)})
            
            if results:
                logger.info(f"[OK] Relevant match found (score >= {min_score})")
            else:
                logger.warning(f"[WARN] No matches met the relevance threshold ({min_score})")
                
            return results
        else:
            logger.error(f"Solr search failed: {response.text}")
            return []
            
    except Exception as e:
        logger.error(f"Error connecting to Solr for search: {e}")
        return []
