import PyPDF2
import docx
import csv
import io
from pathlib import Path
from typing import List

class DocumentProcessor:
    """
    Handles file ingestion and text extraction for various formats.
    Supports: PDF, DOCX, TXT, CSV.
    """
    @staticmethod
    def extract_text(file_path: Path) -> str:
        """
        Detects file type, extracts text, and cleans it for the AI context.
        """
        suffix = file_path.suffix.lower()
        raw_text = ""
        
        try:
            if suffix == '.pdf':
                raw_text = DocumentProcessor._extract_from_pdf(file_path)
            elif suffix == '.docx':
                raw_text = DocumentProcessor._extract_from_docx(file_path)
            elif suffix == '.csv':
                raw_text = DocumentProcessor._extract_from_csv(file_path)
            elif suffix == '.txt':
                raw_text = DocumentProcessor._extract_from_txt(file_path)
            else:
                print(f"Unsupported file type: {suffix}")
                return ""
            
            # Clean the text before returning
            return DocumentProcessor._clean_text(raw_text)

        except Exception as e:
            print(f"Error processing {file_path}: {e}")
            return ""

    @staticmethod
    def _clean_text(text: str) -> str:
        """
        Removes 'noise' from extracted text:
        - Normalizes multiple spaces/newlines
        - Removes bullet point symbols at start of lines
        - Strips leading/trailing whitespace
        """
        import re
        if not text:
            return ""

        # 1. Remove bullet points and list markers from the start of lines
        # Matches: •, *, -, ■, 1., 2. at the start of a line
        text = re.sub(r'^\s*[•\*■\-\d+\.]+\s*', '', text, flags=re.MULTILINE)

        # 2. Normalize whitespace (collapses multiple spaces)
        text = re.sub(r' +', ' ', text)

        # 3. Consolidate extra newlines (max 2 consecutive)
        text = re.sub(r'\n{3,}', '\n\n', text)

        # 4. Remove other common 'garbage' characters from extractions
        text = text.replace('\x00', '') # Null bytes
        
        return text.strip()

    @staticmethod
    def _extract_from_pdf(pdf_path: Path) -> str:
        """Extract text from PDF using PyPDF2."""
        text = ""
        with open(pdf_path, 'rb') as file:
            pdf_reader = PyPDF2.PdfReader(file)
            for page in pdf_reader.pages:
                content = page.extract_text()
                if content:
                    text += content + "\n"
        print("--------",text)
        return text

    @staticmethod
    def _extract_from_docx(docx_path: Path) -> str:
        """Extract text from Word document using python-docx."""
        doc = docx.Document(docx_path)
        return "\n".join([para.text for para in doc.paragraphs])

    @staticmethod
    def _extract_from_csv(csv_path: Path) -> str:
        """Extract text from CSV and format it as readable rows."""
        text = ""
        with open(csv_path, mode='r', encoding='utf-8') as file:
            reader = csv.reader(file)
            for row in reader:
                text += " ".join(row) + "\n"
        return text

    @staticmethod
    def _extract_from_txt(txt_path: Path) -> str:
        """Extract text from plain text file."""
        return txt_path.read_text(encoding='utf-8', errors='ignore')

    @staticmethod
    def rebuild_kb_knowledge_txt() -> str:
        """
        Scans the uploads directory for documents (PDF, DOCX, TXT), extracts text,
        combines them, and writes to uploads/kb_knowledge.txt.
        """
        uploads_dir = Path("uploads")
        if not uploads_dir.exists():
            uploads_dir.mkdir(exist_ok=True)
        
        combined_text = []
        # Find all files in uploads (root level only)
        for path in uploads_dir.glob("*"):
            if path.is_file():
                # Skip the combined kb_knowledge.txt itself, db files, and system/python files
                if path.name in ["kb_knowledge.txt", "consent.log"] or path.name.startswith("db_rooms_") or path.name.startswith("db_sync_data") or ".py" in path.name:
                    continue
                # Check suffix
                if path.suffix.lower() in ['.pdf', '.docx', '.txt']:
                    print(f"[KB Rebuild] Extracting text from: {path.name}")
                    try:
                        txt = DocumentProcessor.extract_text(path)
                        if txt:
                            combined_text.append(f"--- Document: {path.name} ---\n{txt}")
                    except Exception as e:
                        print(f"[KB Rebuild] Error extracting text from {path.name}: {e}")
                        
        full_text = "\n\n".join(combined_text)
        
        # Save to uploads/kb_knowledge.txt
        kb_file = uploads_dir / "kb_knowledge.txt"
        try:
            kb_file.write_text(full_text, encoding="utf-8")
            print(f"[KB Rebuild] Successfully wrote combined raw text to {kb_file}")
        except Exception as e:
            print(f"[KB Rebuild] Failed to write combined text to {kb_file}: {e}")
            
        return full_text


    

