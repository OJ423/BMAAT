"""
Document Pipeline for Business Document Agent Builder
Processes documents from a local directory using BookWyrm API
"""

import asyncio
import os
import json
from pathlib import Path
from typing import List, Dict, Optional, AsyncIterator
from datetime import datetime
import hashlib

from bookwyrm import AsyncBookWyrmClient, BookWyrmAPIError
from bookwyrm.models import (
    TextSpan, Citation, TextSpanResult, 
    PDFPage, PhraseProgressUpdate
)


class DocumentPipeline:
    """Manages document ingestion, processing, and storage in local directory."""
    
    def __init__(
        self, 
        api_key: str,
        storage_dir: str = "./document_storage",
        chunk_size: int = 1000
    ):
        self.api_key = api_key
        self.storage_dir = Path(storage_dir)
        self.chunk_size = chunk_size
        
        # Create storage structure
        self.docs_dir = self.storage_dir / "documents"
        self.chunks_dir = self.storage_dir / "chunks"
        self.metadata_dir = self.storage_dir / "metadata"
        
        for directory in [self.docs_dir, self.chunks_dir, self.metadata_dir]:
            directory.mkdir(parents=True, exist_ok=True)
    
    def _get_doc_id(self, filepath: str) -> str:
        """Generate unique document ID from filepath."""
        return hashlib.md5(filepath.encode()).hexdigest()[:16]
    
    def _save_metadata(self, doc_id: str, metadata: Dict):
        """Save document metadata to JSON file."""
        metadata_path = self.metadata_dir / f"{doc_id}.json"
        with open(metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)
    
    def _load_metadata(self, doc_id: str) -> Optional[Dict]:
        """Load document metadata from JSON file."""
        metadata_path = self.metadata_dir / f"{doc_id}.json"
        if metadata_path.exists():
            with open(metadata_path, 'r') as f:
                return json.load(f)
        return None
    
    def _save_chunks(self, doc_id: str, chunks: List[Dict]):
        """Save document chunks to JSON file."""
        chunks_path = self.chunks_dir / f"{doc_id}_chunks.json"
        with open(chunks_path, 'w') as f:
            json.dump(chunks, f, indent=2)
    
    def _load_chunks(self, doc_id: str) -> List[TextSpan]:
        """Load document chunks from JSON file."""
        chunks_path = self.chunks_dir / f"{doc_id}_chunks.json"
        if chunks_path.exists():
            with open(chunks_path, 'r') as f:
                chunks_data = json.load(f)
                return [TextSpan(**chunk) for chunk in chunks_data]
        return []
    
    async def process_text_file(
        self, 
        filepath: str,
        progress_callback = None
    ) -> Dict:
        """
        Process a text file into chunks using BookWyrm.
        
        Args:
            filepath: Path to text file
            progress_callback: Optional callback for progress updates
            
        Returns:
            Dictionary with processing results and metadata
        """
        doc_id = self._get_doc_id(filepath)
        
        # Read file content
        with open(filepath, 'r', encoding='utf-8') as f:
            text = f.read()
        
        # Process with BookWyrm
        chunks = []
        async with AsyncBookWyrmClient(api_key=self.api_key) as client:
            try:
                async for response in client.stream_process_text(
                    text=text,
                    chunk_size=self.chunk_size,
                    offsets=True
                ):
                    if isinstance(response, TextSpanResult):
                        chunk_data = {
                            'text': response.text,
                            'start_char': response.start_char,
                            'end_char': response.end_char
                        }
                        chunks.append(chunk_data)
                        
                        if progress_callback:
                            progress_callback(f"Processed chunk {len(chunks)}")
                    
                    elif isinstance(response, PhraseProgressUpdate):
                        if progress_callback:
                            progress_callback(response.message)
            
            except BookWyrmAPIError as e:
                return {
                    'success': False,
                    'error': f"API Error: {e}",
                    'doc_id': doc_id
                }
        
        # Save chunks and metadata
        self._save_chunks(doc_id, chunks)
        
        metadata = {
            'doc_id': doc_id,
            'filepath': filepath,
            'filename': os.path.basename(filepath),
            'processed_at': datetime.now().isoformat(),
            'num_chunks': len(chunks),
            'total_chars': len(text),
            'chunk_size': self.chunk_size,
            'file_type': 'text'
        }
        self._save_metadata(doc_id, metadata)
        
        return {
            'success': True,
            'doc_id': doc_id,
            'num_chunks': len(chunks),
            'metadata': metadata
        }
    
    async def process_pdf_file(
        self, 
        filepath: str,
        progress_callback = None
    ) -> Dict:
        """
        Process a PDF file using BookWyrm.
        
        Args:
            filepath: Path to PDF file
            progress_callback: Optional callback for progress updates
            
        Returns:
            Dictionary with processing results and metadata
        """
        doc_id = self._get_doc_id(filepath)
        
        # Read PDF bytes
        with open(filepath, 'rb') as f:
            pdf_bytes = f.read()
        
        # Extract PDF structure
        pages = []
        async with AsyncBookWyrmClient(api_key=self.api_key) as client:
            try:
                async for response in client.stream_extract_pdf(pdf_bytes=pdf_bytes):
                    if hasattr(response, 'page_data'):
                        pages.append(response.page_data)
                        
                        if progress_callback:
                            progress_callback(f"Extracted page {len(pages)}")
            
            except BookWyrmAPIError as e:
                return {
                    'success': False,
                    'error': f"API Error: {e}",
                    'doc_id': doc_id
                }
        
        # Combine all text from PDF
        full_text = "\n\n".join([
            "\n".join([block.text for block in page.text_blocks])
            for page in pages
        ])
        
        # Process combined text into chunks
        chunks = []
        async with AsyncBookWyrmClient(api_key=self.api_key) as client:
            try:
                async for response in client.stream_process_text(
                    text=full_text,
                    chunk_size=self.chunk_size,
                    offsets=True
                ):
                    if isinstance(response, TextSpanResult):
                        chunk_data = {
                            'text': response.text,
                            'start_char': response.start_char,
                            'end_char': response.end_char
                        }
                        chunks.append(chunk_data)
            
            except BookWyrmAPIError as e:
                return {
                    'success': False,
                    'error': f"API Error: {e}",
                    'doc_id': doc_id
                }
        
        # Save chunks and metadata
        self._save_chunks(doc_id, chunks)
        
        metadata = {
            'doc_id': doc_id,
            'filepath': filepath,
            'filename': os.path.basename(filepath),
            'processed_at': datetime.now().isoformat(),
            'num_chunks': len(chunks),
            'num_pages': len(pages),
            'total_chars': len(full_text),
            'chunk_size': self.chunk_size,
            'file_type': 'pdf'
        }
        self._save_metadata(doc_id, metadata)
        
        return {
            'success': True,
            'doc_id': doc_id,
            'num_chunks': len(chunks),
            'num_pages': len(pages),
            'metadata': metadata
        }
    
    async def process_directory(
        self, 
        directory: str,
        extensions: List[str] = ['.txt', '.md', '.pdf'],
        progress_callback = None
    ) -> Dict:
        """
        Process all supported files in a directory.
        
        Args:
            directory: Path to directory containing documents
            extensions: List of file extensions to process
            progress_callback: Optional callback for progress updates
            
        Returns:
            Dictionary with batch processing results
        """
        directory_path = Path(directory)
        results = {
            'total_files': 0,
            'successful': 0,
            'failed': 0,
            'documents': []
        }
        
        # Find all matching files
        files = []
        for ext in extensions:
            files.extend(directory_path.glob(f"**/*{ext}"))
        
        results['total_files'] = len(files)
        
        for filepath in files:
            if progress_callback:
                progress_callback(f"Processing: {filepath.name}")
            
            # Determine file type and process
            if filepath.suffix.lower() == '.pdf':
                result = await self.process_pdf_file(str(filepath), progress_callback)
            else:
                result = await self.process_text_file(str(filepath), progress_callback)
            
            if result['success']:
                results['successful'] += 1
            else:
                results['failed'] += 1
            
            results['documents'].append(result)
        
        return results
    
    async def query_documents(
        self, 
        question: str,
        doc_ids: Optional[List[str]] = None,
        top_k: int = 5
    ) -> List[Citation]:
        """
        Query processed documents with a question.
        
        Args:
            question: Question to answer
            doc_ids: Optional list of specific document IDs to query
            top_k: Number of top citations to return
            
        Returns:
            List of citations with relevance scores
        """
        # Load chunks from specified documents or all documents
        all_chunks = []
        doc_map = {}  # Map chunk index to doc_id
        
        if doc_ids:
            target_ids = doc_ids
        else:
            # Get all document IDs
            target_ids = [
                f.stem for f in self.metadata_dir.glob("*.json")
            ]
        
        # Load chunks from each document
        for doc_id in target_ids:
            chunks = self._load_chunks(doc_id)
            start_idx = len(all_chunks)
            all_chunks.extend(chunks)
            
            # Track which chunks belong to which document
            for i in range(len(chunks)):
                doc_map[start_idx + i] = doc_id
        
        if not all_chunks:
            return []
        
        # Query with BookWyrm
        citations = []
        async with AsyncBookWyrmClient(api_key=self.api_key) as client:
            try:
                async for stream_response in client.stream_citations(
                    chunks=all_chunks,
                    question=question
                ):
                    if hasattr(stream_response, 'citation'):
                        citation = stream_response.citation
                        # Add document ID to citation
                        citation.doc_id = doc_map.get(citation.chunk_index, 'unknown')
                        citations.append(citation)
            
            except BookWyrmAPIError as e:
                print(f"Query error: {e}")
                return []
        
        # Sort by quality and return top_k
        citations.sort(key=lambda c: c.quality, reverse=True)
        return citations[:top_k]
    
    def list_documents(self) -> List[Dict]:
        """List all processed documents with metadata."""
        documents = []
        for metadata_file in self.metadata_dir.glob("*.json"):
            with open(metadata_file, 'r') as f:
                documents.append(json.load(f))
        return documents
    
    def get_document_info(self, doc_id: str) -> Optional[Dict]:
        """Get detailed information about a specific document."""
        metadata = self._load_metadata(doc_id)
        if metadata:
            chunks = self._load_chunks(doc_id)
            metadata['chunks_loaded'] = len(chunks)
        return metadata
    
    def delete_document(self, doc_id: str) -> bool:
        """Delete a document and its associated data."""
        try:
            # Delete metadata
            metadata_path = self.metadata_dir / f"{doc_id}.json"
            if metadata_path.exists():
                metadata_path.unlink()
            
            # Delete chunks
            chunks_path = self.chunks_dir / f"{doc_id}_chunks.json"
            if chunks_path.exists():
                chunks_path.unlink()
            
            return True
        except Exception as e:
            print(f"Error deleting document: {e}")
            return False


# Example usage and testing
async def main():
    """Example usage of the DocumentPipeline."""
    
    # Initialize pipeline
    pipeline = DocumentPipeline(
        api_key="your-api-key-here",
        storage_dir="./test_storage",
        chunk_size=1000
    )
    
    # Progress callback
    def show_progress(message: str):
        print(f"  → {message}")
    
    print("=== Document Pipeline Test ===\n")
    
    # Test 1: Process a single text file
    print("1. Processing single text file...")
    # result = await pipeline.process_text_file(
    #     "path/to/your/document.txt",
    #     progress_callback=show_progress
    # )
    # print(f"Result: {result}\n")
    
    # Test 2: Process entire directory
    print("2. Processing directory...")
    results = await pipeline.process_directory(
        "./documents",
        extensions=['.txt', '.md', '.pdf'],
        progress_callback=show_progress
    )
    print(f"Processed {results['successful']}/{results['total_files']} files\n")
    
    # Test 3: List all documents
    print("3. Listing all documents...")
    documents = pipeline.list_documents()
    for doc in documents:
        print(f"  • {doc['filename']} ({doc['num_chunks']} chunks)")
    print()
    
    # Test 4: Query documents
    print("4. Querying documents...")
    citations = await pipeline.query_documents(
        question="What are the main topics discussed?",
        top_k=3
    )
    for i, citation in enumerate(citations, 1):
        print(f"  Citation {i} (Quality: {citation.quality:.2f}):")
        print(f"    {citation.text[:100]}...")
        print()


if __name__ == "__main__":
    asyncio.run(main())