"""
Main entry point for the Document Agent Builder
"""
import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from src.document_pipeline import DocumentPipeline

# Load environment variables from .env file
load_dotenv()


async def main():
    """Run the document pipeline."""
    
    # Get API key from environment
    api_key = os.getenv("BOOKWYRM_API_KEY")
    if not api_key:
        print("❌ Error: BOOKWYRM_API_KEY not found in .env file")
        return
    
    # Initialize pipeline
    print("🚀 Initializing Document Pipeline...\n")
    pipeline = DocumentPipeline(
        api_key=api_key,
        storage_dir="./document_storage",
        chunk_size=1000
    )
    
    # Progress callback
    def show_progress(message: str):
        print(f"  → {message}")
    
    # Check if documents directory exists
    docs_dir = Path("./documents")
    if not docs_dir.exists():
        docs_dir.mkdir()
        print("📁 Created 'documents' directory")
        print("   Add some .txt, .md, or .pdf files there and run again!\n")
        return
    
    # Process all documents in the directory
    print("📚 Processing documents...\n")
    results = await pipeline.process_directory(
        "./documents",
        extensions=['.txt', '.md', '.pdf'],
        progress_callback=show_progress
    )
    
    print(f"\n✅ Processed {results['successful']}/{results['total_files']} files")
    
    if results['failed'] > 0:
        print(f"⚠️  {results['failed']} files failed to process")
    
    # List all documents
    print("\n📋 Available documents:")
    documents = pipeline.list_documents()
    for doc in documents:
        print(f"  • {doc['filename']} ({doc['num_chunks']} chunks)")
    
    # Example query
    if documents:
        print("\n🔍 Running example query...")
        citations = await pipeline.query_documents(
            question="What are the main topics or themes?",
            top_k=3
        )
        
        if citations:
            print(f"\n📌 Found {len(citations)} relevant citations:")
            for i, citation in enumerate(citations, 1):
                print(f"\n  Citation {i} (Quality: {citation.quality:.2f}):")
                print(f"  {citation.text[:150]}...")
        else:
            print("  No citations found")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n👋 Stopped by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")