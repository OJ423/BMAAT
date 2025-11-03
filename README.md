# Document Agent Builder

A Python-based document processing pipeline using BookWyrm API.

## Setup

1. Clone or download this project
2. Create a virtual environment:
```bash
   python -m venv .venv
```
3. Activate it:
   - Windows: `.venv\Scripts\activate`
   - Mac/Linux: `source .venv/bin/activate`
4. Install dependencies:
```bash
   pip install -r requirements.txt
```
5. Create a `.env` file with your API key: `BOOKWYRM_API_KEY=your-key-here`

## Usage

1. Add documents to the `documents/` folder
2. Run the pipeline:
```bash
   python main.py
```

## Project Structure

- `src/` - Source code
- `documents/` - Input documents
- `document_storage/` - Processed chunks and metadata
- `main.py` - Entry point

