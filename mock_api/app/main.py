from fastapi import FastAPI, HTTPException, Query
from app.generator import generate_transactions_page

app = FastAPI(title="Chitragupta Mock Retail Transaction API")

@app.get("/health")
def health_check():
    return {"status": "healthy"}

@app.get("/transactions")
def get_transactions(
    date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
    page: int = Query(1, ge=1),
    page_size: int = Query(10000, ge=1, le=100000)
):
    try:
        data = generate_transactions_page(date, page, page_size)
        return {
            "date": date,
            "page": page,
            "page_size": page_size,
            "count": len(data),
            "transactions": data
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
