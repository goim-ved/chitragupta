import pytest
from fastapi.testclient import TestClient
from app.main import app
from app.generator import generate_transactions_page

client = TestClient(app)

def test_transaction_schema():
    transactions = generate_transactions_page("2026-06-09", 1, 100)
    assert len(transactions) == 100
    for tx in transactions:
        assert isinstance(tx["transaction_id"], str)
        assert len(tx["transaction_id"]) == 36
        assert isinstance(tx["customer_id"], int)
        assert 1 <= tx["customer_id"] <= 50000
        assert isinstance(tx["product_id"], int)
        assert 1 <= tx["product_id"] <= 10000
        assert isinstance(tx["store_id"], int)
        assert 1 <= tx["store_id"] <= 100
        assert tx["transaction_date"] == "2026-06-09"
        assert isinstance(tx["transaction_time"], str)
        assert len(tx["transaction_time"]) == 8
        assert isinstance(tx["quantity"], int)
        assert 1 <= tx["quantity"] <= 10
        assert isinstance(tx["unit_price"], float)
        assert 0.99 <= tx["unit_price"] <= 499.99
        assert isinstance(tx["total_amount"], float)
        assert tx["total_amount"] == round(tx["quantity"] * tx["unit_price"], 2)
        assert tx["payment_method"] in ["Credit Card", "Debit Card", "Cash", "Mobile Wallet"]

def test_generator_determinism():
    run1 = generate_transactions_page("2026-06-09", 1, 10)
    run2 = generate_transactions_page("2026-06-09", 1, 10)
    assert run1 == run2

def test_generator_pagination():
    run1 = generate_transactions_page("2026-06-09", 1, 10)
    run2 = generate_transactions_page("2026-06-09", 2, 10)
    assert run1 != run2

def test_health_endpoint():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}

def test_transactions_endpoint():
    response = client.get("/transactions?date=2026-06-09&page=1&page_size=5")
    assert response.status_code == 200
    data = response.json()
    assert data["date"] == "2026-06-09"
    assert data["page"] == 1
    assert data["page_size"] == 5
    assert data["count"] == 5
    assert len(data["transactions"]) == 5

def test_transactions_invalid_date():
    response = client.get("/transactions?date=invalid-date")
    assert response.status_code == 422
