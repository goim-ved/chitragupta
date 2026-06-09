import hashlib
import random
import uuid
from typing import List, Dict, Any

def generate_transactions_page(date_str: str, page: int, page_size: int) -> List[Dict[str, Any]]:
    seed_str = f"{date_str}_{page}"
    seed_bytes = seed_str.encode("utf-8")
    seed_hash = hashlib.sha256(seed_bytes).hexdigest()
    int_seed = int(seed_hash, 16) % (2**32)
    
    rnd = random.Random(int_seed)
    payment_methods = ["Credit Card", "Debit Card", "Cash", "Mobile Wallet"]
    transactions = []
    
    for i in range(page_size):
        tx_seed_str = f"{seed_str}_{i}"
        tx_hash = hashlib.sha256(tx_seed_str.encode("utf-8")).digest()[:16]
        transaction_id = str(uuid.UUID(bytes=tx_hash))
        
        customer_id = rnd.randint(1, 50000)
        product_id = rnd.randint(1, 10000)
        store_id = rnd.randint(1, 100)
        
        hour = rnd.randint(0, 23)
        minute = rnd.randint(0, 59)
        second = rnd.randint(0, 59)
        transaction_time = f"{hour:02d}:{minute:02d}:{second:02d}"
        
        quantity = rnd.randint(1, 10)
        unit_price = round(rnd.uniform(0.99, 499.99), 2)
        total_amount = round(quantity * unit_price, 2)
        payment_method = rnd.choice(payment_methods)
        
        transactions.append({
            "transaction_id": transaction_id,
            "customer_id": customer_id,
            "product_id": product_id,
            "store_id": store_id,
            "transaction_date": date_str,
            "transaction_time": transaction_time,
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": total_amount,
            "payment_method": payment_method
        })
        
    return transactions
