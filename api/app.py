from fastapi import FastAPI, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
import random
import datetime
import uvicorn

app = FastAPI(title="E-commerce API Mock")

# Configuration CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Modèles de données
class Product(BaseModel):
    product_id: int
    name: str
    price: float
    category: str
    in_stock: bool

class Review(BaseModel):
    review_id: int
    product_id: int
    user_id: int
    rating: int
    comment: str
    date: str

class Recommendation(BaseModel):
    user_id: int
    recommended_products: List[int]
    based_on: str

# Endpoints de l'API
@app.get("/")
async def root():
    return {"message": "E-commerce API Mock", "version": "1.0"}

@app.get("/health")
async def health_check():
    return {"status": "healthy", "timestamp": datetime.datetime.now()}

@app.get("/api/v1/products")
async def get_products(
    api_key: Optional[str] = Header(None),
    category: Optional[str] = None,
    limit: int = 10
):
    if not api_key or api_key != "test123":
        raise HTTPException(status_code=401, detail="Invalid API Key")
    
    # Simulation de données produits
    products = [
        Product(
            product_id=i,
            name=f"Product {i}",
            price=round(random.uniform(10, 1000), 2),
            category=random.choice(["Electronics", "Clothing", "Books"]),
            in_stock=random.choice([True, False])
        )
        for i in range(1, limit + 1)
    ]
    
    if category:
        products = [p for p in products if p.category == category]
    
    return {"products": products, "total": len(products)}

@app.get("/api/v1/products/{product_id}/reviews")
async def get_product_reviews(
    product_id: int,
    api_key: Optional[str] = Header(None)
):
    if not api_key or api_key != "test123":
        raise HTTPException(status_code=401, detail="Invalid API Key")
    
    # Simulation d'avis
    reviews = []
    for i in range(random.randint(0, 5)):
        review = Review(
            review_id=i,
            product_id=product_id,
            user_id=random.randint(1, 100),
            rating=random.randint(1, 5),
            comment=f"Sample review {i}",
            date=datetime.datetime.now().isoformat()
        )
        reviews.append(review)
    
    return {"product_id": product_id, "reviews": reviews}

@app.get("/api/v1/recommendations/{user_id}")
async def get_recommendations(
    user_id: int,
    api_key: Optional[str] = Header(None)
):
    if not api_key or api_key != "test123":
        raise HTTPException(status_code=401, detail="Invalid API Key")
    
    # Simulation de recommandations personnalisées
    recommendation = Recommendation(
        user_id=user_id,
        recommended_products=random.sample(range(1, 50), 5),
        based_on=random.choice(["purchase_history", "browsing_history", "similar_users"])
    )
    
    return recommendation

@app.post("/api/v1/events")
async def track_event(
    event_data: dict,
    api_key: Optional[str] = Header(None)
):
    if not api_key or api_key != "test123":
        raise HTTPException(status_code=401, detail="Invalid API Key")
    
    # Log de l'événement
    print(f"Event received: {event_data}")
    
    return {
        "status": "success",
        "event_id": random.randint(1000, 9999),
        "timestamp": datetime.datetime.now().isoformat()
    }

@app.get("/api/v1/metrics")
async def get_metrics(api_key: Optional[str] = Header(None)):
    if not api_key or api_key != "test123":
        raise HTTPException(status_code=401, detail="Invalid API Key")
    
    # Métriques en temps réel
    return {
        "active_users": random.randint(100, 1000),
        "daily_orders": random.randint(50, 500),
        "revenue_today": round(random.uniform(5000, 50000), 2),
        "average_cart_value": round(random.uniform(50, 200), 2),
        "top_categories": random.sample(["Electronics", "Clothing", "Books", "Home"], 3)
    }

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
