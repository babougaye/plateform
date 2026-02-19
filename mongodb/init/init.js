
// Connexion à la base ecommerce
db = db.getSiblingDB('ecommerce');
// Collection des sessions utilisateur
db.createCollection('user_sessions');
db.user_sessions.createIndex({ "user_id": 1 });
db.user_sessions.createIndex({ "timestamp": -1 });

// Collection des logs de navigation
db.createCollection('navigation_logs');
db.navigation_logs.createIndex({ "session_id": 1 });
db.navigation_logs.createIndex({ "timestamp": -1 });

// Collection des paniers abandonnés
db.createCollection('abandoned_carts');
db.abandoned_carts.createIndex({ "user_id": 1 });
db.abandoned_carts.createIndex({ "created_at": -1 });

// Insertion de données de test
db.user_sessions.insertMany([
    {
        session_id: "sess_001",
        user_id: 1,
        device: "mobile",
        browser: "Chrome",
        ip_address: "192.168.1.1",
        timestamp: new Date(),
        actions: [
            { type: "page_view", page: "/products", timestamp: new Date() },
            { type: "search", query: "laptop", timestamp: new Date() }
        ]
    },
    {
        session_id: "sess_002",
        user_id: 2,
        device: "desktop",
        browser: "Firefox",
        ip_address: "192.168.1.2",
        timestamp: new Date(),
        actions: []
    }
]);

db.navigation_logs.insertMany([
    {
        session_id: "sess_001",
        user_id: 1,
        page: "/products/laptop-pro",
        action: "view",
        timestamp: new Date(),
        metadata: {
            product_id: 1,
            time_spent: 120
        }
    },
    {
        session_id: "sess_001",
        user_id: 1,
        page: "/checkout",
        action: "abandon",
        timestamp: new Date(),
        metadata: {
            cart_total: 1299.99
        }
    }
]);

db.abandoned_carts.insertOne({
    cart_id: "cart_001",
    user_id: 1,
    items: [
        { product_id: 1, quantity: 1, price: 1299.99 }
    ],
    total: 1299.99,
    created_at: new Date(),
    recovered: false
});