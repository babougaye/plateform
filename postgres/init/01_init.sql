-- Création de la base e-commerce
\c ecommerce;

-- Table des clients
CREATE TABLE customers (
    customer_id SERIAL PRIMARY KEY,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(100) UNIQUE,
    phone VARCHAR(20),
    registration_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    city VARCHAR(50),
    country VARCHAR(50),
    is_active BOOLEAN DEFAULT true
);

-- Table des produits
CREATE TABLE products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(200),
    category VARCHAR(50),
    subcategory VARCHAR(50),
    price DECIMAL(10,2),
    stock_quantity INTEGER,
    supplier VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Table des commandes
CREATE TABLE orders (
    order_id SERIAL PRIMARY KEY,
    customer_id INTEGER REFERENCES customers(customer_id),
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    total_amount DECIMAL(10,2),
    status VARCHAR(20) DEFAULT 'pending',
    payment_method VARCHAR(30),
    shipping_address TEXT
);

-- Table des détails de commande
CREATE TABLE order_items (
    order_item_id SERIAL PRIMARY KEY,
    order_id INTEGER REFERENCES orders(order_id),
    product_id INTEGER REFERENCES products(product_id),
    quantity INTEGER,
    unit_price DECIMAL(10,2),
    discount DECIMAL(5,2) DEFAULT 0
);

-- Insertion de données de test
INSERT INTO customers (first_name, last_name, email, city, country) VALUES
('Jean', 'Dupont', 'jean.dupont@email.com', 'Paris', 'France'),
('Marie', 'Martin', 'marie.martin@email.com', 'Lyon', 'France'),
('John', 'Smith', 'john.smith@email.com', 'London', 'UK');

INSERT INTO products (product_name, category, subcategory, price, stock_quantity) VALUES
('Laptop Pro', 'Electronics', 'Computers', 1299.99, 50),
('Smartphone X', 'Electronics', 'Phones', 899.99, 100),
('Casque Audio', 'Electronics', 'Audio', 149.99, 200),
('Livre Python', 'Books', 'Programming', 39.99, 500);

-- Création des index pour performance
CREATE INDEX idx_orders_customer ON orders(customer_id);
CREATE INDEX idx_orders_date ON orders(order_date);
CREATE INDEX idx_products_category ON products(category);
