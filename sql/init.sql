CREATE DATABASE IF NOT EXISTS shop_db;
CREATE DATABASE IF NOT EXISTS analytics_db;

CREATE TABLE IF NOT EXISTS shop_db.orders (
  id          BIGINT AUTO_INCREMENT PRIMARY KEY,
  customer    VARCHAR(100)  NOT NULL,
  product     VARCHAR(100)  NOT NULL,
  quantity    INT           NOT NULL,
  price       DECIMAL(10,2) NOT NULL,
  created_at  TIMESTAMP     DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO shop_db.orders (customer, product, quantity, price) VALUES
  ('Arun', 'Laptop', 1, 55000.00),
  ('Priya', 'Mouse', 2, 450.00),
  ('Kumar', 'Keyboard', 1, 1200.00);

CREATE TABLE IF NOT EXISTS analytics_db.daily_sales (
  order_date     DATE,
  source         VARCHAR(10),
  total_orders   BIGINT,
  total_quantity BIGINT,
  total_revenue  DECIMAL(18,2),
  PRIMARY KEY (order_date, source)
);

CREATE TABLE IF NOT EXISTS analytics_db.product_sales (
  product        VARCHAR(100) PRIMARY KEY,
  total_quantity BIGINT,
  total_revenue  DECIMAL(18,2)
);
