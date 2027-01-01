-- CDC 帳號（CDC engine 用）
CREATE USER IF NOT EXISTS 'cdc'@'%' IDENTIFIED BY 'cdcpassword';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'@'%';
-- SELECT needed so information_schema returns column/PK metadata for sinks
GRANT SELECT ON *.* TO 'cdc'@'%';
FLUSH PRIVILEGES;

-- 測試用資料表
USE shop;

CREATE TABLE IF NOT EXISTS products (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    stock INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS members (
    id INT AUTO_INCREMENT PRIMARY KEY,
    nickname VARCHAR(50) NOT NULL,
    tier INT NOT NULL DEFAULT 0
);

-- 初始資料
INSERT INTO products (name, price, stock) VALUES
    ('iPhone 16 Pro', 39900, 100),
    ('AirPods Pro 2', 7990, 250),
    ('MacBook Air M4', 39900, 50);

INSERT INTO members (nickname, tier) VALUES
    ('alice', 1),
    ('bob', 2),
    ('carol', 3);