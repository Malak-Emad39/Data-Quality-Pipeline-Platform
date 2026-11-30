DROP SCHEMA IF EXISTS dwh CASCADE;
CREATE SCHEMA dwh;
CREATE SCHEMA IF NOT EXISTS reporting;

CREATE TABLE dwh.dim_customer (
    customer_id   VARCHAR(20) PRIMARY KEY,
    customer_name VARCHAR(100),
    email         VARCHAR(150),
    city          VARCHAR(50)
);

CREATE TABLE dwh.dim_order_status (
    order_status_id INT PRIMARY KEY,
    order_status    VARCHAR(30) NOT NULL UNIQUE
);

CREATE TABLE dwh.dim_payment (
    payment_id     INT PRIMARY KEY,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(30) NOT NULL,
    UNIQUE (payment_method, payment_status)
);

CREATE TABLE dwh.dim_date (
    date_id INT PRIMARY KEY,
    date    DATE NOT NULL,
    year    INT,
    month   INT,
    quarter INT
);

CREATE TABLE dwh.fact_orders (
    order_id        VARCHAR(30) PRIMARY KEY,
    customer_id     VARCHAR(20) NOT NULL REFERENCES dwh.dim_customer (customer_id),
    order_date_id   INT         NOT NULL REFERENCES dwh.dim_date (date_id),
    order_status_id INT         NOT NULL REFERENCES dwh.dim_order_status (order_status_id),
    payment_id      INT         NOT NULL REFERENCES dwh.dim_payment (payment_id),
    total_amount    NUMERIC(12,2),
    payment_amount  NUMERIC(12,2)
);

