CREATE SCHEMA IF NOT EXISTS raw;

DROP TABLE IF EXISTS raw.sales CASCADE;
DROP TABLE IF EXISTS raw.payments CASCADE;

CREATE TABLE raw.sales (
    sale_id       text,   -- номер угоди
    sale_date     text,	  -- дата договору (продажу), YYYY-MM-DD
    delivery_date text,   -- дата видачі авто (порожньо, якщо ще не видано)
    brand         text,   -- марка
    model         text,	  -- модель
    customer_id   text,   -- ідентифікатор
    customer_name text,   -- імʼя покупця
    customer_city text,   -- місто покупця
    showroom      text,   -- салон: Київ, Львів або Одеса
    manager_id    text,   -- ідентифікатор менеджера
    manager_name  text,	  -- імʼя менеджера
    payment_type  text,   -- full_payment — повна оплата, credit — кредит
    trade_in      text,	  -- true, якщо покупець здав старе авто в залік
    sale_price    text,	  -- остаточна ціна після знижки, грн
    discount      text    -- надана знижка, грн
);

CREATE TABLE raw.payments (
    payment_id     text,  -- номер платежу
    sale_id        text,  -- номер угоди
    payment_date   text,  -- дата платежу, YYYY-MM-DD
    amount         text,  -- сума платежу, грн
    payment_kind   text,  -- deposit — передоплата, balance — доплата покупця, bank_credit — кредит банку
    customer_id    text,  -- ідентифікатор покупця
    customer_name  text,  -- імʼя  покупця
    customer_city  text,  -- місто покупця
    showroom       text,  -- салон
    brand          text,  -- марка
    model          text,  -- модель
    loaded_at      timestamptz
);

COPY raw.sales FROM '/data/sales.csv' WITH (FORMAT csv, HEADER true);

COPY raw.payments (
    payment_id,
    sale_id,
    payment_date,
    amount,
    payment_kind,
    customer_id,
    customer_name,
    customer_city,
    showroom,
    brand,
    model
)
FROM '/data/payments.csv' WITH (FORMAT csv, HEADER true);

UPDATE raw.payments
SET loaded_at = (payment_date::date + 1 + time '02:00') AT TIME ZONE 'UTC';