ALTER SYSTEM SET max_prepared_transactions = 100;

CREATE TABLE data(
    id BIGINT PRIMARY KEY,
    value BIGINT NOT NULL
);

CREATE SEQUENCE data__seq__id INCREMENT BY 1 OWNED BY public.data.id;

ALTER TABLE data
    ALTER COLUMN id SET DEFAULT nextval('data__seq__id');