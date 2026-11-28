CREATE TABLE accounts (
    id         BIGINT PRIMARY KEY,
    owner_name TEXT NOT NULL,
    status     TEXT NOT NULL,
    city       TEXT,
    updated_at TIMESTAMPTZ DEFAULT now()
);
ALTER TABLE accounts REPLICA IDENTITY FULL;

INSERT INTO accounts (id, owner_name, status, city) VALUES
 (1, 'Иванов И.',  'active',  'Москва'),
 (2, 'Петров П.',  'active',  'Казань'),
 (3, 'Сидорова А.','blocked', 'Самара');
