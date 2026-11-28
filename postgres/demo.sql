UPDATE accounts SET city = 'Санкт-Петербург', updated_at = now() WHERE id = 1;
UPDATE accounts SET owner_name = 'Иванова М.', updated_at = now() WHERE id = 2;
UPDATE accounts SET status = 'closed', updated_at = now() WHERE id = 1;
DELETE FROM accounts WHERE id = 3;
INSERT INTO accounts (id, owner_name, status, city) VALUES (4, 'Новиков Д.', 'active', 'Тверь');
