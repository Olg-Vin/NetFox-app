-- ПКП-7, доработка: журнал команд хранит прикладной итог команды
-- (created / done), а не код HTTP. Код ответа выбирает адаптер commandhttp.
-- Старые строки переводятся: 201 → created, 200 → done.
ALTER TABLE command_requests ADD COLUMN outcome text;
UPDATE command_requests SET outcome = CASE status_code WHEN 201 THEN 'created' ELSE 'done' END;
ALTER TABLE command_requests ALTER COLUMN outcome SET NOT NULL,
    ADD CONSTRAINT command_requests_outcome_check CHECK (outcome IN ('created', 'done')),
    DROP COLUMN status_code;
