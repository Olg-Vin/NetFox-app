-- РХД-07: ключ шардирования — зритель. У события в outbox появляется
-- tenant_id: ретранслятор шарда берёт события только тех зрителей, чей барьер
-- на этом шарде открыт (tenant_fences.writable). Значение по умолчанию берётся
-- из контекста RLS транзакции команды (plenka.user_id), код команд не меняется.
SELECT set_config('plenka.relay', 'on', true); -- outbox под FORCE RLS: иначе UPDATE не увидит строк
ALTER TABLE outbox ADD COLUMN tenant_id uuid DEFAULT nullif(current_setting('plenka.user_id', true), '')::uuid;
UPDATE outbox SET tenant_id = (convert_from(decode(body->>'data', 'base64'), 'UTF8')::jsonb->>'tenant_id')::uuid
WHERE tenant_id IS NULL;
ALTER TABLE outbox ALTER COLUMN tenant_id SET NOT NULL;
CREATE INDEX outbox_tenant_pending ON outbox (tenant_id) WHERE sent_at IS NULL;
